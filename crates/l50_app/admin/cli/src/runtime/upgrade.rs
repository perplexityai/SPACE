//! `space-admin-cli runtime upgrade ...`: readiness checks, local per-cluster
//! `0600` rollback state management, rollback guards, and 0-day containment
//! (`block`, `watch-population`) over the Admin API.

use std::{collections::BTreeMap, fmt, path::Path, time::Duration};

use comfy_table::{Table, presets::UTF8_FULL_CONDENSED};
use jiff::{SignedDuration, Timestamp};
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_node_model::{NodeAddress, NodeRole};
use reqwest::header;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{Counts, Paged, decode, runtime_environments_url, short_ref};
use crate::{
    admin_client::{ADMIN_API_PREFIX, AdminClient, CliError, interpret_response},
    cli::RuntimeUpgradeCommands,
};

pub(crate) mod block;
pub(crate) mod evacuate;
pub(crate) mod guards;
mod lagging;
mod records;
mod rollback;
mod state;
pub(crate) mod watch_population;
use lagging::{
    append_titled_list, finish_upgrade_gate, new_condensed_table, parse_duration,
    parse_positive_duration, poll_until_deadline,
};
pub(crate) use state::StateFileError;
use state::{
    ClusterIdentity, PolicyEnvironmentState, SavedEnvironmentPolicy, SavedPolicySnapshot,
    UpgradeState, UpgradeStateStore,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum NodeConformance {
    Unknown,
    Conforms,
    Diverges,
}

impl fmt::Display for NodeConformance {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Unknown => "unknown",
            Self::Conforms => "conforms",
            Self::Diverges => "diverges",
        })
    }
}

#[derive(Clone, Debug, Deserialize)]
struct UpgradePolicyEnvironment {
    environment_ref: EnvironmentReference,
    state: PolicyEnvironmentState,
    #[serde(default)]
    memory_retired: bool,
}

#[derive(Clone, Debug, Deserialize)]
struct UpgradePolicy {
    generation: u64,
    default_environment_ref: Option<EnvironmentReference>,
    legacy_unbound_allowed: Option<bool>,
    environments: Vec<UpgradePolicyEnvironment>,
}

impl UpgradePolicy {
    fn entry(&self, environment: EnvironmentReference) -> Option<&UpgradePolicyEnvironment> {
        self.environments
            .iter()
            .find(|entry| entry.environment_ref == environment)
    }

    fn executes(&self, environment: EnvironmentReference) -> bool {
        self.entry(environment)
            .is_some_and(|entry| entry.state.executes())
    }

    fn to_saved_snapshot(&self) -> SavedPolicySnapshot {
        SavedPolicySnapshot {
            generation: self.generation,
            default_environment_ref: self.default_environment_ref,
            legacy_unbound_allowed: self.legacy_unbound_allowed,
            environments: self
                .environments
                .iter()
                .map(|entry| SavedEnvironmentPolicy {
                    environment_ref: entry.environment_ref,
                    state: entry.state,
                    memory_retired: entry.memory_retired,
                })
                .collect(),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
struct UpgradeEnforcedPolicy {
    #[serde(default)]
    allowed_environment_references: Vec<EnvironmentReference>,
    #[serde(default)]
    default_environment_reference: Option<EnvironmentReference>,
    #[serde(default)]
    legacy_unbound_allowed: Option<bool>,
    #[serde(default)]
    applied_generation: Option<u64>,
    #[serde(default)]
    cluster_policy_unreadable: bool,
}

#[derive(Clone, Debug, Deserialize)]
struct UpgradeNodeStatus {
    node_id: Uuid,
    name: Option<String>,
    role: NodeRole,
    substrate_node_id: Option<String>,
    status_fresh: Option<bool>,
    #[serde(default)]
    policy_received_at: Option<String>,
    enforced: Option<UpgradeEnforcedPolicy>,
    #[serde(default)]
    applied_generation: Option<u64>,
    #[serde(default)]
    applied_current: Option<bool>,
    conformance: NodeConformance,
    #[serde(default)]
    default_differs: bool,
    #[serde(default)]
    executes_outside_policy: Vec<String>,
    #[serde(default)]
    allows_revoked_legacy_unbound: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct WireExecutionInventory {
    #[serde(default)]
    policy: Option<UpgradeEnforcedPolicy>,
    #[serde(default)]
    policy_received_at: Option<String>,
}

#[derive(Clone, Debug)]
struct NodeStatusTiming {
    observed_at: Timestamp,
    stale_after: Timestamp,
    reachable: bool,
    execution_inventory: Option<WireExecutionInventory>,
}

#[derive(Clone, Debug, Deserialize)]
struct NodeInventoryEntry {
    id: Uuid,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    k8s_node_name: Option<String>,
    #[serde(default)]
    address: Option<NodeAddress>,
    #[serde(default)]
    instance_id: Option<String>,
    role: NodeRole,
    #[serde(default)]
    managed_by: Option<String>,
    #[serde(default)]
    cordoned: Option<bool>,
    #[serde(default)]
    drain_phase: Option<String>,
    #[serde(default)]
    drain_mode: Option<String>,
    #[serde(default)]
    drain_engine: Option<String>,
    #[serde(default)]
    drain_started_at: Option<String>,
    #[serde(default)]
    terminate_decrement_capacity: bool,
    #[serde(default)]
    drain: Option<pplx_space_admin_protocol::AdminNodeDrain>,
}

impl NodeInventoryEntry {
    fn display_name(&self) -> String {
        // Explicit `name` wins over substrate `k8s_node_name`, matching `UpgradeNodeStatus`.
        self.name
            .as_deref()
            .or(self.k8s_node_name.as_deref())
            .unwrap_or("-")
            .to_string()
    }
}

#[derive(Clone, Debug, Default)]
struct NodeInventorySnapshot {
    runtime_nodes: BTreeMap<Uuid, NodeRole>,
    timings: BTreeMap<Uuid, NodeStatusTiming>,
    entries: BTreeMap<Uuid, NodeInventoryEntry>,
}

#[derive(Deserialize)]
struct WireNodeTimingRow {
    #[serde(flatten)]
    entry: NodeInventoryEntry,
    status: Option<WireNodeStatusTiming>,
}

#[derive(Deserialize)]
struct WireNodeStatusTiming {
    observed_at: String,
    stale_after: String,
    reachable: bool,
    #[serde(default)]
    execution_inventory: Option<WireExecutionInventory>,
}

impl UpgradeNodeStatus {
    fn display_name(&self) -> String {
        self.name
            .as_deref()
            .or(self.substrate_node_id.as_deref())
            .unwrap_or("-")
            .to_string()
    }

    fn is_runtime_node(&self) -> bool {
        matches!(self.role, NodeRole::Worker | NodeRole::Builder)
    }

    fn non_conformance_detail(&self) -> String {
        let mut reasons = Vec::new();
        if self
            .enforced
            .as_ref()
            .is_some_and(|p| p.cluster_policy_unreadable)
        {
            reasons.push("cluster policy unreadable".to_string());
        }
        if self.applied_current != Some(true) {
            reasons.push(self.applied_generation.map_or_else(
                || "cluster policy not applied yet".to_string(),
                |g| format!("applied generation {g} is stale"),
            ));
        }
        if self.default_differs {
            reasons.push("default differs".to_string());
        }
        if !self.executes_outside_policy.is_empty() {
            let outside = self
                .executes_outside_policy
                .iter()
                .map(|r| short_ref(r))
                .collect::<Vec<_>>()
                .join(", ");
            reasons.push(format!("executes {outside}"));
        }
        if self.allows_revoked_legacy_unbound {
            reasons.push("allows revoked legacy work".to_string());
        }
        if reasons.is_empty() {
            self.conformance.to_string()
        } else if self.conformance == NodeConformance::Conforms {
            reasons.join("; ")
        } else {
            format!("{}: {}", self.conformance, reasons.join("; "))
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
struct UpgradeNodePage {
    generation: u64,
    nodes: Vec<UpgradeNodeStatus>,
    next_after: Option<Uuid>,
}

impl Paged for UpgradeNodePage {
    fn next_after(&self) -> Option<Uuid> {
        self.next_after
    }
}

#[derive(Clone, Debug, Deserialize)]
struct UpgradeEnvironmentPopulation {
    environment_ref: EnvironmentReference,
    #[serde(flatten)]
    counts: Counts,
}

#[derive(Clone, Debug, Deserialize)]
struct UpgradePopulation {
    generation: u64,
    environments: Vec<UpgradeEnvironmentPopulation>,
    unbound: Counts,
    unrecorded: Counts,
    invalid: Counts,
}

impl UpgradePopulation {
    fn entry(&self, environment: EnvironmentReference) -> Option<&UpgradeEnvironmentPopulation> {
        self.environments
            .iter()
            .find(|entry| entry.environment_ref == environment)
    }

    fn counts_for(&self, environment: EnvironmentReference) -> Counts {
        self.entry(environment)
            .map(|entry| entry.counts.clone())
            .unwrap_or_default()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum StateAction {
    Inspect,
    Capture,
    Reset,
}

#[derive(Debug, Serialize)]
struct StateReport {
    action: StateAction,
    dry_run: bool,
    cluster_id: Uuid,
    cluster_name: String,
    state_file: String,
    exists: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    captured_baseline: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    bound_target: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    removed: Option<bool>,
    state: Option<UpgradeState>,
}

impl StateReport {
    fn base(
        action: StateAction,
        dry_run: bool,
        cluster: &ClusterIdentity,
        state_file: String,
    ) -> Self {
        Self {
            action,
            dry_run,
            cluster_id: cluster.id,
            cluster_name: cluster.name.clone(),
            state_file,
            exists: false,
            captured_baseline: None,
            bound_target: None,
            removed: None,
            state: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
struct NodeIssue {
    node_id: Uuid,
    name: String,
    role: NodeRole,
    detail: String,
}

impl NodeIssue {
    fn from_node(node: &UpgradeNodeStatus, detail: impl Into<String>) -> Self {
        Self {
            node_id: node.node_id,
            name: node.display_name(),
            role: node.role,
            detail: detail.into(),
        }
    }

    fn compact_label(&self) -> String {
        if self.name == "-" {
            format!("{} ({})", self.node_id, self.detail)
        } else {
            format!("{} [{}] ({})", self.name, self.node_id, self.detail)
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
struct PopulationSummary {
    sandboxes: u64,
    runnable_sandboxes: u64,
    sandboxes_not_runnable: u64,
    template_releases: u64,
    template_releases_in_use: u64,
}

impl From<&Counts> for PopulationSummary {
    fn from(counts: &Counts) -> Self {
        Self {
            sandboxes: counts.sandboxes,
            runnable_sandboxes: counts.runnable_sandboxes(),
            sandboxes_not_runnable: counts.sandboxes_not_runnable,
            template_releases: counts.template_releases,
            template_releases_in_use: counts.template_releases_in_use,
        }
    }
}

#[derive(Debug, Serialize)]
struct PreflightPolicySummary {
    generation: u64,
    default_environment_ref: Option<EnvironmentReference>,
    legacy_unbound_allowed: Option<bool>,
    from_state: Option<PolicyEnvironmentState>,
    from_memory_retired: bool,
    to_state: Option<PolicyEnvironmentState>,
    to_memory_retired: bool,
    other_executing_environments: Vec<EnvironmentReference>,
}

#[derive(Debug, Default, Serialize)]
struct PreflightNodesSummary {
    generation_consistent: bool,
    worker_nodes: usize,
    builder_nodes: usize,
    cluster_nodes: usize,
    healthy_conforming_runtime_nodes: usize,
    stale_or_unreported_nodes: Vec<NodeIssue>,
    non_conforming_nodes: Vec<NodeIssue>,
    from_allowlist_checked: bool,
    to_allowlist_checked: bool,
    missing_from_allowlist_nodes: Vec<NodeIssue>,
    missing_to_allowlist_nodes: Vec<NodeIssue>,
}

#[derive(Debug, Serialize)]
struct PreflightPopulationReport {
    generation: u64,
    from: PopulationSummary,
    to: PopulationSummary,
    unbound: PopulationSummary,
    unrecorded: PopulationSummary,
    invalid: PopulationSummary,
}

#[derive(Debug, Serialize)]
struct PreflightReport {
    ready: bool,
    from_environment_ref: EnvironmentReference,
    to_environment_ref: EnvironmentReference,
    policy: PreflightPolicySummary,
    nodes: PreflightNodesSummary,
    population: PreflightPopulationReport,
    gate_failures: Vec<String>,
}

impl AdminClient {
    pub(super) async fn upgrade_command(
        &self,
        command: RuntimeUpgradeCommands,
    ) -> Result<String, CliError> {
        match command {
            RuntimeUpgradeCommands::State {
                capture,
                target,
                reset,
                state_file,
                dry_run,
                json,
            } => {
                if dry_run && !capture && !reset {
                    return Err(CliError::Argument(
                        "--dry-run applies only to --capture or --reset".to_string(),
                    ));
                }
                self.upgrade_state_command(
                    capture,
                    target,
                    reset,
                    state_file.as_deref(),
                    dry_run,
                    json,
                )
                .await
            }
            RuntimeUpgradeCommands::Preflight {
                from,
                to,
                report_only,
                json,
            } => {
                self.upgrade_preflight_command(from, to, report_only, json)
                    .await
            }
            RuntimeUpgradeCommands::Guards(args) => self.upgrade_guards_command(args).await,
            RuntimeUpgradeCommands::Block(args) => self.upgrade_block_command(args).await,
            RuntimeUpgradeCommands::Evacuate(args) => self.upgrade_evacuate_command(args).await,
            RuntimeUpgradeCommands::WatchPopulation(args) => {
                self.upgrade_watch_population_command(args).await
            }
        }
    }

    async fn fetch_cluster_identity(&self) -> Result<ClusterIdentity, CliError> {
        let url = format!("{}{ADMIN_API_PREFIX}/cluster", self.base_url);
        decode(&self.send(self.http.get(url)).await?, "cluster")
    }

    async fn fetch_upgrade_policy(&self) -> Result<UpgradePolicy, CliError> {
        let body = self
            .send(self.http.get(runtime_environments_url(&self.base_url, "")))
            .await?;
        decode(&body, "runtime environment policy")
    }

    async fn fetch_upgrade_node_pages(&self) -> Result<Vec<UpgradeNodePage>, CliError> {
        let pages = self
            .fetch_pages::<UpgradeNodePage>(
                |after| {
                    let suffix = after.map_or_else(
                        || "/nodes".to_string(),
                        |after| format!("/nodes?after={after}"),
                    );
                    runtime_environments_url(&self.base_url, &suffix)
                },
                None,
                true,
                "node status",
            )
            .await?;
        Ok(pages.into_iter().map(|(_, typed)| typed).collect())
    }

    async fn fetch_upgrade_population(&self) -> Result<UpgradePopulation, CliError> {
        let body = self
            .send(
                self.http
                    .get(runtime_environments_url(&self.base_url, "/population")),
            )
            .await?;
        decode(&body, "population")
    }

    async fn fetch_upgrade_node_timings(
        &self,
    ) -> Result<(NodeInventorySnapshot, Timestamp, tokio::time::Instant), CliError> {
        let url = format!(
            "{}{ADMIN_API_PREFIX}/nodes?include_occupancy=false",
            self.base_url
        );
        let response = self
            .http
            .get(url)
            .timeout(Duration::from_secs(30))
            .send()
            .await
            .map_err(|err| CliError::Transport(err.to_string()))?;
        let received_instant = tokio::time::Instant::now();
        let response_now = parse_http_date(response.headers()).unwrap_or_else(Timestamp::now);
        let status = response.status();
        let body = response
            .text()
            .await
            .map_err(|err| CliError::Transport(err.to_string()))?;
        let body = interpret_response(status, &body)?;
        let rows: Vec<WireNodeTimingRow> = decode(&body, "nodes")?;
        let parse_ts = |raw: &str, field: &str| {
            raw.parse::<Timestamp>()
                .map_err(|err| CliError::Decode(format!("invalid node {field} timestamp: {err}")))
        };
        let mut snapshot = NodeInventorySnapshot::default();
        for row in rows {
            let node_id = row.entry.id;
            if matches!(row.entry.role, NodeRole::Worker | NodeRole::Builder) {
                snapshot.runtime_nodes.insert(node_id, row.entry.role);
            }
            snapshot.entries.insert(node_id, row.entry);
            if let Some(s) = row.status {
                snapshot.timings.insert(
                    node_id,
                    NodeStatusTiming {
                        observed_at: parse_ts(&s.observed_at, "observed_at")?,
                        stale_after: parse_ts(&s.stale_after, "stale_after")?,
                        reachable: s.reachable,
                        execution_inventory: s.execution_inventory,
                    },
                );
            }
        }
        Ok((snapshot, response_now, received_instant))
    }

    async fn upgrade_state_command(
        &self,
        capture: bool,
        target: Option<EnvironmentReference>,
        reset: bool,
        state_file: Option<&Path>,
        dry_run: bool,
        json: bool,
    ) -> Result<String, CliError> {
        let cluster = self.fetch_cluster_identity().await?;
        let store = UpgradeStateStore::new(state_file, cluster.clone(), dry_run)?;
        let path_display = store.path().display().to_string();

        let report = if reset {
            let removed = store.reset()?;
            StateReport {
                exists: removed && dry_run,
                removed: Some(removed),
                ..StateReport::base(StateAction::Reset, dry_run, &cluster, path_display)
            }
        } else if capture {
            let lock = store.lock_for_capture()?;
            let existing = store.load_with_lock(lock.as_ref())?;
            let existed_before = existing.is_some();
            let mut current = existing.unwrap_or_else(|| UpgradeState::new(&cluster));
            let bound_target = target
                .map(|t| current.bind_target(store.path(), store.is_custom_path(), t))
                .transpose()?;
            let captured_baseline = if current.baseline_policy.is_none() {
                let policy = self.fetch_upgrade_policy().await?;
                let confirm = self.fetch_cluster_identity().await?;
                if confirm.id != cluster.id {
                    return Err(confirm
                        .mismatch(store.path(), cluster.id, Some(cluster.name))
                        .into());
                }
                current.capture_baseline_policy(policy.to_saved_snapshot())
            } else {
                false
            };
            store.save(&current, lock.as_ref())?;
            StateReport {
                exists: existed_before || !dry_run,
                captured_baseline: Some(captured_baseline),
                bound_target,
                state: Some(current),
                ..StateReport::base(StateAction::Capture, dry_run, &cluster, path_display)
            }
        } else {
            let existing = store.load()?;
            StateReport {
                exists: existing.is_some(),
                state: existing,
                ..StateReport::base(StateAction::Inspect, false, &cluster, path_display)
            }
        };

        render_output(&report, json, render_state_report)
    }

    async fn verify_cluster_unchanged(
        &self,
        expected: &ClusterIdentity,
        stage: &str,
    ) -> Result<(), CliError> {
        let confirm = self.fetch_cluster_identity().await?;
        if confirm.id != expected.id {
            return Err(CliError::Decode(format!(
                "cluster identity changed during {stage} from {} ({}) to {} ({})",
                expected.name, expected.id, confirm.name, confirm.id
            )));
        }
        Ok(())
    }

    async fn upgrade_preflight_command(
        &self,
        from: EnvironmentReference,
        to: EnvironmentReference,
        report_only: bool,
        json: bool,
    ) -> Result<String, CliError> {
        if from == to {
            return Err(CliError::Argument(
                "--from and --to must name different environments".to_string(),
            ));
        }

        let cluster = self.fetch_cluster_identity().await?;
        let policy = self.fetch_upgrade_policy().await?;
        let node_pages = self.fetch_upgrade_node_pages().await?;
        let (node_snapshot, response_now, timings_instant) =
            self.fetch_upgrade_node_timings().await?;
        let population = self.fetch_upgrade_population().await?;
        let confirm = self.fetch_cluster_identity().await?;
        if confirm.id != cluster.id {
            return Err(CliError::Decode(format!(
                "cluster identity changed during preflight from {} ({}) to {} ({}); re-run preflight",
                cluster.name, cluster.id, confirm.name, confirm.id
            )));
        }
        let eval_now = advance_eval_now(response_now, timings_instant.elapsed());

        let report = evaluate_preflight(
            from,
            to,
            &policy,
            &node_pages,
            &node_snapshot,
            eval_now,
            &population,
        );
        let rendered = render_output(&report, json, render_preflight_report)?;

        if report.ready || report_only {
            return Ok(rendered);
        }
        let count = report.gate_failures.len();
        let plural = if count == 1 { "" } else { "s" };
        Err(CliError::Preflight {
            output: rendered,
            summary: format!("preflight failed: {count} gate failure{plural}"),
        })
    }
}

pub(super) fn render_output<T: Serialize>(
    report: &T,
    json: bool,
    render_text: impl FnOnce(&T) -> String,
) -> Result<String, CliError> {
    if json {
        serde_json::to_string_pretty(report).map_err(|err| CliError::Decode(err.to_string()))
    } else {
        Ok(render_text(report))
    }
}

fn parse_http_date(headers: &header::HeaderMap) -> Option<Timestamp> {
    let raw = headers.get(header::DATE)?.to_str().ok()?.trim();
    jiff::fmt::rfc2822::parse(raw).ok().map(|z| z.timestamp())
}

fn advance_eval_now(response_now: Timestamp, elapsed: Duration) -> Timestamp {
    let signed = SignedDuration::try_from(elapsed).unwrap_or(SignedDuration::MAX);
    response_now
        .saturating_add(signed)
        .unwrap_or(Timestamp::MAX)
}

fn unhealthy_node_status_reason(
    node: &UpgradeNodeStatus,
    timing: Option<&NodeStatusTiming>,
    now: Timestamp,
) -> Option<String> {
    if timing.is_some_and(|t| !t.reachable) {
        return Some("node unreachable".to_string());
    }
    match node.status_fresh {
        Some(true) if timing.is_none_or(|t| t.stale_after > now) => {}
        Some(_) => return Some("stale status".to_string()),
        None => return Some("status never reported".to_string()),
    }
    stale_policy_reason(node, timing, now)
}

/// Verify `policy_received_at` independently of `status_fresh`.
///
/// Older cluster writers and non-policy facet publications advance `observed_at`
/// and `stale_after` without refreshing `execution_policy_received_at`, so a node
/// can report `status_fresh = true` while its enforced-policy evidence is stale.
/// Matches the cluster placement gate (`policy_received_at + (stale_after - observed_at) > now`).
fn stale_policy_reason(
    node: &UpgradeNodeStatus,
    timing: Option<&NodeStatusTiming>,
    now: Timestamp,
) -> Option<String> {
    let raw_received_at = timing
        .and_then(|t| t.execution_inventory.as_ref())
        .map_or(node.policy_received_at.as_deref(), |inv| {
            inv.policy_received_at.as_deref()
        });
    let Some(raw_received_at) = raw_received_at else {
        return Some("policy receipt never reported".to_string());
    };
    let Ok(received_at) = raw_received_at.parse::<Timestamp>() else {
        return Some(format!("invalid policy_received_at ({raw_received_at})"));
    };
    let Some(timing) = timing else {
        return Some("node status window missing".to_string());
    };
    let window = timing.stale_after.duration_since(timing.observed_at);
    if window <= SignedDuration::ZERO {
        return Some("invalid node status freshness window".to_string());
    }
    let reference_now = now.max(timing.observed_at);
    if reference_now.duration_since(received_at) >= window {
        return Some(format!("stale policy (received {raw_received_at})"));
    }
    None
}

fn evaluate_preflight(
    from: EnvironmentReference,
    to: EnvironmentReference,
    policy: &UpgradePolicy,
    node_pages: &[UpgradeNodePage],
    node_snapshot: &NodeInventorySnapshot,
    now: Timestamp,
    population: &UpgradePopulation,
) -> PreflightReport {
    let mut gate_failures = Vec::new();

    let mismatched_node_gen = node_pages
        .iter()
        .map(|page| page.generation)
        .find(|&generation| generation != policy.generation);
    let generation_consistent =
        mismatched_node_gen.is_none() && population.generation == policy.generation;
    if !generation_consistent {
        let nodes_gen = mismatched_node_gen.unwrap_or(policy.generation);
        gate_failures.push(format!(
            "policy generation changed during preflight (policy={}, nodes={nodes_gen}, population={}); re-run preflight",
            policy.generation, population.generation
        ));
    }

    if let Some(default_ref) = policy.default_environment_ref
        && default_ref != from
        && default_ref != to
    {
        gate_failures.push(format!(
            "cluster default is {default_ref}; expected {from} or {to} (or unset)"
        ));
    }

    let from_entry = policy.entry(from);
    let to_entry = policy.entry(to);
    match from_entry.map(|entry| entry.state) {
        Some(PolicyEnvironmentState::Blocked) => gate_failures.push(format!(
            "source environment {from} is blocked in cluster policy"
        )),
        None if policy.default_environment_ref.is_some() => gate_failures.push(format!(
            "source environment {from} is unset in cluster policy while a cluster default is set"
        )),
        _ => {}
    }
    if let Some(entry) = to_entry {
        match entry.state {
            PolicyEnvironmentState::Allowed => {}
            PolicyEnvironmentState::Deprecated => gate_failures.push(format!(
                "target environment {to} is deprecated in cluster policy; expected allowed or unset"
            )),
            PolicyEnvironmentState::Blocked => gate_failures.push(format!(
                "target environment {to} is blocked in cluster policy"
            )),
        }
        if entry.memory_retired {
            gate_failures.push(format!(
                "target environment {to} has checkpoint memory retired in cluster policy"
            ));
        }
    }

    let other_executing_environments: Vec<_> = policy
        .environments
        .iter()
        .filter(|entry| {
            entry.environment_ref != from && entry.environment_ref != to && entry.state.executes()
        })
        .map(|entry| entry.environment_ref)
        .collect();

    // When a cluster default is set, `ExecutionPolicy::narrow` intersects each
    // node's startup allowlist with `cluster.executing`, stripping environments
    // not yet executing in cluster policy. Without a cluster default (or before
    // cluster policy is applied on a node), `enforced.allowed_environment_references`
    // exposes the node's full startup ceiling directly.
    let cluster_checks_from = policy.default_environment_ref.is_none() || policy.executes(from);
    let cluster_checks_to = policy.default_environment_ref.is_none() || policy.executes(to);

    let mut nodes = PreflightNodesSummary {
        generation_consistent,
        ..Default::default()
    };
    let mut deferred_from = 0usize;
    let mut deferred_to = 0usize;
    let mut paged_runtime_nodes = BTreeMap::new();
    let mut policy_evidence_changed = false;

    for node in node_pages.iter().flat_map(|page| &page.nodes) {
        match node.role {
            NodeRole::Worker => nodes.worker_nodes += 1,
            NodeRole::Builder => nodes.builder_nodes += 1,
            NodeRole::Cluster => nodes.cluster_nodes += 1,
        }
        if !node.is_runtime_node() {
            continue;
        }
        paged_runtime_nodes.insert(node.node_id, node.role);
        let timing = node_snapshot.timings.get(&node.node_id);
        if timing
            .and_then(|t| t.execution_inventory.as_ref())
            .is_some_and(|inv| inv.policy != node.enforced)
        {
            policy_evidence_changed = true;
        }
        if timing.is_some_and(|t| !t.reachable) {
            nodes
                .stale_or_unreported_nodes
                .push(NodeIssue::from_node(node, "node unreachable"));
            continue;
        }
        match node.status_fresh {
            Some(true) if timing.is_none_or(|t| t.stale_after > now) => {}
            Some(_) => {
                nodes
                    .stale_or_unreported_nodes
                    .push(NodeIssue::from_node(node, "stale status"));
                continue;
            }
            None => {
                nodes
                    .stale_or_unreported_nodes
                    .push(NodeIssue::from_node(node, "status never reported"));
                continue;
            }
        }
        if let Some(reason) = stale_policy_reason(node, timing, now) {
            nodes
                .stale_or_unreported_nodes
                .push(NodeIssue::from_node(node, reason));
            continue;
        }
        // Require `applied_current == Some(true)` at generation 0 as well: when
        // `SPACE_INTERNAL_API_RUNTIME_DESIRED_STATE_ENABLED` is enabled, nodes
        // apply generation 0 (`applied_current: Some(true)`), whereas `None`
        // indicates cluster policy delivery is disabled or unsupported on the node.
        if node.conformance != NodeConformance::Conforms || node.applied_current != Some(true) {
            nodes
                .non_conforming_nodes
                .push(NodeIssue::from_node(node, node.non_conformance_detail()));
            continue;
        }

        nodes.healthy_conforming_runtime_nodes += 1;
        let allowed = node
            .enforced
            .as_ref()
            .map_or(&[][..], |p| &p.allowed_environment_references);
        if !cluster_checks_from {
            deferred_from += 1;
        } else if !allowed.contains(&from) {
            nodes
                .missing_from_allowlist_nodes
                .push(NodeIssue::from_node(
                    node,
                    "enforced allowlist excludes --from",
                ));
        }
        if !cluster_checks_to {
            deferred_to += 1;
        } else if !allowed.contains(&to) {
            nodes.missing_to_allowlist_nodes.push(NodeIssue::from_node(
                node,
                "enforced allowlist excludes --to",
            ));
        }
    }

    nodes.from_allowlist_checked = nodes.healthy_conforming_runtime_nodes > 0 && deferred_from == 0;
    nodes.to_allowlist_checked = nodes.healthy_conforming_runtime_nodes > 0 && deferred_to == 0;

    if paged_runtime_nodes != node_snapshot.runtime_nodes {
        gate_failures
            .push("runtime node inventory changed during preflight; re-run preflight".to_string());
    }
    if policy_evidence_changed {
        gate_failures.push(
            "runtime node policy evidence changed during preflight; re-run preflight".to_string(),
        );
    }
    if nodes.worker_nodes == 0 {
        gate_failures.push("no worker nodes registered in cluster".to_string());
    }
    let mut push_issues = |label: &str, issues: &[NodeIssue]| {
        if !issues.is_empty() {
            gate_failures.push(format_node_issues(label, issues));
        }
    };
    push_issues(
        "stale or unreported runtime node",
        &nodes.stale_or_unreported_nodes,
    );
    push_issues("non-conforming runtime node", &nodes.non_conforming_nodes);
    push_issues(
        "runtime node allowlist excludes source environment",
        &nodes.missing_from_allowlist_nodes,
    );
    push_issues(
        "runtime node allowlist excludes target environment",
        &nodes.missing_to_allowlist_nodes,
    );

    if population.invalid.sandboxes > 0 || population.invalid.template_releases > 0 {
        gate_failures.push(format!(
            "population has unknown-environment bindings ({} sandboxes, {} template releases)",
            population.invalid.sandboxes, population.invalid.template_releases
        ));
    }

    PreflightReport {
        ready: gate_failures.is_empty(),
        from_environment_ref: from,
        to_environment_ref: to,
        policy: PreflightPolicySummary {
            generation: policy.generation,
            default_environment_ref: policy.default_environment_ref,
            legacy_unbound_allowed: policy.legacy_unbound_allowed,
            from_state: from_entry.map(|entry| entry.state),
            from_memory_retired: from_entry.is_some_and(|entry| entry.memory_retired),
            to_state: to_entry.map(|entry| entry.state),
            to_memory_retired: to_entry.is_some_and(|entry| entry.memory_retired),
            other_executing_environments,
        },
        nodes,
        population: PreflightPopulationReport {
            generation: population.generation,
            from: PopulationSummary::from(&population.counts_for(from)),
            to: PopulationSummary::from(&population.counts_for(to)),
            unbound: PopulationSummary::from(&population.unbound),
            unrecorded: PopulationSummary::from(&population.unrecorded),
            invalid: PopulationSummary::from(&population.invalid),
        },
        gate_failures,
    }
}

fn format_node_issues(label: &str, issues: &[NodeIssue]) -> String {
    let count = issues.len();
    let plural = if count == 1 { "" } else { "s" };
    let preview = issues
        .iter()
        .take(5)
        .map(NodeIssue::compact_label)
        .collect::<Vec<_>>()
        .join(", ");
    match count.saturating_sub(5) {
        0 => format!("{count} {label}{plural}: {preview}"),
        more => format!("{count} {label}{plural}: {preview}, and {more} more"),
    }
}

fn describe_legacy(legacy: Option<bool>) -> &'static str {
    match legacy {
        None => "unset",
        Some(true) => "allowed",
        Some(false) => "refused",
    }
}

fn opt_env(env: Option<EnvironmentReference>) -> String {
    env.map_or_else(|| "unset".to_string(), |e| e.to_string())
}

fn render_state_report(report: &StateReport) -> String {
    let mut out = format!(
        "Cluster: {} ({})\nState file: {}\n",
        report.cluster_name, report.cluster_id, report.state_file
    );
    match report.action {
        StateAction::Reset => {
            match (report.removed == Some(true), report.dry_run) {
                (true, true) => out.push_str("Dry run — would remove rollback state file."),
                (true, false) => out.push_str("Removed rollback state file."),
                (false, _) => out.push_str("No rollback state file exists for this cluster."),
            }
            return out;
        }
        StateAction::Capture => {
            let baseline = if report.captured_baseline == Some(true) {
                "captured baseline policy"
            } else {
                "kept existing baseline policy"
            };
            let target = match report.bound_target {
                Some(true) => ", bound target environment",
                Some(false) => ", target environment already bound",
                None => "",
            };
            let heading = if report.dry_run {
                "Dry run — capture"
            } else {
                "Capture"
            };
            out.push_str(&format!("{heading}: {baseline}{target}.\n"));
        }
        StateAction::Inspect => {}
    }

    let Some(state) = &report.state else {
        out.push_str("Status: not initialized (run `space-admin-cli runtime upgrade state --capture` before mutating policy).");
        return out;
    };

    out.push_str(&format!(
        "Schema version: {}\nTarget environment: {}\n",
        state.schema_version,
        opt_env(state.target_environment)
    ));
    match &state.baseline_policy {
        None => out.push_str("Baseline policy: not captured"),
        Some(b) => out.push_str(&format!(
            "Baseline policy: generation {}, default {}, legacy unbound {} ({} environment state(s))",
            b.generation,
            opt_env(b.default_environment_ref),
            describe_legacy(b.legacy_unbound_allowed),
            b.environments.len()
        )),
    }
    for line in state.summary_lines() {
        out.push('\n');
        out.push_str(&line);
    }
    out
}

fn format_policy_state(state: Option<PolicyEnvironmentState>, memory_retired: bool) -> String {
    let base = state.map_or("unset", PolicyEnvironmentState::as_str);
    if memory_retired {
        format!("{base} (memory retired)")
    } else {
        base.to_string()
    }
}

fn format_population_row(s: &PopulationSummary) -> (String, String) {
    let sandboxes = if s.sandboxes_not_runnable == 0 {
        s.sandboxes.to_string()
    } else {
        format!(
            "{} ({} runnable, {} can't run)",
            s.sandboxes, s.runnable_sandboxes, s.sandboxes_not_runnable
        )
    };
    let releases = if s.template_releases == 0 {
        "0".to_string()
    } else {
        format!(
            "{} ({} in use)",
            s.template_releases, s.template_releases_in_use
        )
    };
    (sandboxes, releases)
}

fn render_preflight_report(report: &PreflightReport) -> String {
    let verdict = if report.ready { "READY" } else { "NOT READY" };
    let mut out = format!(
        "Runtime upgrade preflight: {verdict}\nFrom: {}\nTo:   {}\nPolicy generation: {} (default: {}, legacy unbound: {})\nSource policy state: {}\nTarget policy state: {}\n",
        report.from_environment_ref,
        report.to_environment_ref,
        report.policy.generation,
        opt_env(report.policy.default_environment_ref),
        describe_legacy(report.policy.legacy_unbound_allowed),
        format_policy_state(report.policy.from_state, report.policy.from_memory_retired),
        format_policy_state(report.policy.to_state, report.policy.to_memory_retired),
    );
    if !report.policy.other_executing_environments.is_empty() {
        let others = report
            .policy
            .other_executing_environments
            .iter()
            .map(|env| short_ref(&env.to_string()))
            .collect::<Vec<_>>()
            .join(", ");
        out.push_str(&format!("Other executing environments: {others}\n"));
    }

    let n = &report.nodes;
    out.push_str(&format!(
        "Runtime nodes: {}/{} healthy & conforming ({} worker, {} builder; {} cluster control-plane ignored)\n",
        n.healthy_conforming_runtime_nodes,
        n.worker_nodes + n.builder_nodes,
        n.worker_nodes,
        n.builder_nodes,
        n.cluster_nodes,
    ));
    if !n.from_allowlist_checked {
        out.push_str(if n.healthy_conforming_runtime_nodes == 0 {
            "Source node allowlist: not checked (no healthy conforming runtime nodes)\n"
        } else {
            "Source node allowlist: deferred while source environment is not executing in cluster policy\n"
        });
    }
    if !n.to_allowlist_checked {
        out.push_str(if n.healthy_conforming_runtime_nodes == 0 {
            "Target node allowlist: not checked (no healthy conforming runtime nodes)\n"
        } else {
            "Target node allowlist: deferred until target environment is allowed in cluster policy\n"
        });
    }

    let mut table = Table::new();
    table.load_style(UTF8_FULL_CONDENSED);
    table.set_header(vec!["BUCKET", "SANDBOXES", "TEMPLATE RELEASES"]);
    let from_label = format!(
        "from ({})",
        short_ref(&report.from_environment_ref.to_string())
    );
    let to_label = format!("to ({})", short_ref(&report.to_environment_ref.to_string()));
    for (bucket, summary) in [
        (from_label.as_str(), &report.population.from),
        (to_label.as_str(), &report.population.to),
        ("unbound", &report.population.unbound),
        ("unrecorded", &report.population.unrecorded),
        ("invalid", &report.population.invalid),
    ] {
        let (sandboxes, releases) = format_population_row(summary);
        table.add_row(vec![bucket.to_string(), sandboxes, releases]);
    }
    out.push_str(&table.to_string());

    if !report.gate_failures.is_empty() {
        out.push_str("\nGate failures:");
        for failure in &report.gate_failures {
            out.push_str(&format!("\n- {failure}"));
        }
    }
    out
}

#[cfg(test)]
mod block_watch_tests;
#[cfg(test)]
mod evacuate_tests;
#[cfg(test)]
mod guards_tests;
#[cfg(test)]
mod tests;
