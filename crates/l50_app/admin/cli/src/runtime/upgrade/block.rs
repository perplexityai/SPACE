//! `space-admin-cli runtime upgrade block`: 0-day environment policy blocking,
//! pre-mutation rollback state capture, and runtime-node convergence tracking.
use super::{
    ADMIN_API_PREFIX, AdminClient, CliError, ClusterIdentity, PolicyEnvironmentState,
    PopulationSummary, UpgradePolicy, UpgradePopulation, UpgradeState, UpgradeStateStore,
    advance_eval_now, append_titled_list, describe_legacy, finish_upgrade_gate, format_node_issues,
    lagging::{
        BlockEnvironmentOutcome, BlockNodesSummary, LaggingNodeFenceStatus, LaggingRuntimeNode,
        collect_node_scan_consistency_failures, dedup_environments, evaluate_block_nodes,
        is_active_allowed_default, summarize_fence_gaps, validate_active_target_default,
    },
    new_condensed_table, opt_env, parse_duration, parse_positive_duration, poll_until_deadline,
};
use crate::{
    admin_client::action_url,
    runtime::{Paged, decode, runtime_environments_url, with_query},
};
use futures_util::StreamExt;
use pplx_space_execution_spec::EnvironmentReference;
use serde::Deserialize;
use std::{path::PathBuf, time::Duration};
use uuid::Uuid;
mod render;
use render::{
    BlockEnvironmentPlan, BlockReport, BlockStateCaptureSummary, UnattributedPopulationSummary,
    render_block_report,
};
const POLICY_CHECK: &str = "runtime env list";
const CORDON_CONCURRENCY: usize = 4;
const MAX_STALE_POLICY_RETRIES: usize = 3;
#[derive(clap::Args)]
pub(crate) struct RuntimeUpgradeBlockArgs {
    /// Vulnerable environment to block (repeatable).
    #[arg(long = "environment", value_name = "ENVIRONMENT", required = true)]
    pub(crate) environments: Vec<EnvironmentReference>,
    /// Safe target environment guarded against self-blocking and bound in rollback state.
    #[arg(long, value_name = "ENVIRONMENT")]
    pub(crate) target: Option<EnvironmentReference>,
    /// Audit reason recorded on each policy write.
    #[arg(long)]
    pub(crate) reason: String,
    /// Block even when runnable sandboxes, in-use releases, or template campaigns depend on it.
    #[arg(long)]
    pub(crate) strand: bool,
    /// How long to wait for runtime nodes to enforce the block (`0s` checks once).
    #[arg(long, value_name = "DURATION", default_value = "30s", value_parser = parse_duration)]
    pub(crate) wait_timeout: Duration,
    /// Delay between runtime-node convergence polls (`ms`, `s`, `m`, or `h`).
    #[arg(long, value_name = "DURATION", default_value = "2s", value_parser = parse_positive_duration)]
    pub(crate) poll_interval: Duration,
    /// Cordon runtime nodes still lagging after `--wait-timeout` where supported.
    #[arg(long)]
    pub(crate) cordon_lagging: bool,
    /// Require `legacy_unbound_allowed = false` in cluster policy and on every runtime node.
    #[arg(long)]
    pub(crate) require_legacy_unbound_refused: bool,
    /// Override the local rollback state file path.
    #[arg(long, value_name = "FILE")]
    pub(crate) state_file: Option<PathBuf>,
    /// Exit 0 even when convergence or policy gates fail.
    #[arg(long)]
    pub(crate) report_only: bool,
    /// Preview preconditions and outcomes without mutating cluster or local state.
    #[arg(long)]
    pub(crate) dry_run: bool,
    /// Emit structured JSON instead of a formatted report.
    #[arg(long)]
    pub(crate) json: bool,
}
type BaselineHandle<'a> = (
    &'a mut UpgradeState,
    &'a UpgradeStateStore,
    Option<&'a super::state::StateFileLock>,
);
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum UnfinishedCampaignKind {
    Templates,
    #[serde(other)]
    Other,
}
#[derive(Debug, Deserialize)]
struct UnfinishedCampaign {
    id: Uuid,
    kind: UnfinishedCampaignKind,
    from_environment_ref: EnvironmentReference,
}
#[derive(Debug, Deserialize)]
struct UnfinishedCampaignPage {
    campaigns: Vec<UnfinishedCampaign>,
    next_after: Option<Uuid>,
}
impl Paged for UnfinishedCampaignPage {
    fn next_after(&self) -> Option<Uuid> {
        self.next_after
    }
}
#[derive(Debug, Deserialize)]
struct SetStateWireResponse {
    generation: u64,
}
fn evaluate_block_environments(
    environments: &[EnvironmentReference],
    strand_flag: bool,
    policy: &UpgradePolicy,
    population: &UpgradePopulation,
    unattributed: &UnattributedPopulationSummary,
    template_campaigns: &[UnfinishedCampaign],
) -> Vec<BlockEnvironmentPlan> {
    environments
        .iter()
        .map(|&environment_ref| {
            let entry = policy.entry(environment_ref);
            let previous_state = entry.map(|e| e.state);
            let already_blocked = previous_state == Some(PolicyEnvironmentState::Blocked);
            let executes = entry.map_or(policy.default_environment_ref.is_none(), |e| {
                e.state.executes()
            });
            let bound_counts = population.counts_for(environment_ref);
            let matching_campaigns: Vec<Uuid> = template_campaigns
                .iter()
                .filter(|c| {
                    c.kind == UnfinishedCampaignKind::Templates
                        && c.from_environment_ref == environment_ref
                })
                .map(|c| c.id)
                .collect();
            let requires_strand = !already_blocked
                && executes
                && (bound_counts.runnable_sandboxes() > 0
                    || bound_counts.template_releases_in_use > 0
                    || unattributed.gates()
                    || !matching_campaigns.is_empty());
            let outcome = match (already_blocked, requires_strand, strand_flag) {
                (true, _, _) => BlockEnvironmentOutcome::AlreadyBlocked,
                (false, true, false) => BlockEnvironmentOutcome::RequiresStrand,
                (false, true, true) => BlockEnvironmentOutcome::WouldBlockWithStrand,
                (false, false, _) => BlockEnvironmentOutcome::WouldBlockCleanly,
            };
            BlockEnvironmentPlan {
                environment_ref,
                previous_state,
                outcome,
                requires_strand,
                applied_generation: already_blocked.then_some(policy.generation),
                error: None,
                bound: PopulationSummary::from(&bound_counts),
                unfinished_template_campaigns: matching_campaigns,
            }
        })
        .collect()
}
impl AdminClient {
    pub(super) async fn upgrade_block_command(
        &self,
        args: RuntimeUpgradeBlockArgs,
    ) -> Result<String, CliError> {
        const REASON_MAX_CHARS: usize = 1024;
        if args.reason.trim().is_empty() {
            return Err(CliError::Argument("--reason must not be empty".to_string()));
        }
        let reason_chars = args.reason.chars().count();
        if reason_chars > REASON_MAX_CHARS {
            return Err(CliError::Argument(format!(
                "--reason must not exceed {REASON_MAX_CHARS} characters (got {reason_chars})"
            )));
        }
        let environments = dedup_environments(&args.environments);
        if let Some(target) = args.target
            && environments.contains(&target)
        {
            return Err(CliError::Argument(format!(
                "--target {target} must not appear in --environment"
            )));
        }
        let cluster = self.fetch_cluster_identity().await?;
        let policy = self.fetch_upgrade_policy().await?;
        validate_block_default_guard(&environments, &policy)?;
        let store =
            UpgradeStateStore::new(args.state_file.as_deref(), cluster.clone(), args.dry_run)?;
        let state_path_display = store.path().display().to_string();
        let lock = store.lock_for_capture()?;
        let existing_state = store.load_with_lock(lock.as_ref())?;
        let saved_target = existing_state.as_ref().and_then(|s| s.target_environment);
        if let Some(st) = saved_target
            && environments.contains(&st)
        {
            return Err(CliError::Argument(format!(
                "environment {st} is bound as the upgrade target in rollback state file {state_path_display}; refusing to block it"
            )));
        }
        let effective_target = args.target.or(saved_target);
        validate_active_target_default(effective_target, &policy, "blocking")
            .map_err(CliError::Argument)?;
        let population = self.fetch_upgrade_population().await?;
        let unattributed = UnattributedPopulationSummary::from_population(&population);
        let template_campaigns = self.fetch_unfinished_campaigns().await?;
        let mut plans = evaluate_block_environments(
            &environments,
            args.strand,
            &policy,
            &population,
            &unattributed,
            &template_campaigns,
        );
        let (unattr_sbx, unattr_rel) = unattributed.counts();
        let missing_strand: Vec<_> = plans
            .iter()
            .filter(|p| p.outcome == BlockEnvironmentOutcome::RequiresStrand)
            .map(|p| format!("blocking {} requires --strand ({} bound runnable sandbox(es), {} bound in-use release(s), {unattr_sbx} unattributed runnable sandbox(es), {unattr_rel} unattributed in-use release(s), {} unfinished template campaign(s))", p.environment_ref, p.bound.runnable_sandboxes, p.bound.template_releases_in_use, p.unfinished_template_campaigns.len()))
            .collect();
        let (mut warnings, mut write_failures, mut state_capture, mut expected_generation) =
            (Vec::new(), Vec::new(), None, policy.generation);
        let (mut unconfirmed_envs, mut any_committed) = (Vec::new(), false);
        if missing_strand.is_empty() {
            let prior_state = existing_state.clone();
            let mut state_doc = existing_state.unwrap_or_else(|| UpgradeState::new(&cluster));
            let bound_target = args
                .target
                .map(|t| state_doc.bind_target(store.path(), store.is_custom_path(), t))
                .transpose()?;
            let confirm = self.fetch_cluster_identity().await?;
            if confirm.id != cluster.id {
                return Err(confirm
                    .mismatch(store.path(), cluster.id, Some(cluster.name))
                    .into());
            }
            let captured_baseline = state_doc.baseline_policy.is_none()
                && state_doc.capture_baseline_policy(policy.to_saved_snapshot());
            let state_mutated =
                prior_state.is_none() || captured_baseline || bound_target.is_some();
            let restore_state = |prior: Option<&UpgradeState>| {
                if let Some(prev) = prior {
                    store.save(prev, lock.as_ref())
                } else {
                    store.remove_with_lock(lock.as_ref()).map(|_| ())
                }
            };
            if let Err(save_err) = store.save(&state_doc, lock.as_ref()) {
                let mut msg = format!(
                    "failed to save rollback state at {}: {save_err}; inspect the saved state file before retrying or restoring",
                    store.path().display()
                );
                if !args.dry_run
                    && state_mutated
                    && let Err(cleanup_err) = restore_state(prior_state.as_ref())
                {
                    msg.push_str(&format!(" (cleanup also failed: {cleanup_err})"));
                }
                return Err(CliError::Transport(msg));
            }
            state_capture = Some(BlockStateCaptureSummary {
                state_file: state_path_display,
                captured_baseline,
                bound_target,
            });
            if !args.dry_run {
                let bh = captured_baseline.then_some((&mut state_doc, &store, lock.as_ref()));
                let res = self
                    .apply_environment_blocks(
                        &mut plans,
                        effective_target,
                        &args.reason,
                        args.strand,
                        &policy,
                        &cluster,
                        bh,
                    )
                    .await;
                match res {
                    Ok(r) => {
                        (
                            expected_generation,
                            write_failures,
                            any_committed,
                            unconfirmed_envs,
                        ) = r;
                        if !any_committed && unconfirmed_envs.is_empty() && state_mutated {
                            match restore_state(prior_state.as_ref()) {
                                Ok(()) => state_capture = None,
                                Err(cleanup_err) => {
                                    return Err(CliError::Transport(format!(
                                        "failed to clean up uncommitted rollback state at {}: {cleanup_err}; inspect the saved state file before retrying or restoring",
                                        store.path().display()
                                    )));
                                }
                            }
                        }
                    }
                    Err(err) => {
                        if state_mutated
                            && let Err(cleanup_err) = restore_state(prior_state.as_ref())
                        {
                            let note = format!(
                                "also failed to clean up uncommitted rollback state at {}: {cleanup_err}; inspect the saved state file before retrying or restoring",
                                store.path().display()
                            );
                            return Err(match err {
                                CliError::Decode(msg) => CliError::Decode(format!("{msg}; {note}")),
                                CliError::Argument(msg) => {
                                    CliError::Argument(format!("{msg}; {note}"))
                                }
                                CliError::Transport(msg) => {
                                    CliError::Transport(format!("{msg}; {note}"))
                                }
                                other => CliError::Transport(format!("{other}; {note}")),
                            });
                        }
                        return Err(err);
                    }
                }
            }
        } else if !args.dry_run {
            mark_remaining_unattempted(
                &mut plans,
                &mut write_failures,
                "not attempted because another environment requires --strand",
            );
        }
        drop(lock);
        let confirmed_blocked: Vec<EnvironmentReference> =
            if args.dry_run || !missing_strand.is_empty() {
                environments.clone()
            } else {
                use BlockEnvironmentOutcome::{AlreadyBlocked, BlockedCleanly, BlockedWithStrand};
                plans
                    .iter()
                    .filter(|p| {
                        matches!(
                            p.outcome,
                            AlreadyBlocked | BlockedCleanly | BlockedWithStrand
                        )
                    })
                    .map(|p| p.environment_ref)
                    .collect()
            };
        let has_confirmed_blocks = !args.dry_run
            && missing_strand.is_empty()
            && (!confirmed_blocked.is_empty() || any_committed || !unconfirmed_envs.is_empty());
        let mut gate_failures = missing_strand.clone();
        gate_failures.extend(write_failures);
        let dry_mode = args.dry_run || !missing_strand.is_empty();
        let (mut nodes, live_policy, reconcile_nudged, polls, scan_fresh) = match self
            .poll_block_convergence(
                &confirmed_blocked,
                &unconfirmed_envs,
                expected_generation,
                dry_mode,
                dry_mode || (confirmed_blocked.is_empty() && unconfirmed_envs.is_empty()),
                &args,
                &cluster,
                &mut warnings,
            )
            .await
        {
            Ok((n, lp, nudged, polls, fresh)) => (n, Some(lp), nudged, polls, fresh),
            Err(err) if has_confirmed_blocks => {
                let msg = format!(
                    "post-block convergence scan failed ({err}); re-run `runtime upgrade block` to verify node fencing"
                );
                warnings.push(msg.clone());
                gate_failures.push(msg);
                (
                    BlockNodesSummary {
                        expected_generation,
                        ..Default::default()
                    },
                    None,
                    false,
                    0,
                    false,
                )
            }
            Err(err) => return Err(err),
        };
        if !unconfirmed_envs.is_empty() {
            let rb = if let Some(lp) = live_policy.as_ref() {
                Some(lp.clone())
            } else if let Ok(lp) = self.fetch_upgrade_policy().await
                && self
                    .verify_cluster_unchanged(&cluster, "unconfirmed write readback")
                    .await
                    .is_ok()
            {
                Some(lp)
            } else {
                None
            };
            if let Some(lp) = rb.as_ref() {
                for &env in &unconfirmed_envs {
                    let st = lp.entry(env).map_or("unset", |e| e.state.as_str());
                    warnings.push(format!("observed live policy for {env} after unconfirmed write: state={st} at generation {} (writer unattributed)", lp.generation));
                }
            }
        }
        let mut push_warn_fail = |msg: String| {
            warnings.push(msg.clone());
            gate_failures.push(msg);
        };
        if args.dry_run
            && let Some(lp) = live_policy.as_ref()
            && lp.generation != expected_generation
        {
            push_warn_fail(format!(
                "dry-run preview policy generation changed from {expected_generation} to {}; retry to re-evaluate strand requirements",
                lp.generation
            ));
        }
        if args.cordon_lagging
            && has_confirmed_blocks
            && !confirmed_blocked.is_empty()
            && let Some(lp) = live_policy.as_ref()
            && nodes.blocked_policy_intact
            && nodes.scan_consistent()
            && !nodes.lagging_nodes.is_empty()
        {
            if !scan_fresh {
                push_warn_fail("post-block convergence scan timed out before a fresh check completed; fencing not verified and no cordon requests sent".into());
            } else {
                // Client-side policy check before `:cordon` (non-atomic with cordoning).
                let all_blocked =
                    |p: &UpgradePolicy| confirmed_blocked.iter().all(|&e| is_blocked(p, e));
                match self.fetch_upgrade_policy().await {
                    Ok(rc)
                        if rc.generation == lp.generation
                            && all_blocked(&rc)
                            && effective_target
                                .is_none_or(|t| is_active_allowed_default(&rc, t)) =>
                    {
                        match self
                            .verify_cluster_unchanged(&cluster, "cordon dispatch")
                            .await
                        {
                            Ok(()) => {
                                self.cordon_lagging_runtime_nodes(&mut nodes.lagging_nodes)
                                    .await;
                            }
                            Err(err) => push_warn_fail(format!(
                                "cluster verification failed before cordon dispatch ({err}); no cordon requests sent"
                            )),
                        }
                    }
                    Ok(rc) => {
                        nodes.blocked_policy_intact = all_blocked(&rc);
                        push_warn_fail(format!(
                            "live runtime policy or target default changed at generation {} before cordon dispatch; no cordon requests sent",
                            rc.generation
                        ));
                    }
                    Err(err) => push_warn_fail(format!(
                        "failed to revalidate live policy before cordon dispatch ({err}); no cordon requests sent"
                    )),
                }
            }
        }
        if let Some(lp) = live_policy.as_ref() {
            collect_block_node_failures(
                &confirmed_blocked,
                effective_target,
                has_confirmed_blocks,
                &nodes,
                lp,
                args.require_legacy_unbound_refused,
                &mut gate_failures,
            );
        }
        let fence_gaps = summarize_fence_gaps(&nodes.lagging_nodes, live_policy.as_ref());
        let report = BlockReport {
            contained: gate_failures.is_empty(),
            dry_run: args.dry_run,
            cluster_id: cluster.id,
            cluster_name: cluster.name,
            policy_generation: live_policy.as_ref().map(|p| p.generation),
            live_policy_available: live_policy.is_some(),
            default_environment_ref: live_policy.as_ref().and_then(|p| p.default_environment_ref),
            legacy_unbound_allowed: live_policy.as_ref().and_then(|p| p.legacy_unbound_allowed),
            state_capture,
            reconcile_nudged,
            polls,
            environments: plans,
            unattributed,
            nodes,
            fence_gaps,
            warnings,
            gate_failures,
        };
        let count = report.gate_failures.len();
        finish_upgrade_gate(
            &report,
            report.contained,
            args.report_only,
            args.json,
            render_block_report,
            || {
                format!(
                    "runtime upgrade block incomplete: {count} gate failure{}",
                    if count == 1 { "" } else { "s" }
                )
            },
        )
    }
    async fn fetch_unfinished_campaigns(&self) -> Result<Vec<UnfinishedCampaign>, CliError> {
        let base = format!(
            "{}{ADMIN_API_PREFIX}/runtime-upgrade-campaigns",
            self.base_url
        );
        let url_for = |after: Option<Uuid>| {
            with_query(
                base.clone(),
                &[
                    ("unfinished", Some("true".into())),
                    ("after", after.map(|id| id.to_string())),
                ],
            )
        };
        let first = match self
            .fetch_pages::<UnfinishedCampaignPage>(&url_for, None, false, "campaign list")
            .await
        {
            Ok(pages) => pages,
            Err(CliError::Api { status: 404, .. }) => return Ok(Vec::new()),
            Err(err) => return Err(err),
        };
        let mut campaigns = Vec::new();
        let mut next_after = None;
        for (_, page) in first {
            next_after = page.next_after;
            campaigns.extend(page.campaigns);
        }
        if let Some(after) = next_after {
            let rest = self
                .fetch_pages::<UnfinishedCampaignPage>(&url_for, Some(after), true, "campaign list")
                .await?;
            campaigns.extend(rest.into_iter().flat_map(|(_, p)| p.campaigns));
        }
        Ok(campaigns)
    }
    #[allow(
        clippy::too_many_arguments,
        reason = "internal helper borrowing independent mutable/immutable orchestration state from upgrade_block_command without an extra one-off wrapper struct"
    )]
    async fn apply_environment_blocks(
        &self,
        plans: &mut [BlockEnvironmentPlan],
        target: Option<EnvironmentReference>,
        reason: &str,
        allow_strand: bool,
        initial_policy: &UpgradePolicy,
        cluster: &ClusterIdentity,
        mut new_baseline: Option<BaselineHandle<'_>>,
    ) -> Result<(u64, Vec<String>, bool, Vec<EnvironmentReference>), CliError> {
        let (mut latest_gen, mut failures, mut any_committed, mut unconfirmed) =
            (initial_policy.generation, Vec::new(), false, Vec::new());
        let mut iter = plans.iter_mut();
        let mut first_write = true;
        for plan in iter.by_ref() {
            let env = plan.environment_ref;
            let (mut put_sent, mut put_attempted) = (false, false);
            let seeded = (first_write && new_baseline.is_some()).then_some(initial_policy);
            let refresh_baseline = (!any_committed && unconfirmed.is_empty())
                .then_some(new_baseline.as_mut())
                .flatten();
            let res = self
                .attempt_block_at_latest(
                    env,
                    target,
                    reason,
                    plan.requires_strand && allow_strand,
                    allow_strand,
                    cluster,
                    seeded,
                    refresh_baseline,
                    &mut put_sent,
                    &mut put_attempted,
                )
                .await;
            if put_attempted {
                first_write = false;
            }
            match res {
                Ok((_, prev_state, BlockEnvironmentOutcome::RequiresStrand, detail)) => {
                    plan.previous_state = prev_state;
                    plan.requires_strand = true;
                    plan.outcome = BlockEnvironmentOutcome::RequiresStrand;
                    let msg = match detail {
                        Some(detail) => format!(
                            "blocking {env} requires --strand after concurrent cluster activity: {detail}"
                        ),
                        None => format!(
                            "blocking {env} requires --strand after concurrent cluster activity"
                        ),
                    };
                    plan.error = Some(msg.clone());
                    failures.push(msg);
                    mark_remaining_unattempted(
                        iter,
                        &mut failures,
                        "not attempted after earlier block failure",
                    );
                    break;
                }
                Ok((generation, prev_state, outcome, _)) => {
                    latest_gen = generation;
                    plan.previous_state = prev_state;
                    plan.applied_generation = Some(generation);
                    plan.requires_strand |= outcome == BlockEnvironmentOutcome::BlockedWithStrand;
                    plan.outcome = outcome;
                    any_committed |= matches!(
                        outcome,
                        BlockEnvironmentOutcome::BlockedCleanly
                            | BlockEnvironmentOutcome::BlockedWithStrand
                    );
                }
                Err(err) if !any_committed && unconfirmed.is_empty() && !put_sent => {
                    return Err(err);
                }
                Err(err) => {
                    let msg = if put_sent {
                        unconfirmed.push(env);
                        format!(
                            "failed to block {env} (write outcome unconfirmed; check live policy with `{POLICY_CHECK}` before retrying): {err}"
                        )
                    } else {
                        format!("failed to block {env}: {err}")
                    };
                    plan.outcome = BlockEnvironmentOutcome::Failed;
                    plan.error = Some(err.to_string());
                    failures.push(msg);
                    mark_remaining_unattempted(
                        iter,
                        &mut failures,
                        "not attempted after earlier block failure",
                    );
                    break;
                }
            }
        }
        Ok((latest_gen, failures, any_committed, unconfirmed))
    }
    #[allow(
        clippy::too_many_arguments,
        reason = "internal stale-generation retry helper taking borrowed cluster/state handles from apply_environment_blocks"
    )]
    async fn attempt_block_at_latest(
        &self,
        environment: EnvironmentReference,
        target: Option<EnvironmentReference>,
        reason: &str,
        mut send_strand: bool,
        allow_strand: bool,
        cluster: &ClusterIdentity,
        seeded_policy: Option<&UpgradePolicy>,
        mut refresh_baseline: Option<&mut BaselineHandle<'_>>,
        put_sent: &mut bool,
        put_attempted: &mut bool,
    ) -> Result<
        (
            u64,
            Option<PolicyEnvironmentState>,
            BlockEnvironmentOutcome,
            Option<String>,
        ),
        CliError,
    > {
        for attempt in 0..=MAX_STALE_POLICY_RETRIES {
            let current = match (attempt, seeded_policy) {
                (0, Some(p)) => p.clone(),
                _ => self.fetch_upgrade_policy().await?,
            };
            let prev_state = current.entry(environment).map(|e| e.state);
            if attempt > 0 || seeded_policy.is_none() {
                self.verify_cluster_unchanged(cluster, "block baseline refresh")
                    .await?;
            }
            validate_block_default_guard(&[environment], &current)?;
            validate_active_target_default(target, &current, "blocking")
                .map_err(CliError::Argument)?;
            if (attempt > 0 || seeded_policy.is_none())
                && !*put_sent
                && let Some((doc, store, lock)) = refresh_baseline.as_deref_mut()
                && doc
                    .baseline_policy
                    .as_ref()
                    .is_none_or(|b| b.generation != current.generation)
            {
                doc.baseline_policy = Some(current.to_saved_snapshot());
                store.save(doc, *lock)?;
            }
            if is_blocked(&current, environment) {
                return Ok((
                    current.generation,
                    prev_state,
                    BlockEnvironmentOutcome::AlreadyBlocked,
                    None,
                ));
            }
            if attempt > 0 && !send_strand {
                let population = self.fetch_upgrade_population().await?;
                let unattributed = UnattributedPopulationSummary::from_population(&population);
                let campaigns = self.fetch_unfinished_campaigns().await?;
                if evaluate_block_environments(
                    &[environment],
                    allow_strand,
                    &current,
                    &population,
                    &unattributed,
                    &campaigns,
                )
                .first()
                .is_some_and(|p| p.requires_strand)
                {
                    if allow_strand {
                        send_strand = true;
                    } else {
                        return Ok((
                            current.generation,
                            prev_state,
                            BlockEnvironmentOutcome::RequiresStrand,
                            None,
                        ));
                    }
                }
            }
            self.verify_cluster_unchanged(cluster, "block; aborting further writes")
                .await?;
            let url = runtime_environments_url(&self.base_url, &format!("/{environment}/state"));
            let req = self.http.put(url).json(
                &serde_json::json!({"state": "blocked", "reason": reason, "strand": send_strand}),
            );
            *put_attempted = true;
            match self
                .send_write(req, Some(current.generation), POLICY_CHECK)
                .await
            {
                Ok(body) => {
                    *put_sent = true;
                    let generation = decode::<SetStateWireResponse>(&body, "set state")?.generation;
                    let outcome = if send_strand {
                        BlockEnvironmentOutcome::BlockedWithStrand
                    } else {
                        BlockEnvironmentOutcome::BlockedCleanly
                    };
                    return Ok((generation, prev_state, outcome, None));
                }
                Err(CliError::Api { status: 412, .. }) if attempt < MAX_STALE_POLICY_RETRIES => {}
                Err(CliError::Api { status: 409, body })
                    if !send_strand && strand_refusal_detail(&body).is_some() =>
                {
                    if allow_strand && attempt < MAX_STALE_POLICY_RETRIES {
                        send_strand = true;
                    } else if !allow_strand {
                        return Ok((
                            current.generation,
                            prev_state,
                            BlockEnvironmentOutcome::RequiresStrand,
                            strand_refusal_detail(&body),
                        ));
                    } else {
                        return Err(CliError::Api { status: 409, body });
                    }
                }
                Err(err) => {
                    if matches!(
                        err,
                        CliError::Transport(_)
                            | CliError::Api {
                                status: 500..=599,
                                ..
                            }
                    ) {
                        *put_sent = true;
                    }
                    return Err(err);
                }
            }
        }
        Err(CliError::Transport(format!(
            "policy generation changed repeatedly while blocking {environment}"
        )))
    }
    #[allow(
        clippy::too_many_arguments,
        reason = "internal convergence-polling helper taking borrowed block-command parameters and policy/warning accumulators"
    )]
    async fn poll_block_convergence(
        &self,
        confirmed_blocked: &[EnvironmentReference],
        unconfirmed_blocked: &[EnvironmentReference],
        expected_generation: u64,
        dry_run_mode: bool,
        single_shot: bool,
        args: &RuntimeUpgradeBlockArgs,
        cluster: &ClusterIdentity,
        warnings: &mut Vec<String>,
    ) -> Result<(BlockNodesSummary, UpgradePolicy, bool, usize, bool), CliError> {
        let deadline = (!single_shot && !args.wait_timeout.is_zero())
            .then(|| tokio::time::Instant::now() + args.wait_timeout);
        let final_budget = args.wait_timeout.min(Duration::from_secs(5));
        let (mut reconcile_nudged, mut polls, mut final_pass) = (false, 0usize, false);
        let mut last: Option<(BlockNodesSummary, UpgradePolicy)> = None;
        loop {
            let scan_deadline = final_pass
                .then(|| tokio::time::Instant::now() + final_budget)
                .or(deadline);
            let Some((effective_policy, node_pages, node_snapshot, response_now, timings_instant)) =
                poll_until_deadline(scan_deadline, async {
                    let live = self.fetch_upgrade_policy().await?;
                    let pages = self.fetch_upgrade_node_pages().await?;
                    let (snap, now, inst) = self.fetch_upgrade_node_timings().await?;
                    let confirm = self.fetch_upgrade_policy().await?;
                    self.verify_cluster_unchanged(cluster, "block verification")
                        .await?;
                    let policy = if confirm.generation != live.generation {
                        confirm
                    } else {
                        live
                    };
                    Ok((policy, pages, snap, now, inst))
                })
                .await?
            else {
                return match last {
                    Some((nodes, lp)) => Ok((nodes, lp, reconcile_nudged, polls, false)),
                    None => Err(CliError::Transport(format!(
                        "block convergence verification timed out after {:?} before initial node scan completed",
                        args.wait_timeout
                    ))),
                };
            };
            polls += 1;
            let eval_now = advance_eval_now(response_now, timings_instant.elapsed());
            let nodes = evaluate_block_nodes(
                confirmed_blocked,
                unconfirmed_blocked,
                expected_generation,
                dry_run_mode,
                &effective_policy,
                &node_pages,
                &node_snapshot,
                eval_now,
            );
            if !nodes.blocked_policy_intact
                || nodes.converged(args.require_legacy_unbound_refused)
                || final_pass
                || deadline.is_none()
            {
                return Ok((nodes, effective_policy, reconcile_nudged, polls, true));
            }
            let verified_block = confirmed_blocked
                .iter()
                .chain(unconfirmed_blocked.iter())
                .any(|e| is_blocked(&effective_policy, *e));
            if !reconcile_nudged
                && !nodes.lagging_nodes.is_empty()
                && nodes.scan_consistent()
                && verified_block
                && let Some(d) = deadline
            {
                let rem = d.saturating_duration_since(tokio::time::Instant::now());
                if !rem.is_zero() {
                    reconcile_nudged = true;
                    let ids: Vec<Uuid> = nodes.lagging_nodes.iter().map(|n| n.node_id).collect();
                    if tokio::time::timeout(
                        rem,
                        self.nudge_runtime_reconcile(cluster, &ids, warnings),
                    )
                    .await
                    .is_err()
                    {
                        warnings
                            .push("nodes:reconcile nudge timed out within --wait-timeout".into());
                    }
                }
            }
            last = Some((nodes, effective_policy));
            final_pass = super::lagging::sleep_until_next_poll(
                deadline.expect("single_shot returned above"),
                args.poll_interval,
            )
            .await;
        }
    }
    async fn nudge_runtime_reconcile(
        &self,
        cluster: &ClusterIdentity,
        node_ids: &[Uuid],
        warnings: &mut Vec<String>,
    ) {
        for (path, body, verify_cluster) in [
            (
                "nodes:reconcile",
                serde_json::json!({"node_ids": node_ids, "facets": ["runtime-provisioning"]}),
                false,
            ),
            (
                "nodes:refresh-status",
                serde_json::json!({ "force": true }),
                true,
            ),
        ] {
            if verify_cluster && let Err(err) = self.verify_cluster_unchanged(cluster, path).await {
                warnings.push(format!("{path} nudge skipped: {err}"));
                continue;
            }
            let req = self
                .http
                .post(format!("{}{ADMIN_API_PREFIX}/{path}", self.base_url))
                .json(&body);
            match self.send(req).await {
                Ok(raw) => {
                    if let Ok(v) = serde_json::from_str::<serde_json::Value>(&raw) {
                        let failed = v
                            .get("nodes_failed")
                            .and_then(serde_json::Value::as_u64)
                            .unwrap_or(0);
                        let queued = v.get("nodes_queued").and_then(serde_json::Value::as_u64);
                        if failed > 0 || queued == Some(0) {
                            warnings.push(format!(
                                "{path} reported failures (failed={failed}, queued={queued:?})"
                            ));
                        }
                    }
                }
                Err(err) => warnings.push(format!("{path} nudge failed: {err}")),
            }
        }
    }
    async fn cordon_lagging_runtime_nodes(&self, lagging: &mut [LaggingRuntimeNode]) {
        let targets: Vec<(usize, Uuid)> = lagging
            .iter()
            .enumerate()
            .filter(|(_, n)| {
                n.cordoned != Some(true)
                    && matches!(
                        n.fence_status,
                        LaggingNodeFenceStatus::UnfencedDrainSupported
                            | LaggingNodeFenceStatus::UnfencedBuilderGap
                            | LaggingNodeFenceStatus::V2DrainPendingSeal
                            | LaggingNodeFenceStatus::V2UndrainCancelling
                    )
            })
            .map(|(idx, n)| (idx, n.node_id))
            .collect();
        let results: Vec<_> = futures_util::stream::iter(targets)
            .map(|(idx, id)| async move {
                (
                    idx,
                    self.send(self.http.post(action_url(
                        &self.base_url,
                        &id.to_string(),
                        "cordon",
                    )))
                    .await,
                )
            })
            .buffer_unordered(CORDON_CONCURRENCY)
            .collect()
            .await;
        for (idx, outcome) in results {
            if let Some(entry) = lagging.get_mut(idx) {
                match outcome {
                    Ok(_) => {
                        entry.cordoned = Some(true);
                        if !matches!(
                            entry.fence_status,
                            LaggingNodeFenceStatus::V2DrainPendingSeal
                                | LaggingNodeFenceStatus::V2UndrainCancelling
                        ) {
                            entry.fence_status = LaggingNodeFenceStatus::CordonedOnly;
                        }
                        entry.fence_gap =
                            entry.fence_status.gap_note(entry.role).map(str::to_string);
                    }
                    Err(err) => entry.cordon_error = Some(err.to_string()),
                }
            }
        }
    }
}
fn is_blocked(policy: &UpgradePolicy, env: EnvironmentReference) -> bool {
    policy
        .entry(env)
        .is_some_and(|e| e.state == PolicyEnvironmentState::Blocked)
}
fn strand_refusal_detail(body: &str) -> Option<String> {
    if let Ok(v) = serde_json::from_str::<serde_json::Value>(body) {
        let is_strand = v.get("at_risk").is_some()
            || v.get("error")
                .and_then(|e| e.as_str())
                .is_some_and(|msg| msg.contains("strand: true"));
        if is_strand {
            let detail = v
                .get("error")
                .and_then(|e| e.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| body.trim());
            return Some(detail.to_string());
        }
        return None;
    }
    body.contains("strand: true")
        .then(|| body.trim().to_string())
}
fn mark_remaining_unattempted<'a>(
    remaining: impl IntoIterator<Item = &'a mut BlockEnvironmentPlan>,
    write_failures: &mut Vec<String>,
    reason: &'static str,
) {
    for rest in remaining {
        if !matches!(
            rest.outcome,
            BlockEnvironmentOutcome::AlreadyBlocked | BlockEnvironmentOutcome::RequiresStrand
        ) {
            rest.outcome = BlockEnvironmentOutcome::Failed;
            rest.error = Some(reason.to_string());
            write_failures.push(format!("did not block {}: {reason}", rest.environment_ref));
        }
    }
}
fn validate_block_default_guard(
    environments: &[EnvironmentReference],
    policy: &UpgradePolicy,
) -> Result<(), CliError> {
    for &env in environments {
        if is_blocked(policy, env) {
            continue;
        }
        let Some(default_ref) = policy.default_environment_ref else {
            return Err(CliError::Argument(format!(
                "cluster has no default environment; set a safe default with `space-admin-cli runtime env default` before blocking {env}"
            )));
        };
        if default_ref == env {
            return Err(CliError::Argument(format!(
                "environment {env} is the current cluster default; move the default to a safe environment with `space-admin-cli runtime env default` before blocking"
            )));
        }
    }
    Ok(())
}
fn collect_block_node_failures(
    environments: &[EnvironmentReference],
    target: Option<EnvironmentReference>,
    expect_blocked_policy: bool,
    nodes: &BlockNodesSummary,
    live_policy: &UpgradePolicy,
    require_legacy_refused: bool,
    gate_failures: &mut Vec<String>,
) {
    if let Some(target_env) = target
        && !is_active_allowed_default(live_policy, target_env)
    {
        gate_failures.push(format!("target environment {target_env} is no longer the active allowed default in live cluster policy (generation {})", live_policy.generation));
    }
    if expect_blocked_policy {
        let lp_gen = live_policy.generation;
        if live_policy.default_environment_ref.is_none() {
            gate_failures.push(format!("cluster default_environment_ref is unset in live policy (generation {lp_gen}) after block"));
        }
        for &env in environments {
            if !is_blocked(live_policy, env) {
                let actual = live_policy.entry(env).map_or("unset", |e| e.state.as_str());
                gate_failures.push(format!("environment {env} is `{actual}` in live cluster policy (generation {lp_gen}), expected `blocked`; another policy write modified it after block"));
            }
        }
    } else if let Some(default_ref) = live_policy.default_environment_ref
        && environments.contains(&default_ref)
    {
        gate_failures.push(format!("environment {default_ref} is now the cluster default in live policy (generation {}); move the default to a safe environment and rerun the preview", live_policy.generation));
    }
    collect_node_scan_consistency_failures(nodes, "runtime upgrade block", gate_failures);
    if !nodes.lagging_nodes.is_empty() {
        let issues: Vec<_> = nodes
            .lagging_nodes
            .iter()
            .map(LaggingRuntimeNode::to_issue)
            .collect();
        gate_failures.push(format_node_issues("policy-lagging runtime node", &issues));
    }
    if require_legacy_refused {
        if live_policy.legacy_unbound_allowed != Some(false) {
            gate_failures.push(format!("cluster policy legacy_unbound_allowed is {} (expected refused; Admin API has no write route for legacy_unbound_allowed)", describe_legacy(live_policy.legacy_unbound_allowed)));
        }
        if !nodes.legacy_unbound_nodes.is_empty() {
            gate_failures.push(format_node_issues(
                "runtime node permitting legacy unbound work",
                &nodes.legacy_unbound_nodes,
            ));
        }
    }
}
