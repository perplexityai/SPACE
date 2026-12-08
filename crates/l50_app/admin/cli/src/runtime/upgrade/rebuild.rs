//! `space-admin-cli runtime upgrade rebuild-templates` orchestration.

use std::{collections::BTreeMap, collections::BTreeSet, fmt, str::FromStr, time::Duration};

use clap::ValueEnum;
use comfy_table::{Table, presets::UTF8_FULL_CONDENSED};
use pplx_space_content_digest::ContentHash;
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_template_model::{BuildRunId, SystemTemplate, TemplateName, TemplateReference};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{
    ClusterIdentity, UpgradeState, UpgradeStateStore, render_output, short_ref,
    state::StateFileLock,
};
use crate::{
    admin_client::{AdminClient, CliError},
    cli::RebuildTemplatesArgs,
};

mod build;
mod guards;
mod pools;
#[cfg(test)]
mod tests;

use build::{assign_latest_tag, build_system_template, resolve_extra_specs};
use guards::{
    PolicyDiskIoSource, WireTemplateRelease, WireWarmPoolConfig, WireWarmPoolPolicy,
    apply_policy_retention_guards, fetch_disk_io_caps, policy_shape_key,
    restore_temporary_policies,
};
use pools::{
    CustomManualDiskIoEntry, PoolStageAction, SeedBarrier, SeededDiskIo,
    apply_custom_disk_io_seeds, load_custom_disk_io_file, stage_replacement_pools,
    wait_for_replacement_pools,
};

const fn poll_dur(secs: u64) -> Duration {
    if cfg!(test) {
        Duration::from_millis(2)
    } else {
        Duration::from_secs(secs)
    }
}
pub(super) const BUILD_POLL: Duration = poll_dur(2);
pub(super) const POOL_POLL: Duration = poll_dur(5);
pub(super) const SEED_BARRIER_WAIT: Duration = poll_dur(11);

/// Staging mode for `runtime upgrade rebuild-templates`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, ValueEnum, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum RebuildTemplatesModeArg {
    #[value(name = "guest-kernel")]
    GuestKernel,
    #[value(name = "latest-refresh")]
    LatestRefresh,
}

impl fmt::Display for RebuildTemplatesModeArg {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.to_possible_value().expect("mode variant").get_name())
    }
}

/// Derived rebuilt template release specification (`<template>@<digest>[=<release-id>]`
/// or `<template>:<digest>[=<release-id>]`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ExtraRebuiltSpec {
    pub(super) template_name: TemplateName,
    pub(super) content_hash: ContentHash,
    pub(super) release_id: Option<Uuid>,
}

impl FromStr for ExtraRebuiltSpec {
    type Err = String;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        let t = raw.trim();
        let (spec, release_id) = match t.split_once('=') {
            Some((l, r)) => (
                l,
                Some(Uuid::parse_str(r.trim()).map_err(|e| e.to_string())?),
            ),
            None => (t, None),
        };
        let (n, d) = spec
            .split_once('@')
            .or_else(|| spec.split_once(':'))
            .ok_or_else(|| format!("expected <template>@<digest>, got {t:?}"))?;
        Ok(Self {
            template_name: TemplateName::parse(n.trim()).map_err(|e| e.to_string())?,
            content_hash: ContentHash::from_str(d.trim()).map_err(|e| e.to_string())?,
            release_id,
        })
    }
}

/// Persisted `rebuild-templates` rollback state nested inside [`UpgradeState`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RebuildState {
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(super) pending_build_jobs: BTreeMap<String, PendingBuildJob>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(super) prior_latest_releases: BTreeMap<String, SavedTemplateRelease>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) rebuilt_releases: Vec<RebuiltTemplateRelease>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(super) pre_seed_warm_pool_policies: BTreeMap<String, SavedWarmPoolPolicy>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(super) temp_policy_restores: BTreeMap<String, SavedWarmPoolPolicy>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub(super) patched_pool_ids: BTreeSet<Uuid>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub(super) pinned_autoscale_manual_pool_ids: BTreeSet<Uuid>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub(super) fenced_autoscale_pool_ids: BTreeSet<Uuid>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) seed_barriers: Vec<SeedBarrier>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(super) seeded_disk_io_shapes: BTreeMap<String, SeededDiskIo>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(super) completed: bool,
}

impl RebuildState {
    pub(super) fn is_empty(&self) -> bool {
        *self == Self::default()
    }

    pub(super) fn record_rebuilt_release(&mut self, entry: RebuiltTemplateRelease) {
        self.rebuilt_releases
            .retain(|r| r.release_id != entry.release_id);
        self.rebuilt_releases.push(entry);
    }

    pub(super) fn known_environment_for(&self, id: Uuid) -> Option<EnvironmentReference> {
        self.rebuilt_releases
            .iter()
            .find(|r| r.release_id == id)
            .map(|r| r.environment)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PendingBuildJob {
    pub(super) template_name: SystemTemplate,
    pub(super) environment: EnvironmentReference,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) base: Option<String>,
    pub(super) idempotency_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) job_id: Option<BuildRunId>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) release_ids_before: Vec<Uuid>,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SavedTemplateRelease {
    pub(super) release_id: Uuid,
    pub(super) content_hash: ContentHash,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RebuiltTemplateRelease {
    pub(super) template_name: String,
    pub(super) release_id: Uuid,
    pub(super) content_hash: ContentHash,
    pub(super) environment: EnvironmentReference,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
pub(super) struct SavedWarmPoolPolicy {
    pub(super) template_name: String,
    pub(super) vcpu: u32,
    pub(super) memory_mib: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) disk_mib: Option<u32>,
    pub(super) min_ready_slots: u32,
    pub(super) max_ready_slots: u32,
    pub(super) refill_per_tick: u32,
    pub(super) max_warming_slots: u32,
    pub(super) retain_releases: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) disk_io_max_operations_per_sec: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) disk_io_max_bandwidth_mib_per_sec: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) disk_io_source: Option<PolicyDiskIoSource>,
    pub(super) enabled: bool,
}

#[derive(Clone, Debug, Serialize)]
pub(super) struct RebuildTemplatesReport {
    pub(super) dry_run: bool,
    pub(super) mode: RebuildTemplatesModeArg,
    pub(super) cluster_id: Uuid,
    pub(super) cluster_name: String,
    pub(super) target_environment: EnvironmentReference,
    pub(super) state_file: String,
    pub(super) templates: Vec<RebuiltTemplateSummary>,
    pub(super) policy_guards: Vec<PolicyGuardSummary>,
    pub(super) custom_disk_io_seeds: Vec<String>,
    pub(super) pool_actions: Vec<PoolActionSummary>,
    pub(super) promoted_latest_tags: BTreeMap<String, Uuid>,
}

#[derive(Clone, Debug, Serialize)]
pub(super) struct RebuiltTemplateSummary {
    pub(super) template_name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) job_id: Option<BuildRunId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) release_id: Option<Uuid>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) content_hash: Option<ContentHash>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) prior_latest_release_id: Option<Uuid>,
    pub(super) planned_build: bool,
}

#[derive(Clone, Debug, Serialize)]
pub(super) struct PolicyGuardSummary {
    pub(super) template_name: String,
    pub(super) vcpu: u32,
    pub(super) memory_mib: u32,
    pub(super) previous_retain_releases: u32,
    pub(super) guarded_retain_releases: u32,
}

#[derive(Clone, Debug, Serialize)]
pub(super) struct PoolActionSummary {
    pub(super) action: PoolStageAction,
    pub(super) template_name: String,
    pub(super) vcpu: u32,
    pub(super) memory_mib: u32,
    pub(super) target_ready_slots: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) pool_id: Option<Uuid>,
}

struct RebuildCtx<'a> {
    client: &'a AdminClient,
    store: &'a UpgradeStateStore,
    lock: Option<&'a StateFileLock>,
    cluster: &'a ClusterIdentity,
    dry_run: bool,
}

impl RebuildCtx<'_> {
    fn save_state(&self, state: &UpgradeState) -> Result<(), CliError> {
        if !self.dry_run {
            self.store.save(state, self.lock)?;
        }
        Ok(())
    }

    pub(super) fn stash_policy_restore(
        &self,
        state: &mut UpgradeState,
        key: String,
        restore: SavedWarmPoolPolicy,
    ) -> Result<(), CliError> {
        state
            .rebuild
            .temp_policy_restores
            .entry(key)
            .or_insert(restore);
        self.save_state(state)
    }

    pub(super) async fn reconfirm_cluster(&self) -> Result<(), CliError> {
        let c = self.client.fetch_cluster_identity().await?;
        if c.id != self.cluster.id {
            let prev = Some(self.cluster.name.clone());
            return Err(c.mismatch(self.store.path(), self.cluster.id, prev).into());
        }
        Ok(())
    }
}

struct InitialSnapshot {
    releases: Vec<WireTemplateRelease>,
    pools: Vec<WireWarmPoolConfig>,
    policies: Vec<WireWarmPoolPolicy>,
    disk_io_caps: (u64, u64),
    custom_io: Vec<CustomManualDiskIoEntry>,
    target_templates: BTreeSet<String>,
}

impl AdminClient {
    pub(super) async fn upgrade_rebuild_templates(
        &self,
        args: RebuildTemplatesArgs,
    ) -> Result<String, CliError> {
        verify_extra_specs_disjoint(&args.extra_rebuilt_specs)?;
        let custom_io = args
            .custom_manual_disk_io_json
            .as_deref()
            .map(load_custom_disk_io_file)
            .transpose()?
            .unwrap_or_default();

        let cluster = self.fetch_cluster_identity().await?;
        let store =
            UpgradeStateStore::new(args.state_file.as_deref(), cluster.clone(), args.dry_run)?;
        let lock = store.lock_for_capture()?;
        let mut state = store
            .load_with_lock(lock.as_ref())?
            .unwrap_or_else(|| UpgradeState::new(&cluster));
        state.bind_target(store.path(), store.is_custom_path(), args.environment)?;

        let (dry_run, env) = (args.dry_run, args.environment);
        let ctx = RebuildCtx {
            client: self,
            store: &store,
            lock: lock.as_ref(),
            cluster: &cluster,
            dry_run,
        };
        let policy = self.fetch_upgrade_policy().await?;
        if !policy.executes(env) {
            return Err(CliError::Argument(format!(
                "target environment {env} does not execute under current cluster policy"
            )));
        }
        ctx.reconfirm_cluster().await?;
        state.capture_baseline_policy(policy.to_saved_snapshot());

        let disk_io_caps = if custom_io.is_empty() {
            (10_000, 100)
        } else {
            fetch_disk_io_caps(self).await?
        };
        let target_templates = ["seed", "code-runtime"]
            .into_iter()
            .chain(
                args.extra_rebuilt_specs
                    .iter()
                    .map(|s| s.template_name.as_str()),
            )
            .map(String::from)
            .collect();
        let snap = InitialSnapshot {
            releases: self.admin_get("/template-releases").await?,
            pools: self.admin_get("/warm-pools").await?,
            policies: self.admin_get("/warm-pool-policies").await?,
            disk_io_caps,
            custom_io,
            target_templates,
        };
        capture_prior_latest_and_policies(&mut state, &snap);
        if !args.dry_run {
            state.rebuild.completed = false;
            ctx.save_state(&state)?;
        }

        let outcome = run_rebuild_pipeline(&ctx, &args, &mut state, &snap).await;
        let is_mismatch = matches!(
            outcome,
            Err(CliError::StateFile(
                super::StateFileError::ClusterMismatch { .. }
            ))
        );
        if args.dry_run || is_mismatch {
            return outcome.and_then(|r| render_output(&r, args.json, render_rebuild_report));
        }
        let cleanup =
            restore_temporary_policies(&ctx, &mut state, outcome.is_ok(), &snap.target_templates)
                .await;
        match (outcome, cleanup) {
            (Ok(report), Ok(())) => {
                state.rebuild.completed = true;
                ctx.save_state(&state)?;
                render_output(&report, args.json, render_rebuild_report)
            }
            (Ok(_), Err(err)) | (Err(err), Ok(())) => Err(err),
            (Err(run_err), Err(clean_err)) => Err(CliError::Api {
                status: 500,
                body: format!("{run_err}; policy restoration also failed: {clean_err}"),
            }),
        }
    }
}

async fn run_rebuild_pipeline(
    ctx: &RebuildCtx<'_>,
    args: &RebuildTemplatesArgs,
    state: &mut UpgradeState,
    snap: &InitialSnapshot,
) -> Result<RebuildTemplatesReport, CliError> {
    let extras = resolve_extra_specs(
        &args.extra_rebuilt_specs,
        args.environment,
        &snap.releases,
        &state.rebuild,
    )?;
    let policy_guards = apply_policy_retention_guards(ctx, state, snap).await?;

    let (mut rebuilt, mut job_ids) = (BTreeMap::new(), BTreeMap::new());
    if ctx.dry_run {
        let zero = ContentHash::from_str(&"00".repeat(32)).expect("valid zero digest");
        for sys in ["seed", "code-runtime"] {
            rebuilt.insert(
                sys.into(),
                RebuiltTemplateRelease {
                    template_name: sys.into(),
                    release_id: Uuid::nil(),
                    content_hash: zero,
                    environment: args.environment,
                },
            );
        }
    } else {
        let (timeout, mut seed_hash) = (Duration::from(args.build_timeout), None);
        for sys in [SystemTemplate::Seed, SystemTemplate::CodeRuntime] {
            let name = sys.to_string();
            let prev = (!state.rebuild.pending_build_jobs.contains_key(&name))
                .then(|| {
                    state.rebuild.rebuilt_releases.iter().find(|r| {
                        r.template_name == name
                            && r.environment == args.environment
                            && snap.releases.iter().any(|l| l.id == r.release_id)
                    })
                })
                .flatten()
                .cloned();
            let rel = match prev {
                Some(r) => r,
                None => {
                    let base = seed_hash
                        .map(|h| TemplateReference::from_str(&format!("seed@{h}")))
                        .transpose()
                        .map_err(|e| CliError::Decode(e.to_string()))?;
                    let (jid, r) =
                        build_system_template(ctx, state, sys, args.environment, base, timeout)
                            .await?;
                    job_ids.insert(r.template_name.clone(), jid);
                    r
                }
            };
            seed_hash.get_or_insert(rel.content_hash);
            rebuilt.insert(rel.template_name.clone(), rel);
        }
    }
    for extra in &extras {
        if !ctx.dry_run {
            state.rebuild.record_rebuilt_release(extra.clone());
        }
        rebuilt.insert(extra.template_name.clone(), extra.clone());
    }
    ctx.save_state(state)?;

    let templates = ["seed", "code-runtime"]
        .into_iter()
        .chain(extras.iter().map(|e| e.template_name.as_str()))
        .map(|name| {
            let planned = ctx.dry_run && matches!(name, "seed" | "code-runtime");
            let rel = (!planned).then(|| rebuilt.get(name)).flatten();
            let prior = state
                .rebuild
                .prior_latest_releases
                .get(name)
                .map(|s| s.release_id);
            RebuiltTemplateSummary {
                template_name: name.into(),
                job_id: job_ids.get(name).copied(),
                release_id: rel.map(|r| r.release_id),
                content_hash: rel.map(|r| r.content_hash),
                prior_latest_release_id: prior,
                planned_build: planned,
            }
        })
        .collect();

    let pool_timeout = Duration::from(args.pool_timeout);
    let custom_disk_io_seeds =
        apply_custom_disk_io_seeds(ctx, state, snap, args.mode, pool_timeout, &rebuilt).await?;
    let (pools_now, policies_now) = if ctx.dry_run {
        (snap.pools.clone(), snap.policies.clone())
    } else {
        (
            ctx.client.admin_get("/warm-pools").await?,
            ctx.client.admin_get("/warm-pool-policies").await?,
        )
    };
    let (pool_actions, wait_targets) =
        stage_replacement_pools(ctx, state, args.mode, &pools_now, &policies_now, &rebuilt).await?;

    let mut promoted_latest_tags = BTreeMap::new();
    if ctx.dry_run {
        promoted_latest_tags.extend(
            extras
                .iter()
                .map(|e| (e.template_name.clone(), e.release_id)),
        );
    } else {
        wait_for_replacement_pools(ctx, args.mode, &wait_targets, pool_timeout).await?;
        ctx.reconfirm_cluster().await?;
        for (name, rel) in &rebuilt {
            let id = assign_latest_tag(ctx.client, rel.release_id).await?;
            promoted_latest_tags.insert(name.clone(), id);
        }
    }

    Ok(RebuildTemplatesReport {
        dry_run: ctx.dry_run,
        mode: args.mode,
        cluster_id: ctx.cluster.id,
        cluster_name: ctx.cluster.name.clone(),
        target_environment: args.environment,
        state_file: ctx.store.path().display().to_string(),
        templates,
        policy_guards,
        custom_disk_io_seeds,
        pool_actions,
        promoted_latest_tags,
    })
}

fn verify_extra_specs_disjoint(specs: &[ExtraRebuiltSpec]) -> Result<(), CliError> {
    let mut seen = BTreeSet::new();
    for n in specs.iter().map(|s| s.template_name.as_str()) {
        if matches!(n, "seed" | "code-runtime") {
            return Err(CliError::Argument(format!(
                "--extra-rebuilt-spec cannot name {n:?}"
            )));
        }
        if !seen.insert(n) {
            return Err(CliError::Argument(format!(
                "duplicate --extra-rebuilt-spec {n:?}"
            )));
        }
    }
    Ok(())
}

fn capture_prior_latest_and_policies(state: &mut UpgradeState, snap: &InitialSnapshot) {
    let rb = &mut state.rebuild;
    for tpl in &snap.target_templates {
        if let Some((id, content_hash)) = snap
            .releases
            .iter()
            .find(|r| r.template_name == *tpl && r.tags.iter().any(|t| t == "latest"))
            .and_then(|r| Some((r.id, ContentHash::from_str(&r.content_hash).ok()?)))
        {
            rb.prior_latest_releases
                .entry(tpl.clone())
                .or_insert(SavedTemplateRelease {
                    release_id: id,
                    content_hash,
                });
        }
    }
    for pol in snap
        .policies
        .iter()
        .filter(|p| p.runtime == "fc" && snap.target_templates.contains(&p.spec.template_name))
    {
        let key = policy_shape_key(&pol.spec.template_name, pol.spec.vcpu, pol.spec.memory_mib);
        rb.pre_seed_warm_pool_policies
            .entry(key)
            .or_insert_with(|| pol.spec.clone());
    }
}

fn render_rebuild_report(r: &RebuildTemplatesReport) -> String {
    let sfx = if r.dry_run { " (dry-run)" } else { "" };
    let mut table = Table::new();
    table.load_style(UTF8_FULL_CONDENSED).set_header([
        "TEMPLATE",
        "RELEASE",
        "DIGEST",
        "PRIOR LATEST",
        "STATUS",
    ]);
    let uid = |v: Option<Uuid>| v.map_or_else(|| "-".into(), |i| i.to_string());
    for t in &r.templates {
        let st = match (
            t.planned_build,
            r.promoted_latest_tags.get(&t.template_name),
        ) {
            (true, _) => "planned-build".into(),
            (false, Some(id)) => format!("tagged latest ({id})"),
            (false, None) => "staged".into(),
        };
        let dig = t
            .content_hash
            .map_or_else(|| "-".into(), |h| h.short_string());
        table.add_row([
            t.template_name.clone(),
            uid(t.release_id),
            dig,
            uid(t.prior_latest_release_id),
            st,
        ]);
    }
    let env = short_ref(&r.target_environment.to_string());
    format!(
        "Cluster: {} ({})\nMode: {}{sfx}\nTarget Environment: {env}\nState File: {}\n{table}\nPolicy Guards: {}   Custom Disk I/O Seeds: {}   Pool Actions: {}",
        r.cluster_name,
        r.cluster_id,
        r.mode,
        r.state_file,
        r.policy_guards.len(),
        r.custom_disk_io_seeds.len(),
        r.pool_actions.len(),
    )
}
