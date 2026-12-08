//! `space-admin-cli runtime upgrade rebuild-templates` orchestration.

use std::{collections::BTreeMap, collections::BTreeSet, fmt, str::FromStr, time::Duration};

use clap::ValueEnum;
use comfy_table::{Table, presets::UTF8_FULL_CONDENSED};
use pplx_space_content_digest::ContentHash;
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_template_model::{BuildRunId, SystemTemplate, TemplateName};
use serde::{Deserialize, Serialize};
use tokio::{sync::watch, time::Instant};
use uuid::Uuid;

use super::{
    ClusterIdentity, UpgradeState, UpgradeStateStore, render_output, short_ref,
    state::StateFileLock,
};
use crate::admin_client::{AdminClient, CliError};
use crate::cli::RebuildTemplatesArgs;

mod build;
mod guards;
mod pools;
#[cfg(test)]
mod tests;

use build::{assign_latest_tag, build_system_template, resolve_extra_specs};
use guards::{
    PolicyDiskIoSource, WireTemplateRelease, WireWarmPoolConfig, WireWarmPoolPolicy,
    apply_policy_retention_guards, default_disk_io, fetch_disk_io_caps, policy_shape_key,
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
        let (spec, r) = t
            .split_once('=')
            .map_or((t, None), |(l, r)| (l, Some(r.trim())));
        let release_id = r
            .map(Uuid::parse_str)
            .transpose()
            .map_err(|e| e.to_string())?;
        let split = spec.split_once('@').or_else(|| spec.split_once(':'));
        let (n, d) = split.ok_or_else(|| format!("expected <template>@<digest>, got {t:?}"))?;
        let template_name = TemplateName::parse(n.trim()).map_err(|e| e.to_string())?;
        let content_hash = ContentHash::from_str(d.trim()).map_err(|e| e.to_string())?;
        Ok(Self {
            template_name,
            content_hash,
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
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(super) pending_latest_rollbacks: BTreeMap<String, Uuid>,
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
        let id = entry.release_id;
        self.rebuilt_releases.retain(|r| r.release_id != id);
        self.rebuilt_releases.push(entry);
    }

    pub(super) fn known_environment_for(&self, id: Uuid) -> Option<EnvironmentReference> {
        let hit = self.rebuilt_releases.iter().rfind(|r| r.release_id == id);
        hit.map(|r| r.environment)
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) base_content_hash: Option<ContentHash>,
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
    mode: RebuildTemplatesModeArg,
    target_env: EnvironmentReference,
    target_templates: &'a BTreeSet<String>,
    dry_run: bool,
    shutdown: watch::Receiver<Option<&'static str>>,
}

impl RebuildCtx<'_> {
    fn save_state(&self, state: &UpgradeState) -> Result<(), CliError> {
        let res = (!self.dry_run).then(|| self.store.save(state, self.lock));
        res.transpose().map(|_| ()).map_err(Into::into)
    }

    fn check_interrupted(&self) -> Result<(), CliError> {
        match *self.shutdown.borrow() {
            Some(s) => Err(CliError::Unsupported(format!("interrupted by {s}"))),
            None => Ok(()),
        }
    }

    async fn wait_interrupted(&self) -> CliError {
        let mut rx = self.shutdown.clone();
        if rx.borrow().is_none() && rx.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
        self.check_interrupted().expect_err("signal set")
    }

    async fn sleep(&self, dur: Duration) -> Result<(), CliError> {
        self.check_interrupted()?;
        tokio::select! {
            () = tokio::time::sleep(dur) => Ok(()),
            err = self.wait_interrupted() => Err(err),
        }
    }

    fn stash_policy(
        &self,
        st: &mut UpgradeState,
        k: String,
        r: SavedWarmPoolPolicy,
    ) -> Result<(), CliError> {
        st.rebuild.temp_policy_restores.entry(k).or_insert(r);
        self.save_state(st)
    }

    async fn reconfirm_cluster(&self) -> Result<(), CliError> {
        let c: ClusterIdentity = self.admin_get("/cluster").await?;
        if c.id != self.cluster.id {
            let prev = Some(self.cluster.name.clone());
            return Err(c.mismatch(self.store.path(), self.cluster.id, prev).into());
        }
        Ok(())
    }
}

struct InitialSnapshot {
    run_latest: BTreeMap<String, Uuid>,
    releases: Vec<WireTemplateRelease>,
    pools: Vec<WireWarmPoolConfig>,
    policies: Vec<WireWarmPoolPolicy>,
    disk_io_caps: (u64, u64),
    custom_io: Vec<CustomManualDiskIoEntry>,
}

impl AdminClient {
    pub(super) async fn upgrade_rebuild_templates(
        &self,
        args: RebuildTemplatesArgs,
    ) -> Result<String, CliError> {
        let (sig_tx, sig_rx) = watch::channel(None);
        let sig_task = tokio::spawn(async move {
            let _ = sig_tx.send(Some(wait_for_shutdown_signal().await));
        });
        let res = self.run_upgrade_rebuild(args, sig_rx).await;
        sig_task.abort();
        res
    }

    pub(super) async fn run_upgrade_rebuild(
        &self,
        args: RebuildTemplatesArgs,
        shutdown: watch::Receiver<Option<&'static str>>,
    ) -> Result<String, CliError> {
        verify_extra_specs(&args.extra_rebuilt_specs)?;
        let io_p = args.custom_manual_disk_io_json.as_deref();
        let custom_io = io_p
            .map(load_custom_disk_io_file)
            .transpose()?
            .unwrap_or_default();
        let cluster = self.fetch_cluster_identity().await?;
        let store =
            UpgradeStateStore::new(args.state_file.as_deref(), cluster.clone(), args.dry_run)?;
        let lock = store.lock_for_capture()?;
        let loaded = store.load_with_lock(lock.as_ref())?;
        let mut state = loaded.unwrap_or_else(|| UpgradeState::new(&cluster));
        state.bind_target(store.path(), store.is_custom_path(), args.environment)?;

        let policy = self.fetch_upgrade_policy().await?;
        if !policy.executes(args.environment) {
            let env = args.environment;
            return Err(CliError::Argument(format!(
                "env {env} does not execute under policy"
            )));
        }
        let mut target_templates = BTreeSet::from(["seed".into(), "code-runtime".into()]);
        for s in &args.extra_rebuilt_specs {
            target_templates.insert(s.template_name.to_string());
        }
        let ctx = RebuildCtx {
            client: self,
            store: &store,
            lock: lock.as_ref(),
            cluster: &cluster,
            mode: args.mode,
            target_env: args.environment,
            target_templates: &target_templates,
            dry_run: args.dry_run,
            shutdown,
        };
        ctx.reconfirm_cluster().await?;
        state.capture_baseline_policy(policy.to_saved_snapshot());

        let disk_io_caps = match custom_io.is_empty() {
            true => default_disk_io(),
            false => fetch_disk_io_caps(&ctx).await?,
        };
        let mut snap = InitialSnapshot {
            run_latest: BTreeMap::new(),
            releases: ctx.admin_get("/template-releases").await?,
            pools: ctx.admin_get("/warm-pools").await?,
            policies: ctx.admin_get("/warm-pool-policies").await?,
            disk_io_caps,
            custom_io,
        };
        snap.run_latest =
            capture_prior_latest_and_policies(&mut state, &snap, ctx.target_templates);
        if !args.dry_run {
            state.rebuild.completed = false;
            ctx.save_state(&state)?;
        }

        let outcome = run_rebuild_pipeline(&ctx, &args, &mut state, &snap).await;
        use super::StateFileError::ClusterMismatch;
        if args.dry_run || matches!(outcome, Err(CliError::StateFile(ClusterMismatch { .. }))) {
            return outcome.and_then(|r| render_output(&r, args.json, render_rebuild_report));
        }
        let cleanup = restore_temporary_policies(&ctx, &mut state, outcome.is_ok()).await;
        match (outcome, cleanup) {
            (Ok(report), Ok(())) => {
                state.rebuild.pending_latest_rollbacks.clear();
                state.rebuild.completed = true;
                ctx.save_state(&state)?;
                render_output(&report, args.json, render_rebuild_report)
            }
            (Ok(_), Err(err)) | (Err(err), Ok(())) => Err(err),
            (Err(e1), Err(e2)) => {
                let body = format!("{e1}; policy restoration also failed: {e2}");
                Err(CliError::Api { status: 500, body })
            }
        }
    }
}

async fn run_rebuild_pipeline(
    ctx: &RebuildCtx<'_>,
    args: &RebuildTemplatesArgs,
    state: &mut UpgradeState,
    snap: &InitialSnapshot,
) -> Result<RebuildTemplatesReport, CliError> {
    let specs = &args.extra_rebuilt_specs;
    let extras = resolve_extra_specs(specs, ctx.target_env, &snap.releases, &state.rebuild)?;
    let mut cands: BTreeMap<_, _> = extras
        .iter()
        .map(|e| (e.template_name.clone(), e.content_hash))
        .collect();
    let mut floors = BTreeMap::new();
    let init_live = (&snap.releases[..], &snap.policies[..]);
    let mut policy_guards =
        apply_policy_retention_guards(ctx, state, init_live, &cands, &mut floors).await?;

    let (mut rebuilt, mut job_ids) = (BTreeMap::new(), BTreeMap::new());
    if ctx.dry_run {
        let zero = ContentHash::from_str(&"00".repeat(32)).expect("valid zero digest");
        for sys in ["seed", "code-runtime"] {
            let dummy = RebuiltTemplateRelease {
                template_name: sys.into(),
                release_id: Uuid::nil(),
                content_hash: zero,
                environment: ctx.target_env,
                base_content_hash: None,
            };
            let e = extras.iter().find(|x| x.template_name == sys).cloned();
            rebuilt.insert(sys.into(), e.unwrap_or(dummy));
        }
    } else {
        let (timeout, mut seed_hash) = (Duration::from(args.build_timeout), None);
        let live_ids: BTreeSet<_> = snap.releases.iter().map(|l| l.id).collect();
        for sys in [SystemTemplate::Seed, SystemTemplate::CodeRuntime] {
            ctx.check_interrupted()?;
            let (name, base_hash) = (sys.to_string(), seed_hash);
            let has_pending = state.rebuild.pending_build_jobs.contains_key(&name);
            let ovr = extras.iter().find(|e| e.template_name == name).cloned();
            if ovr.is_some() && has_pending {
                let msg = format!("pending {name} build must finish before --extra-rebuilt-spec");
                return Err(CliError::Unsupported(msg));
            }
            let ok = |r: &&RebuiltTemplateRelease| {
                !has_pending
                    && live_ids.contains(&r.release_id)
                    && (&r.template_name, r.environment, r.base_content_hash)
                        == (&name, ctx.target_env, base_hash)
            };
            let rel = if let Some(mut r) = ovr {
                r.base_content_hash = base_hash;
                state.rebuild.record_rebuilt_release(r.clone());
                ctx.save_state(state)?;
                r
            } else if let Some(r) = state.rebuild.rebuilt_releases.iter().rfind(ok).cloned() {
                r
            } else {
                let (jid, r) = build_system_template(ctx, state, sys, base_hash, timeout).await?;
                job_ids.insert(r.template_name.clone(), jid);
                r
            };
            seed_hash.get_or_insert(rel.content_hash);
            rebuilt.insert(rel.template_name.clone(), rel);
        }
    }
    for extra in &extras {
        if !rebuilt.contains_key(extra.template_name.as_str()) {
            if !ctx.dry_run {
                state.rebuild.record_rebuilt_release(extra.clone());
            }
            rebuilt.insert(extra.template_name.clone(), extra.clone());
        }
    }
    ctx.save_state(state)?;
    for (k, r) in &rebuilt {
        if !ctx.dry_run || extras.iter().any(|e| &e.template_name == k) {
            cands.insert(k.clone(), r.content_hash);
        }
    }

    let (releases_now, pools_pre_seed, policies_pre_seed) = if ctx.dry_run {
        let (r, wp) = (snap.releases.clone(), snap.pools.clone());
        (r, wp, snap.policies.clone())
    } else {
        ctx.check_interrupted()?;
        ctx.reconfirm_cluster().await?;
        let r: Vec<WireTemplateRelease> = ctx.admin_get("/template-releases").await?;
        let wp: Vec<WireWarmPoolConfig> = ctx.admin_get("/warm-pools").await?;
        let p: Vec<WireWarmPoolPolicy> = ctx.admin_get("/warm-pool-policies").await?;
        let g = apply_policy_retention_guards(ctx, state, (&r, &p), &cands, &mut floors).await?;
        policy_guards.extend(g);
        (r, wp, p)
    };

    let mut ordered_names = vec!["seed", "code-runtime"];
    for e in &extras {
        if !ordered_names.contains(&e.template_name.as_str()) {
            ordered_names.push(e.template_name.as_str());
        }
    }
    let prior_map = &state.rebuild.prior_latest_releases;
    let templates = ordered_names
        .iter()
        .map(|&name| {
            let sys = matches!(name, "seed" | "code-runtime");
            let planned = ctx.dry_run && sys && !extras.iter().any(|e| e.template_name == name);
            let rel = (!planned).then(|| rebuilt.get(name)).flatten();
            RebuiltTemplateSummary {
                template_name: name.into(),
                job_id: job_ids.get(name).copied(),
                release_id: rel.map(|r| r.release_id),
                content_hash: rel.map(|r| r.content_hash),
                prior_latest_release_id: prior_map.get(name).map(|s| s.release_id),
                planned_build: planned,
            }
        })
        .collect();

    let pool_timeout = Duration::from(args.pool_timeout);
    let dl = Instant::now() + pool_timeout.max(SEED_BARRIER_WAIT.saturating_mul(2));
    let pre_live = (&releases_now[..], &pools_pre_seed[..]);
    let seeds =
        apply_custom_disk_io_seeds(ctx, state, snap, pre_live, &floors, dl, &rebuilt).await?;
    let (pools_now, policies_now) = if ctx.dry_run {
        (pools_pre_seed, policies_pre_seed)
    } else {
        ctx.check_interrupted()?;
        let wp = ctx.admin_get("/warm-pools").await?;
        (wp, ctx.admin_get("/warm-pool-policies").await?)
    };
    let (pool_actions, waits) =
        stage_replacement_pools(ctx, state, (&pools_now, &policies_now), &rebuilt).await?;

    let mut promoted_latest_tags = BTreeMap::new();
    if ctx.dry_run {
        for e in &extras {
            promoted_latest_tags.insert(e.template_name.clone(), e.release_id);
        }
    } else {
        let wait_live = (&releases_now[..], &pools_now[..]);
        wait_for_replacement_pools(ctx, wait_live, &waits, pool_timeout, dl).await?;
        ctx.check_interrupted()?;
        ctx.reconfirm_cluster().await?;
        for &name in &ordered_names {
            ctx.check_interrupted()?;
            if let Some(rel) = rebuilt.get(name) {
                let roll = &mut state.rebuild.pending_latest_rollbacks;
                let prev = snap
                    .run_latest
                    .get(name)
                    .copied()
                    .filter(|&id| id != rel.release_id);
                if let Some(id) = prev
                    && !roll.contains_key(name)
                {
                    roll.insert(name.into(), id);
                    ctx.save_state(state)?;
                }
                let tagged = assign_latest_tag(ctx, rel.release_id, None).await?;
                promoted_latest_tags.insert(name.into(), tagged);
            }
        }
        ctx.check_interrupted()?;
    }

    Ok(RebuildTemplatesReport {
        dry_run: ctx.dry_run,
        mode: ctx.mode,
        cluster_id: ctx.cluster.id,
        cluster_name: ctx.cluster.name.clone(),
        target_environment: ctx.target_env,
        state_file: ctx.store.path().display().to_string(),
        templates,
        policy_guards,
        custom_disk_io_seeds: seeds,
        pool_actions,
        promoted_latest_tags,
    })
}

async fn wait_for_shutdown_signal() -> &'static str {
    #[cfg(unix)]
    {
        let mut sigterm =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
        let term = async {
            match sigterm.as_mut() {
                Some(s) => {
                    s.recv().await;
                }
                None => std::future::pending::<()>().await,
            }
        };
        tokio::select! { _ = tokio::signal::ctrl_c() => "SIGINT", _ = term => "SIGTERM" }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
        "SIGINT"
    }
}

fn verify_extra_specs(specs: &[ExtraRebuiltSpec]) -> Result<(), CliError> {
    let mut seen = BTreeSet::new();
    for s in specs {
        let n = s.template_name.as_str();
        if matches!(n, "seed" | "code-runtime") && s.release_id.is_none() {
            return Err(CliError::Argument(format!(
                "--extra-rebuilt-spec for {n:?} requires =<release-id>"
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

fn capture_prior_latest_and_policies(
    state: &mut UpgradeState,
    snap: &InitialSnapshot,
    targets: &BTreeSet<String>,
) -> BTreeMap<String, Uuid> {
    let rb = &mut state.rebuild;
    let mut run_latest = BTreeMap::new();
    for tpl in targets {
        let f = snap.releases.iter().find(|r| {
            r.template_name == *tpl && r.runtime == "fc" && r.tags.iter().any(|t| t == "latest")
        });
        if let Some((id, ch)) = f.and_then(|r| Some((r.id, r.content_hash.parse().ok()?))) {
            run_latest.insert(tpl.clone(), id);
            let sv = SavedTemplateRelease {
                release_id: id,
                content_hash: ch,
            };
            rb.prior_latest_releases.entry(tpl.clone()).or_insert(sv);
        }
    }
    for p in &snap.policies {
        if p.runtime == "fc" && targets.contains(&p.spec.template_name) {
            let k = policy_shape_key(&p.spec.template_name, p.spec.vcpu, p.spec.memory_mib);
            rb.pre_seed_warm_pool_policies
                .entry(k)
                .or_insert_with(|| p.spec.clone());
        }
    }
    run_latest
}

fn render_rebuild_report(r: &RebuildTemplatesReport) -> String {
    let sfx = if r.dry_run { " (dry-run)" } else { "" };
    let mut table = Table::new();
    let hdr = ["TEMPLATE", "RELEASE", "DIGEST", "PRIOR LATEST", "STATUS"];
    table.load_style(UTF8_FULL_CONDENSED).set_header(hdr);
    let uid = |v: Option<Uuid>| v.map_or_else(|| "-".into(), |i| i.to_string());
    for t in &r.templates {
        let prom = r.promoted_latest_tags.get(&t.template_name);
        let st = match (t.planned_build, prom) {
            (true, _) => "planned-build".into(),
            (false, Some(id)) => format!("tagged latest ({id})"),
            (false, None) => "staged".into(),
        };
        let ch = t.content_hash;
        let dig = ch.map_or_else(|| "-".into(), |h| h.short_string());
        let (rel, pri) = (uid(t.release_id), uid(t.prior_latest_release_id));
        table.add_row([t.template_name.clone(), rel, dig, pri, st]);
    }
    let env = short_ref(&r.target_environment.to_string());
    let (pg, ds, pa) = (
        r.policy_guards.len(),
        r.custom_disk_io_seeds.len(),
        r.pool_actions.len(),
    );
    format!(
        "Cluster: {} ({})\nMode: {}{sfx}\nTarget Environment: {env}\nState File: {}\n{table}\nPolicy Guards: {pg}   Custom Disk I/O Seeds: {ds}   Pool Actions: {pa}",
        r.cluster_name, r.cluster_id, r.mode, r.state_file,
    )
}
