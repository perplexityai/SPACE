//! `space-admin-cli runtime upgrade rebuild-templates` orchestration.
use super::{
    ClusterIdentity, UpgradeState, UpgradeStateStore,
    build_runner::parse_duration_arg,
    decode,
    guards::{SavedLatestRelease, SavedWarmPoolPolicy, TemplateReleaseRow, jout},
    short_ref,
    state::StateFileLock,
};
use crate::admin_client::{AdminClient, CliError, WarmPoolConfigResponse};
use clap::{Args, ValueEnum};
use comfy_table::{Table, presets::UTF8_FULL_CONDENSED};
use pplx_space_content_digest::ContentHash;
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_template_model::{BuildRunId, SystemTemplate, TemplateName};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    path::PathBuf,
    str::FromStr,
    time::Duration,
};
use tokio::{sync::watch, time::Instant};
use uuid::Uuid;
mod build;
mod guards;
mod pools;
#[cfg(test)]
mod tests;
use build::{assign_latest_tag, build_tpl, clear_pend, resolve_ext};
use guards::{
    WireWarmPoolPolicy, apply_guards, default_disk_io, fetch_disk_io_caps, restore_policies,
};
use pools::{
    CustomManualDiskIoEntry, SeedBarrier, SeedEnv, SeededDiskIo, apply_seeds,
    load_custom_disk_io_file, stage_pools, wait_pools,
};
type Res<T> = Result<T, CliError>;
type Ctx<'a> = &'a RebuildCtx<'a>;
type RelRows<'a> = &'a [TemplateReleaseRow];
type PoolRows<'a> = &'a [WarmPoolConfigResponse];
type PolRows<'a> = &'a [WireWarmPoolPolicy];
type SigRx = watch::Receiver<Option<&'static str>>;
type PoolVec = Vec<WarmPoolConfigResponse>;
type PolVec = Vec<WireWarmPoolPolicy>;
type LiveQuad = (Vec<TemplateReleaseRow>, String, PoolVec, PolVec);
const fn poll_dur(s: u64) -> Duration {
    if cfg!(test) {
        Duration::from_millis(2)
    } else {
        Duration::from_secs(s)
    }
}
pub(super) const BUILD_POLL: Duration = poll_dur(2);
pub(super) const POOL_POLL: Duration = poll_dur(5);
pub(super) const SEED_BARRIER_WAIT: Duration = poll_dur(11);

#[derive(Args)]
pub(crate) struct RebuildTemplatesArgs {
    #[arg(long, value_name = "ENVIRONMENT")]
    pub(crate) environment: EnvironmentReference,
    #[arg(long, value_enum, default_value_t = RebuildTemplatesModeArg::GuestKernel)]
    pub(crate) mode: RebuildTemplatesModeArg,
    #[arg(long = "extra-rebuilt-spec", value_name = "SPEC")]
    pub(crate) extra_rebuilt_specs: Vec<ExtraRebuiltSpec>,
    #[arg(long, value_name = "FILE")]
    pub(crate) custom_manual_disk_io_json: Option<PathBuf>,
    #[arg(long, value_name = "DURATION", value_parser = parse_duration_arg, default_value = "2h")]
    pub(crate) build_timeout: Duration,
    #[arg(long, value_name = "DURATION", value_parser = parse_duration_arg, default_value = "10m")]
    pub(crate) pool_timeout: Duration,
    #[arg(long, value_name = "FILE")]
    pub(crate) state_file: Option<PathBuf>,
    #[arg(long)]
    pub(crate) dry_run: bool,
    #[arg(long)]
    pub(crate) json: bool,
}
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
        let (spec, r) = match t.split_once('=') {
            Some((l, r)) => (l, Some(r.trim())),
            None => (t, None),
        };
        let r_opt = r.map(Uuid::parse_str).transpose();
        let release_id = r_opt.map_err(|e| e.to_string())?;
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
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RebuildState {
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(super) pending_latest_rollbacks: BTreeMap<String, Uuid>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) rebuilt_releases: Vec<RebuiltTemplateRelease>,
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
}
pub(super) fn record_rebuilt_release(st: &mut UpgradeState, entry: RebuiltTemplateRelease) {
    let (id, env) = (entry.release_id, entry.environment);
    st.rebuild.rebuilt_releases.retain(|r| r.release_id != id);
    st.rebuild.rebuilt_releases.push(entry);
    st.drill_release_ids.retain(|x| *x != id);
    if !st.rebuilt_release_ids.contains(&id) {
        st.rebuilt_release_ids.push(id);
    }
    st.release_environments.insert(id, env);
}
pub(super) fn known_environment_for(st: &UpgradeState, id: Uuid) -> Option<EnvironmentReference> {
    if let Some(&env) = st.release_environments.get(&id) {
        return Some(env);
    }
    let found = st
        .rebuild
        .rebuilt_releases
        .iter()
        .rfind(|r| r.release_id == id);
    found.map(|r| r.environment)
}
pub(super) fn prior_latest_for<'a>(s: &'a UpgradeState, t: &str) -> Option<&'a SavedLatestRelease> {
    let map = s.prior_latest_releases.as_ref()?;
    map.get(&TemplateName::parse(t).ok()?)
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
type IdHash = (Uuid, ContentHash);
type RelSpec = (IdHash, (EnvironmentReference, Option<ContentHash>));
impl RebuiltTemplateRelease {
    pub(super) fn new(name: String, ((id, h), (env, base)): RelSpec) -> Self {
        Self {
            template_name: name,
            release_id: id,
            content_hash: h,
            environment: env,
            base_content_hash: base,
        }
    }
}
pub(super) struct RebuildCtx<'a> {
    client: &'a AdminClient,
    store: &'a UpgradeStateStore,
    lock: Option<&'a StateFileLock>,
    cluster: &'a ClusterIdentity,
    mode: RebuildTemplatesModeArg,
    target_env: EnvironmentReference,
    target_templates: &'a BTreeSet<String>,
    dry_run: bool,
    shutdown: SigRx,
}
impl RebuildCtx<'_> {
    fn save_state(&self, state: &UpgradeState) -> Res<()> {
        if !self.dry_run {
            self.store.save(state, self.lock)?;
        }
        Ok(())
    }
    fn check_interrupted(&self) -> Res<()> {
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
    async fn sleep(&self, dur: Duration) -> Res<()> {
        self.check_interrupted()?;
        tokio::select! {
            () = tokio::time::sleep(dur) => Ok(()),
            err = self.wait_interrupted() => Err(err),
        }
    }
    fn stash_policy(&self, st: &mut UpgradeState, k: String, r: SavedWarmPoolPolicy) -> Res<()> {
        st.rebuild.temp_policy_restores.entry(k).or_insert(r);
        self.save_state(st)
    }
    async fn reconfirm_cluster(&self) -> Res<()> {
        let c: ClusterIdentity = self.admin_get("/cluster").await?;
        if c.id != self.cluster.id {
            let prev = Some(self.cluster.name.clone());
            return Err(c.mismatch(self.store.path(), self.cluster.id, prev).into());
        }
        Ok(())
    }
    async fn fetch_live(&self) -> Res<LiveQuad> {
        let r = self.admin_get("/template-releases").await?;
        let u = self.client.admin_url("/warm-pools");
        let raw_wp = self.send_retry(|| self.client.http.get(&u)).await?;
        let wp = decode(&raw_wp, "/warm-pools")?;
        Ok((r, raw_wp, wp, self.admin_get("/warm-pool-policies").await?))
    }
}
struct InitSnap {
    run_latest: BTreeMap<String, Uuid>,
    releases: Vec<TemplateReleaseRow>,
    pools: Vec<WarmPoolConfigResponse>,
    policies: Vec<WireWarmPoolPolicy>,
    disk_io_caps: (u64, u64),
    custom_io: Vec<CustomManualDiskIoEntry>,
}
impl AdminClient {
    pub(super) async fn upgrade_rebuild_templates(&self, a: RebuildTemplatesArgs) -> Res<String> {
        let (sig_tx, sig_rx) = watch::channel(None);
        let sig_task = tokio::spawn(async move {
            let _ = sig_tx.send(Some(wait_for_shutdown_signal().await));
        });
        let res = self.run_rebuild(a, sig_rx).await;
        sig_task.abort();
        res
    }
    pub(super) async fn run_rebuild(&self, args: RebuildTemplatesArgs, sig: SigRx) -> Res<String> {
        verify_extra_specs(&args.extra_rebuilt_specs)?;
        let custom_io = match args.custom_manual_disk_io_json.as_deref() {
            Some(p) => load_custom_disk_io_file(p)?,
            None => Vec::new(),
        };
        let cluster = self.fetch_cluster_identity().await?;
        let sf = args.state_file.as_deref();
        let store = UpgradeStateStore::new(sf, cluster.clone(), args.dry_run)?;
        let lock = store.lock_for_capture()?;
        let loaded = store.load_with_lock(lock.as_ref())?;
        let mut state = loaded.unwrap_or_else(|| UpgradeState::new(&cluster));
        state.bind_target(store.path(), store.is_custom_path(), args.environment)?;
        let policy = self.fetch_upgrade_policy().await?;
        if !policy.executes(args.environment) {
            let m = format!("env {} does not execute under policy", args.environment);
            return Err(CliError::Argument(m));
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
            shutdown: sig,
        };
        ctx.reconfirm_cluster().await?;
        state.capture_baseline_policy(policy.to_saved_snapshot());
        let caps = match custom_io.is_empty() {
            true => default_disk_io(),
            false => fetch_disk_io_caps(&ctx).await?,
        };
        let (releases, raw_wp, pools, policies) = ctx.fetch_live().await?;
        let mut snap = InitSnap {
            run_latest: BTreeMap::new(),
            releases,
            pools,
            policies,
            disk_io_caps: caps,
            custom_io,
        };
        snap.run_latest = capture_snaps(&mut state, (&snap, &raw_wp), ctx.target_templates)?;
        if !args.dry_run {
            state.rebuild.completed = false;
            ctx.save_state(&state)?;
        }
        let fmt_out = |(v, txt)| if args.json { jout(v) } else { Ok(txt) };
        let outcome = run_pipeline(&ctx, &mut state, (&args, &snap)).await;
        use super::StateFileError::ClusterMismatch;
        if args.dry_run || matches!(outcome, Err(CliError::StateFile(ClusterMismatch { .. }))) {
            return outcome.and_then(fmt_out);
        }
        let cleanup = restore_policies(&ctx, &mut state, outcome.is_ok()).await;
        match (outcome, cleanup) {
            (Ok(res), Ok(())) => {
                state.rebuild.pending_latest_rollbacks.clear();
                state.rebuild.completed = true;
                ctx.save_state(&state)?;
                fmt_out(res)
            }
            (Ok(_), Err(err)) | (Err(err), Ok(())) => Err(err),
            (Err(e1), Err(e2)) => {
                let body = format!("{e1}; policy restoration also failed: {e2}");
                Err(CliError::Api { status: 500, body })
            }
        }
    }
}
type PipeArg<'a> = (&'a RebuildTemplatesArgs, &'a InitSnap);
type PipeRes = Res<(Value, String)>;
async fn run_pipeline(
    ctx: Ctx<'_>,
    state: &mut UpgradeState,
    (args, snap): PipeArg<'_>,
) -> PipeRes {
    let rc = (&snap.releases[..], &*state);
    let extras = resolve_ext(&args.extra_rebuilt_specs, ctx.target_env, rc)?;
    let mut cands = BTreeMap::new();
    for e in &extras {
        cands.insert(e.template_name.clone(), e.content_hash);
    }
    let mut floors = BTreeMap::new();
    let init_live = (&snap.releases[..], &snap.policies[..]);
    let mut policy_guards = apply_guards(ctx, state, init_live, (&cands, &mut floors)).await?;
    let mut rebuilt = BTreeMap::new();
    let mut job_ids: BTreeMap<String, BuildRunId> = BTreeMap::new();
    if ctx.dry_run {
        let zero = ContentHash::from_str(&"00".repeat(32)).expect("valid zero digest");
        for sys in ["seed", "code-runtime"] {
            let sp = ((Uuid::nil(), zero), (ctx.target_env, None));
            let d = RebuiltTemplateRelease::new(sys.into(), sp);
            let found = extras.iter().find(|x| x.template_name == sys).cloned();
            rebuilt.insert(sys.into(), found.unwrap_or(d));
        }
    } else {
        let mut seed_hash = None;
        let live_ids: BTreeSet<_> = snap.releases.iter().map(|l| l.id).collect();
        for sys in [SystemTemplate::Seed, SystemTemplate::CodeRuntime] {
            ctx.check_interrupted()?;
            let (name, base) = (sys.to_string(), seed_hash);
            let pj = &state.pending_build_jobs;
            let has_pend = pj
                .iter()
                .any(|j| j.terminal_state.is_none() && j.template == sys);
            let ok = |r: &&RebuiltTemplateRelease| {
                !has_pend
                    && live_ids.contains(&r.release_id)
                    && (&r.template_name, r.environment, r.base_content_hash)
                        == (&name, ctx.target_env, base)
            };
            let ovr = extras.iter().find(|e| e.template_name == name).cloned();
            let rel = if let Some(mut r) = ovr {
                if has_pend {
                    clear_pend(ctx, state, sys).await?;
                }
                r.base_content_hash = base;
                record_rebuilt_release(state, r.clone());
                ctx.save_state(state)?;
                r
            } else if let Some(r) = state.rebuild.rebuilt_releases.iter().rfind(ok).cloned() {
                r
            } else {
                let (jid, r) = build_tpl(ctx, state, (sys, base, args.build_timeout)).await?;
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
                record_rebuilt_release(state, extra.clone());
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
    let (releases_now, pools_pre, pols_pre) = match ctx.dry_run {
        true => {
            let (r, wp) = (snap.releases.clone(), snap.pools.clone());
            (r, wp, snap.policies.clone())
        }
        false => {
            ctx.check_interrupted()?;
            ctx.reconfirm_cluster().await?;
            let (r, _, wp, p) = ctx.fetch_live().await?;
            let g = apply_guards(ctx, state, (&r, &p), (&cands, &mut floors)).await?;
            policy_guards.extend(g);
            (r, wp, p)
        }
    };
    let mut ordered_names = vec!["seed", "code-runtime"];
    for e in &extras {
        if !ordered_names.contains(&e.template_name.as_str()) {
            ordered_names.push(e.template_name.as_str());
        }
    }
    let pool_tmo = args.pool_timeout;
    let dl = Instant::now() + pool_tmo.max(SEED_BARRIER_WAIT.saturating_mul(2));
    let senv = SeedEnv {
        releases: &releases_now,
        pools: &pools_pre,
        policies: &pols_pre,
        init_policies: &snap.policies,
        custom_io: &snap.custom_io,
        caps: snap.disk_io_caps,
        floors: &floors,
        deadline: dl,
    };
    let seeds = apply_seeds(ctx, state, (&senv, &rebuilt)).await?;
    let (pools_now, policies_now) = match ctx.dry_run {
        true => (pools_pre, pols_pre),
        false => {
            ctx.check_interrupted()?;
            let wp = ctx.admin_get("/warm-pools").await?;
            (wp, ctx.admin_get("/warm-pool-policies").await?)
        }
    };
    let live_pp = (&pools_now[..], &policies_now[..]);
    let (pool_actions, waits) = stage_pools(ctx, state, (live_pp, &rebuilt)).await?;
    let mut promoted = BTreeMap::new();
    if ctx.dry_run {
        for e in &extras {
            promoted.insert(e.template_name.clone(), e.release_id);
        }
    } else {
        wait_pools(ctx, (&releases_now, &pools_now), &waits, (pool_tmo, dl)).await?;
        ctx.check_interrupted()?;
        ctx.reconfirm_cluster().await?;
        for &name in &ordered_names {
            ctx.check_interrupted()?;
            if let Some(rel) = rebuilt.get(name) {
                let roll = &mut state.rebuild.pending_latest_rollbacks;
                let prev = snap.run_latest.get(name).copied();
                if let Some(id) = prev.filter(|&i| i != rel.release_id)
                    && !roll.contains_key(name)
                {
                    roll.insert(name.into(), id);
                    ctx.save_state(state)?;
                }
                let actual = assign_latest_tag(ctx, rel.release_id, None).await?;
                promoted.insert(name.into(), actual);
            }
        }
        ctx.check_interrupted()?;
    }

    let mut table = Table::new();
    let hdr = ["TEMPLATE", "RELEASE", "DIGEST", "PRIOR LATEST", "STATUS"];
    table.load_style(UTF8_FULL_CONDENSED).set_header(hdr);
    let uid = |v: Option<Uuid>| v.map_or_else(|| "-".into(), |i| i.to_string());
    let mut templates = Vec::with_capacity(ordered_names.len());
    for &name in &ordered_names {
        let is_sys = matches!(name, "seed" | "code-runtime");
        let planned = ctx.dry_run && is_sys && !extras.iter().any(|e| e.template_name == name);
        let rel = (!planned).then(|| rebuilt.get(name)).flatten();
        let (rid, ch) = (rel.map(|r| r.release_id), rel.map(|r| r.content_hash));
        let pri = prior_latest_for(state, name).map(|s| s.release_id);
        let st = match (planned, promoted.get(name)) {
            (true, _) => "planned-build".into(),
            (false, Some(id)) => format!("tagged latest ({id})"),
            (false, None) => "staged".into(),
        };
        let dig = ch.map_or_else(|| "-".into(), |h| h.short_string());
        table.add_row([name.into(), uid(rid), dig, uid(pri), st]);
        let mut item = json!({ "template_name": name, "planned_build": planned });
        let m = item.as_object_mut().expect("object");
        for (k, v) in [
            ("job_id", job_ids.get(name).map(|j| json!(j))),
            ("release_id", rid.map(|i| json!(i))),
            ("content_hash", ch.map(|h| json!(h))),
            ("prior_latest_release_id", pri.map(|p| json!(p))),
        ] {
            if let Some(v) = v {
                m.insert(k.into(), v);
            }
        }
        templates.push(item);
    }
    let sf_str = ctx.store.path().display().to_string();
    let sfx = if ctx.dry_run { " (dry-run)" } else { "" };
    let env = short_ref(&ctx.target_env.to_string());
    let (cn, cid, md) = (&ctx.cluster.name, ctx.cluster.id, ctx.mode);
    let (pg, ds, pa) = (policy_guards.len(), seeds.len(), pool_actions.len());
    let h1 = format!(
        "Cluster: {cn} ({cid})\nMode: {md}{sfx}\nTarget Environment: {env}\nState File: {sf_str}"
    );
    let txt = format!(
        "{h1}\n{table}\nPolicy Guards: {pg}   Custom Disk I/O Seeds: {ds}   Pool Actions: {pa}"
    );
    let val = json!({ "dry_run": ctx.dry_run, "mode": md, "cluster_id": cid, "cluster_name": cn, "target_environment": ctx.target_env, "state_file": sf_str, "templates": templates, "policy_guards": policy_guards, "custom_disk_io_seeds": seeds, "pool_actions": pool_actions, "promoted_latest_tags": promoted });
    Ok((val, txt))
}

async fn wait_for_shutdown_signal() -> &'static str {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigterm = signal(SignalKind::terminate()).ok();
        let term = async {
            match sigterm.as_mut() {
                Some(s) => _ = s.recv().await,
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
fn verify_extra_specs(specs: &[ExtraRebuiltSpec]) -> Res<()> {
    let mut seen = BTreeSet::new();
    for s in specs {
        let n = s.template_name.as_str();
        if matches!(n, "seed" | "code-runtime") && s.release_id.is_none() {
            let m = format!("--extra-rebuilt-spec for {n:?} requires =<release-id>");
            return Err(CliError::Argument(m));
        }
        if !seen.insert(n) {
            let m = format!("duplicate --extra-rebuilt-spec {n:?}");
            return Err(CliError::Argument(m));
        }
    }
    Ok(())
}
type SnapRef<'a> = (&'a InitSnap, &'a str);
type LatMap = BTreeMap<String, Uuid>;
type StrSet = BTreeSet<String>;
fn capture_snaps(st: &mut UpgradeState, s: SnapRef<'_>, tgts: &StrSet) -> Res<LatMap> {
    let (snap, raw_wp) = s;
    let sl = |r: &TemplateReleaseRow| SavedLatestRelease {
        release_id: r.id,
        content_hash: r.content_hash,
    };
    let is_lat =
        |r: &&TemplateReleaseRow| r.is_firecracker() && r.tags.iter().any(|t| t == "latest");
    let mut run_latest = BTreeMap::new();
    let prior_map = st.prior_latest_releases.get_or_insert_with(|| {
        let it = snap.releases.iter().filter(is_lat);
        it.map(|r| (r.template_name.clone(), sl(r))).collect()
    });
    for r in snap.releases.iter().filter(is_lat) {
        if tgts.contains(r.template_name.as_str()) {
            run_latest.insert(r.template_name.to_string(), r.id);
            prior_map
                .entry(r.template_name.clone())
                .or_insert_with(|| sl(r));
        }
    }
    if st.saved_warm_pool_configs.is_none() {
        st.saved_warm_pool_configs = Some(decode(raw_wp, "/warm-pools")?);
    }
    if st.saved_warm_pool_policies.is_none() {
        let it = snap.policies.iter().filter(|p| p.runtime == "fc");
        st.saved_warm_pool_policies = Some(it.map(|p| p.spec.clone()).collect());
    }
    Ok(run_latest)
}
