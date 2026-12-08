//! `space-admin-cli runtime upgrade rebuild-templates` orchestration.
use super::build_runner::{PendingBuildJob, parse_duration_arg};
use super::guards::{SavedLatestRelease, SavedWarmPoolPolicy, TemplateReleaseRow, jout};
use super::state::{PolicyEnvironmentState, StateFileLock};
use super::{ClusterIdentity, UpgradeState, UpgradeStateStore, decode, short_ref};
use crate::admin_client::{AdminClient, CliError, WarmPoolConfigResponse};
use clap::{Args, ValueEnum};
use comfy_table::{Table, presets::UTF8_FULL_CONDENSED};
use pplx_space_content_digest::ContentHash;
use pplx_space_execution_spec::EnvironmentReference as Env;
use pplx_space_template_model::{BuildRunId, SystemTemplate, TemplateName};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{collections::*, fmt, path::Path, path::PathBuf, str::FromStr};
use tokio::{sync::watch, time::Duration, time::Instant};
use uuid::Uuid;
mod build;
mod guards;
mod pools;
#[cfg(test)]
mod tests;
use {build::*, guards::*, pools::*};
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
    Duration::from_millis(if cfg!(test) { 2 } else { s * 1000 })
}
pub(super) const BUILD_POLL: Duration = poll_dur(2);
pub(super) const POOL_POLL: Duration = poll_dur(5);
pub(super) const SEED_BARRIER_WAIT: Duration = poll_dur(11);
macro_rules! unsup {
    ($($t:tt)*) => { Err(CliError::Unsupported(format!($($t)*))) };
}
macro_rules! bad_arg {
    ($($t:tt)*) => { Err(CliError::Argument(format!($($t)*))) };
}
macro_rules! chk {
    ($c:expr, $e:expr) => {
        if !$c {
            return $e;
        }
    };
}
pub(super) use {bad_arg, chk, unsup};
pub(super) fn prune_null(mut v: Value) -> Value {
    let m = v.as_object_mut().expect("obj");
    m.retain(|_, x| !x.is_null());
    v
}
#[derive(Args)]
pub(crate) struct RebuildTemplatesArgs {
    #[arg(long)]
    pub(crate) environment: Env,
    #[arg(long, value_enum, default_value_t = RebuildTemplatesModeArg::GuestKernel)]
    pub(crate) mode: RebuildTemplatesModeArg,
    #[arg(long = "extra-rebuilt-spec")]
    pub(crate) extra_rebuilt_specs: Vec<ExtraRebuiltSpec>,
    #[arg(long)]
    pub(crate) custom_manual_disk_io_json: Option<PathBuf>,
    #[arg(long, value_parser = parse_duration_arg, default_value = "2h")]
    pub(crate) build_timeout: Duration,
    #[arg(long, value_parser = parse_duration_arg, default_value = "10m")]
    pub(crate) pool_timeout: Duration,
    #[arg(long)]
    pub(crate) state_file: Option<PathBuf>,
    #[arg(long)]
    pub(crate) dry_run: bool,
    #[arg(long)]
    pub(crate) json: bool,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, ValueEnum, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum RebuildTemplatesModeArg {
    GuestKernel,
    LatestRefresh,
}
impl fmt::Display for RebuildTemplatesModeArg {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.to_possible_value().expect("mode variant").get_name())
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ExtraRebuiltSpec(pub TemplateName, pub ContentHash, pub Option<Uuid>);
impl FromStr for ExtraRebuiltSpec {
    type Err = String;
    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        let t = raw.trim();
        let (spec, id) = t
            .split_once('=')
            .map_or((t, None), |(l, r)| (l, Some(r.trim())));
        let r = id
            .map(Uuid::parse_str)
            .transpose()
            .map_err(|e| e.to_string())?;
        let split = spec.split_once('@').or_else(|| spec.split_once(':'));
        let (n, d) = split.ok_or_else(|| format!("expected <template>@<digest>, got {t:?}"))?;
        let tpl = TemplateName::parse(n.trim()).map_err(|e| e.to_string())?;
        let ch = ContentHash::from_str(d.trim()).map_err(|e| e.to_string())?;
        Ok(Self(tpl, ch, r))
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(in crate::runtime::upgrade) struct PendingLatestRollback {
    pub(super) previous_release_id: Uuid,
    pub(super) promoted_release_id: Uuid,
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RebuildState {
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(super) pending_latest_rollbacks: BTreeMap<String, PendingLatestRollback>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) rebuilt_releases: Vec<RebuiltTemplateRelease>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(super) temp_policy_restores: BTreeMap<String, SavedWarmPoolPolicy>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(super) policy_written_revisions: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub(super) patched_pool_ids: BTreeSet<Uuid>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub(super) pinned_autoscale_manual_pool_ids: BTreeSet<Uuid>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub(super) pinned_autoscale_shapes: BTreeSet<String>,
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
    pub(in crate::runtime::upgrade) fn has_pending_recovery(&self) -> bool {
        !self.pending_latest_rollbacks.is_empty() || !self.temp_policy_restores.is_empty()
    }
}
impl UpgradeState {
    pub(in crate::runtime::upgrade) fn pending_rebuild_hint(&self) -> Option<String> {
        let pj = &self.pending_build_jobs;
        let is_rb = |j: &&PendingBuildJob| {
            j.terminal_state.is_none() && !j.drill && j.publish_tags.is_empty()
        };
        let j = pj.iter().find(is_rb);
        chk!(self.rebuild.has_pending_recovery() || j.is_some(), None);
        let te = self.target_environment;
        let h = te.map_or_else(String::new, |e| format!(" --environment {e}"));
        let jid = j.and_then(|x| x.job_id);
        Some(jid.map_or_else(|| h.clone(), |id| format!("{h} (active job {id})")))
    }
}
pub(super) fn record_rebuilt_release(st: &mut UpgradeState, entry: RebuiltTemplateRelease) {
    let (id, env, ver) = (entry.release_id, entry.environment, entry.verified_env);
    st.rebuild.rebuilt_releases.retain(|r| r.release_id != id);
    st.rebuild.rebuilt_releases.push(entry);
    (!st.rebuilt_release_ids.contains(&id)).then(|| st.rebuilt_release_ids.push(id));
    ver.then(|| st.release_environments.insert(id, env));
}
pub(super) fn env_for(st: &UpgradeState, id: Uuid, ver_only: bool) -> Option<Env> {
    let ok = |r: &&RebuiltTemplateRelease| r.release_id == id && (!ver_only || r.verified_env);
    let rr = &st.rebuild.rebuilt_releases;
    let fb = || rr.iter().rfind(ok).map(|r| r.environment);
    st.release_environments.get(&id).copied().or_else(fb)
}
pub(super) fn prior_latest_for<'a>(s: &'a UpgradeState, t: &str) -> Option<&'a SavedLatestRelease> {
    s.prior_latest_releases
        .as_ref()?
        .get(&TemplateName::parse(t).ok()?)
}
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RebuiltTemplateRelease {
    pub(super) template_name: String,
    pub(super) release_id: Uuid,
    pub(super) content_hash: ContentHash,
    pub(super) environment: Env,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) base_content_hash: Option<ContentHash>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(super) verified_env: bool,
}
type RelSpec = ((Uuid, ContentHash), (Env, Option<ContentHash>), bool);
pub(super) fn mk_rel(n: &str, ((id, ch), (env, base), ver): RelSpec) -> RebuiltTemplateRelease {
    let j = json!({ "template_name": n, "release_id": id, "content_hash": ch, "environment": env, "base_content_hash": base, "verified_env": ver });
    serde_json::from_value(j).expect("rel")
}
pub(super) struct RebuildCtx<'a> {
    client: &'a AdminClient,
    store: &'a UpgradeStateStore,
    lock: Option<&'a StateFileLock>,
    cluster: &'a ClusterIdentity,
    args: &'a RebuildTemplatesArgs,
    default_env: Option<Env>,
    target_templates: &'a BTreeSet<String>,
    shutdown: SigRx,
}
impl RebuildCtx<'_> {
    fn save_state(&self, st: &UpgradeState) -> Res<()> {
        chk!(!self.args.dry_run, Ok(()));
        Ok(self.store.save(st, self.lock)?)
    }
    fn check_interrupted(&self) -> Res<()> {
        let s = *self.shutdown.borrow();
        s.map_or(Ok(()), |s| unsup!("interrupted by {s}"))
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
        tokio::select! { () = tokio::time::sleep(dur) => Ok(()), err = self.wait_interrupted() => Err(err) }
    }
    fn stash_policy(&self, st: &mut UpgradeState, k: String, r: SavedWarmPoolPolicy) -> Res<()> {
        st.rebuild.temp_policy_restores.entry(k).or_insert(r);
        self.save_state(st)
    }
    async fn reconfirm_cluster(&self) -> Res<()> {
        let c: ClusterIdentity = self.admin_get("/cluster").await?;
        let mm = || {
            let prev = Some(self.cluster.name.clone());
            Err(c.mismatch(self.store.path(), self.cluster.id, prev).into())
        };
        chk!(c.id == self.cluster.id, mm());
        Ok(())
    }
    async fn fetch_live(&self) -> Res<LiveQuad> {
        let r = self.admin_get("/template-releases").await?;
        let u = self.client.admin_url("/warm-pools");
        let mut mk = || self.client.http.get(&u);
        let raw = self.retry(false, None, &mut mk).await?;
        let pols = self.admin_get("/warm-pool-policies").await?;
        self.reconfirm_cluster().await?;
        Ok((r, raw.clone(), decode(&raw, "/warm-pools")?, pols))
    }
}
type IoList = Vec<CustomManualDiskIoEntry>;
type SnapData = (BTreeMap<String, Uuid>, LiveQuad, (u64, u64), IoList);

impl AdminClient {
    pub(super) async fn upgrade_rebuild_templates(&self, a: RebuildTemplatesArgs) -> Res<String> {
        let (sig_tx, sig_rx) = watch::channel(None);
        let fut = async move { _ = sig_tx.send(Some(wait_for_shutdown_signal().await)) };
        let sig_task = tokio::spawn(fut);
        let res = self.run_rebuild(a, sig_rx).await;
        sig_task.abort();
        res
    }
    pub(super) async fn run_rebuild(&self, args: RebuildTemplatesArgs, sig: SigRx) -> Res<String> {
        verify_extra_specs(&args.extra_rebuilt_specs)?;
        let io_p = args.custom_manual_disk_io_json.as_deref();
        let custom_io = io_p.map_or_else(|| Ok(Vec::new()), load_custom_disk_io_file)?;
        let io_tmo = custom_io.is_empty() || args.pool_timeout > SEED_BARRIER_WAIT;
        let sw = fmt_dur(SEED_BARRIER_WAIT);
        chk!(io_tmo, bad_arg!("--pool-timeout must exceed {sw}"));
        let cluster = self.fetch_cluster_identity().await?;
        let store =
            UpgradeStateStore::new(args.state_file.as_deref(), cluster.clone(), args.dry_run)?;
        let lock = store.lock_for_capture()?;
        let loaded = store.load_with_lock(lock.as_ref())?;
        let mut state = loaded.unwrap_or_else(|| UpgradeState::new(&cluster));
        state.bind_target(store.path(), store.is_custom_path(), args.environment)?;
        let pj = &state.pending_build_jobs;
        let no_d = state.drill_release_ids.is_empty()
            && !pj.iter().any(|j| j.terminal_state.is_none() && j.drill);
        chk!(no_d, unsup!("unfinished --drill build in state"));
        let policy = self.fetch_upgrade_policy().await?;
        let mut target_templates = BTreeSet::from(["seed".into(), "code-runtime".into()]);
        target_templates.extend(args.extra_rebuilt_specs.iter().map(|s| s.0.to_string()));
        let r0 = &state.rebuild.pending_latest_rollbacks;
        if let Some(k) = r0.keys().find(|k| !target_templates.contains(*k)) {
            return bad_arg!("pending :latest rollback for {k:?}; add --extra-rebuilt-spec");
        }
        let ctx = RebuildCtx {
            client: self,
            store: &store,
            lock: lock.as_ref(),
            cluster: &cluster,
            args: &args,
            default_env: policy.default_environment_ref,
            target_templates: &target_templates,
            shutdown: sig,
        };
        let want = (args.environment, PolicyEnvironmentState::Allowed, false);
        let envs = &policy.environments;
        if !envs
            .iter()
            .any(|e| (e.environment_ref, e.state, e.memory_retired) == want)
        {
            if !args.dry_run && state.rebuild.has_pending_recovery() {
                restore_policies(&ctx, &mut state, false).await?;
            }
            return bad_arg!("env {} does not execute under policy", args.environment);
        }
        let caps = fetch_disk_io_caps(&ctx, custom_io.is_empty()).await?;
        let live = ctx.fetch_live().await?;
        pools::check_no_encryptable_manual(&live.2, &target_templates)?;
        state.capture_baseline_policy(policy.to_saved_snapshot());
        let run_latest = capture_snaps(&mut state, (&live.0, &live.1, &live.3), &target_templates)?;
        let rolls = &state.rebuild.pending_latest_rollbacks;
        let miss = |&n: &&String| !run_latest.contains_key(n) && !rolls.contains_key(n);
        if let Some(n) = target_templates.iter().find(miss) {
            return unsup!("template {n:?} has no existing :latest tag to roll back to");
        }
        if !args.dry_run {
            state.rebuild.completed = false;
            ctx.save_state(&state)?;
        }
        let fmt_out = |(v, txt)| if args.json { jout(v) } else { Ok(txt) };
        let mut snap = (run_latest, live, caps, custom_io);
        let outcome = run_pipeline(&ctx, &mut state, &mut snap).await;
        use super::StateFileError::ClusterMismatch;
        if args.dry_run || matches!(outcome, Err(CliError::StateFile(ClusterMismatch { .. }))) {
            return outcome.and_then(fmt_out);
        }
        let cleanup = restore_policies(&ctx, &mut state, outcome.is_ok()).await;
        match (outcome, cleanup) {
            (Ok(res), Ok(())) => {
                let r_mut = &mut state.rebuild.pending_latest_rollbacks;
                r_mut.retain(|k, _| !target_templates.contains(k));
                let pend = state.rebuild.has_pending_recovery();
                chk!(!pend, unsup!("deferred recovery still pending"));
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
type PipeOut = Res<(Value, String)>;
async fn run_pipeline(ctx: Ctx<'_>, state: &mut UpgradeState, snap: &mut SnapData) -> PipeOut {
    let args = ctx.args;
    let (run_latest, (init_rels, _, init_pools, init_pols), caps, custom_io) = snap;
    let orig_pols = init_pols.clone();
    let rc = (&init_rels[..], &*state);
    let extras = resolve_ext(&args.extra_rebuilt_specs, args.environment, rc)?;
    let kv = |e: &RebuiltTemplateRelease| (e.template_name.clone(), e.content_hash);
    let mut cands: BTreeMap<_, _> = extras.iter().map(kv).collect();
    let (mut floors, init_lp) = (BTreeMap::new(), (&init_rels[..], &mut init_pols[..]));
    let mut policy_guards = apply_guards(ctx, state, (init_lp, (&cands, &mut floors))).await?;
    let (mut rebuilt, mut job_ids) = (BTreeMap::new(), BTreeMap::<String, BuildRunId>::new());
    let zero = ContentHash::from_str(&"00".repeat(32)).expect("valid zero digest");
    let live_ids: BTreeSet<_> = init_rels.iter().map(|l| l.id).collect();
    let mut seed_hash = None;
    for sys in [SystemTemplate::Seed, SystemTemplate::CodeRuntime] {
        ctx.check_interrupted()?;
        let (name, base) = (sys.to_string(), seed_hash);
        let is_act = |j: &PendingBuildJob| j.terminal_state.is_none() && j.template == sys;
        let has_pend = state.pending_build_jobs.iter().any(is_act);
        let ok = |r: &&RebuiltTemplateRelease| {
            let k = (&r.template_name, r.environment, r.base_content_hash);
            !has_pend && live_ids.contains(&r.release_id) && k == (&name, args.environment, base)
        };
        let rel = if let Some(mut r) = extras.iter().find(|e| e.template_name == name).cloned() {
            if !args.dry_run {
                if has_pend {
                    clear_pend(ctx, state, sys).await?;
                }
                r.base_content_hash = base;
                record_rebuilt_release(state, r.clone());
                ctx.save_state(state)?;
            }
            r
        } else if let Some(r) = state.rebuild.rebuilt_releases.iter().rfind(ok).cloned() {
            r
        } else if args.dry_run {
            let sp = ((Uuid::nil(), zero), (args.environment, base), false);
            mk_rel(&name, sp)
        } else {
            let (jid, r) = build_tpl(ctx, state, (sys, base, args.build_timeout)).await?;
            job_ids.insert(r.template_name.clone(), jid);
            r
        };
        (!rel.release_id.is_nil()).then(|| seed_hash.get_or_insert(rel.content_hash));
        rebuilt.insert(rel.template_name.clone(), rel);
    }
    for extra in &extras {
        if !rebuilt.contains_key(extra.template_name.as_str()) {
            (!args.dry_run).then(|| record_rebuilt_release(state, extra.clone()));
            rebuilt.insert(extra.template_name.clone(), extra.clone());
        }
    }
    ctx.save_state(state)?;
    for (k, r) in &rebuilt {
        (!r.release_id.is_nil()).then(|| cands.insert(k.clone(), r.content_hash));
    }
    let (releases_now, pools_pre, pols_pre) = if args.dry_run {
        (init_rels.clone(), init_pools.clone(), init_pols.clone())
    } else {
        ctx.check_interrupted()?;
        let (r, _, wp, mut p) = ctx.fetch_live().await?;
        let more = apply_guards(ctx, state, ((&r, &mut p), (&cands, &mut floors))).await?;
        policy_guards.extend(more);
        (r, wp, p)
    };
    let ex_n = extras.iter().map(|e| e.template_name.as_str());
    let mut ordered_names = vec!["seed", "code-runtime"];
    ordered_names.extend(ex_n.filter(|n| !matches!(*n, "seed" | "code-runtime")));
    let (pool_tmo, dl) = (args.pool_timeout, Instant::now() + args.pool_timeout);
    let pre_rpp = (&releases_now[..], &pools_pre[..], &pols_pre[..]);
    let (io_p, sc) = ((&orig_pols[..], &custom_io[..]), (*caps, &floors, dl));
    let seeds = apply_seeds(ctx, state, (&(pre_rpp, io_p, sc), &rebuilt)).await?;
    let (pools_now, policies_now) = if args.dry_run {
        (pools_pre, pols_pre)
    } else {
        ctx.check_interrupted()?;
        let (_, _, wp, p) = ctx.fetch_live().await?;
        (wp, p)
    };
    let live_rpp = (&releases_now[..], &pools_now[..], &policies_now[..]);
    let (pool_actions, waits) = stage_pools(ctx, state, (live_rpp, &rebuilt)).await?;
    let mut promoted: BTreeMap<String, Uuid> = BTreeMap::new();
    if !args.dry_run {
        wait_pools(ctx, ((&releases_now, &pools_now), &waits, (pool_tmo, dl))).await?;
        ctx.check_interrupted()?;
        ctx.reconfirm_cluster().await?;
        for &name in &ordered_names {
            ctx.check_interrupted()?;
            if let Some(rel) = rebuilt.get(name) {
                let rolls = &state.rebuild.pending_latest_rollbacks;
                let fb = rolls.get(name).map(|e| e.previous_release_id);
                let Some(prev) = run_latest.get(name).copied().or(fb) else {
                    return unsup!("missing :latest for {name}");
                };
                let act = promote_tag(ctx, state, (name, rel, prev)).await?;
                promoted.insert(name.into(), act);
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
        let planned = args.dry_run && rebuilt.get(name).is_some_and(|r| r.release_id.is_nil());
        let rel = (!planned).then(|| rebuilt.get(name)).flatten();
        let (rid, ch) = (rel.map(|r| r.release_id), rel.map(|r| r.content_hash));
        let pri = prior_latest_for(state, name).map(|s| s.release_id);
        let p_tag = args.dry_run && rid.is_some();
        let st = match (planned, p_tag, promoted.get(name)) {
            (true, _, _) => "planned-build".into(),
            (false, true, _) => "planned-tag".into(),
            (false, false, Some(id)) => format!("tagged latest ({id})"),
            (false, false, None) => "staged".into(),
        };
        let dig = ch.map_or_else(|| "-".into(), |h| h.short_string());
        table.add_row([name.into(), uid(rid), dig, uid(pri), st]);
        let item = json!({ "template_name": name, "planned_build": planned, "planned_latest_tag": p_tag.then_some(rid).flatten(), "job_id": job_ids.get(name), "release_id": rid, "content_hash": ch, "prior_latest_release_id": pri });
        templates.push(prune_null(item));
    }
    let sf_str = ctx.store.path().display().to_string();
    let sfx = if args.dry_run { " (dry-run)" } else { "" };
    let env = short_ref(&args.environment.to_string());
    let (cn, cid, md) = (&ctx.cluster.name, ctx.cluster.id, args.mode);
    let (pg, ds, pa) = (policy_guards.len(), seeds.len(), pool_actions.len());
    let h1 = format!("Cluster: {cn} ({cid})\nMode: {md}{sfx}\nTarget Environment: {env}");
    let h2 = format!("Policy Guards: {pg}   Custom Disk I/O Seeds: {ds}   Pool Actions: {pa}");
    let txt = format!("{h1}\nState File: {sf_str}\n{table}\n{h2}");
    let val = json!({ "dry_run": args.dry_run, "mode": md, "cluster_id": cid, "cluster_name": cn, "target_environment": args.environment, "state_file": sf_str, "templates": templates, "policy_guards": policy_guards, "custom_disk_io_seeds": seeds, "pool_actions": pool_actions, "promoted_latest_tags": promoted });
    Ok((val, txt))
}
async fn wait_for_shutdown_signal() -> &'static str {
    #[cfg(unix)]
    if let Ok(mut s) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
        return tokio::select! { _ = tokio::signal::ctrl_c() => "SIGINT", _ = s.recv() => "SIGTERM" };
    }
    let _ = tokio::signal::ctrl_c().await;
    "SIGINT"
}
fn verify_extra_specs(specs: &[ExtraRebuiltSpec]) -> Res<()> {
    let mut seen = BTreeSet::new();
    for ExtraRebuiltSpec(tpl, _, rid) in specs {
        let n = tpl.as_str();
        let ok = !matches!(n, "seed" | "code-runtime") || rid.is_some();
        chk!(ok, bad_arg!("spec {n:?} requires =<release-id>"));
        chk!(seen.insert(n), bad_arg!("duplicate spec {n:?}"));
    }
    Ok(())
}
type SnapIn<'a> = (RelRows<'a>, &'a str, PolRows<'a>);
type LatMap = BTreeMap<String, Uuid>;
fn capture_snaps(st: &mut UpgradeState, s: SnapIn<'_>, tgts: &BTreeSet<String>) -> Res<LatMap> {
    let (rels, raw_wp, pols) = s;
    let sl = |r: &TemplateReleaseRow| -> SavedLatestRelease {
        let j = json!({ "release_id": r.id, "content_hash": r.content_hash });
        serde_json::from_value(j).expect("sl")
    };
    let is_l = |r: &&TemplateReleaseRow| r.is_firecracker() && r.tags.iter().any(|t| t == "latest");
    let mp = |r: &TemplateReleaseRow| (r.template_name.clone(), sl(r));
    let init_p = || rels.iter().filter(is_l).map(mp).collect();
    let prior_map = st.prior_latest_releases.get_or_insert_with(init_p);
    let mut run_latest = BTreeMap::new();
    for r in rels.iter().filter(is_l) {
        if tgts.contains(r.template_name.as_str()) {
            run_latest.insert(r.template_name.to_string(), r.id);
            prior_map.entry(r.template_name.clone()).or_insert(sl(r));
        }
    }
    if st.saved_warm_pool_configs.is_none() {
        st.saved_warm_pool_configs = Some(decode(raw_wp, "/warm-pools")?);
    }
    let fc_sp = |p: &WireWarmPoolPolicy| (p.runtime == "fc").then(|| p.spec.clone());
    let mk_p = || pols.iter().filter_map(fc_sp).collect();
    st.saved_warm_pool_policies.get_or_insert_with(mk_p);
    Ok(run_latest)
}
