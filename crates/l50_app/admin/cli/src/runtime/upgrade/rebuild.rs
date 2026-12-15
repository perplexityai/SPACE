//! `space-admin-cli runtime upgrade rebuild-templates` orchestration.
use super::guards::{TemplateReleaseRow as RelRow, api_error as api_err};
use super::records::{FencedPoolShape, PendingBuildJob as PJob, SavedTemplateTag};
use super::records::{SavedWarmPoolConfig, SavedWarmPoolPolicy, parse_duration_arg};
use super::{ClusterIdentity, UpgradePolicyEnvironment as PolEnv, state::*};
use super::{UpgradeState, UpgradeStateStore, decode, short_ref};
use crate::admin_client::{AdminClient, CliError, WarmPoolConfigResponse as PoolCfg};
use {clap::Args, clap::ValueEnum, comfy_table::Table, comfy_table::presets::UTF8_FULL_CONDENSED};
use {
    pplx_space_content_digest::ContentHash, pplx_space_execution_spec::EnvironmentReference as Env,
};
use {pplx_space_template_model::*, serde::*, serde_json::Value, serde_json::json};
use {std::collections::*, std::fmt, std::path::*, std::str::FromStr, tokio::sync::watch};
use {tokio::time::*, uuid::Uuid};
mod build;
mod guards;
mod pools;
#[cfg(test)]
mod tests;
use {build::*, guards::*, pools::*};
type Res<T> = Result<T, CliError>;
type Ctx<'a> = &'a RebuildCtx<'a>;
type RelRows<'a> = &'a [RelRow];
type PoolRows<'a> = &'a [PoolCfg];
type PolRows<'a> = &'a [WireWarmPoolPolicy];
type SigRx = watch::Receiver<Option<&'static str>>;
type LiveTriple = (Vec<RelRow>, Vec<PoolCfg>, Vec<WireWarmPoolPolicy>);
type LatSet = BTreeSet<String>;
type SnapData = (LiveTriple, (u64, u64), Vec<CustomManualDiskIoEntry>);
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SavedLatestRelease {
    pub(super) release_id: Uuid,
    pub(super) content_hash: ContentHash,
}
const fn poll_dur(s: u64) -> Duration {
    Duration::from_millis(if cfg!(test) { 2 } else { s * 1000 })
}
pub(super) const BUILD_POLL: Duration = poll_dur(2);
pub(super) const POOL_POLL: Duration = poll_dur(5);
pub(super) const SEED_BARRIER_WAIT: Duration = poll_dur(11);
macro_rules! unsup { ($($t:tt)*) => { Err(CliError::Unsupported(format!($($t)*))) }; }
macro_rules! bad_arg { ($($t:tt)*) => { Err(CliError::Argument(format!($($t)*))) }; }
macro_rules! chk {
    ($c:expr, $e:expr) => {
        if !$c {
            return $e;
        }
    };
}
pub(super) use {bad_arg, chk, unsup};
pub(super) fn prune_null(mut v: Value) -> Value {
    v.as_object_mut().expect("obj").retain(|_, x| !x.is_null());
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
    pub(crate) reconcile_policy_revisions: bool,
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
        let sp = t.split_once('=');
        let (spec, id_s) = sp.map_or((t, None), |(l, x)| (l, Some(x.trim())));
        let id_r = id_s.map(Uuid::parse_str).transpose();
        let r = id_r.map_err(|e| e.to_string())?;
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
#[serde(default, deny_unknown_fields)]
pub(super) struct RebuildState {
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub(super) pending_latest_rollbacks: BTreeMap<String, PendingLatestRollback>,
    pub(super) run_incumbents: BTreeMap<String, SavedLatestRelease>,
    pub(super) rebuilt_releases: Vec<RebuiltTemplateRelease>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub(super) temp_policy_restores: BTreeMap<String, SavedWarmPoolPolicy>,
    pub(super) pending_policy_specs: BTreeMap<String, SavedWarmPoolPolicy>,
    pub(super) policy_written_revisions: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub(super) pending_pool_upserts: BTreeMap<String, Value>,
    pub(super) pending_job_keys: BTreeSet<Uuid>,
    pub(super) patched_pool_ids: BTreeSet<Uuid>,
    pub(super) pinned_autoscale_manual_pool_ids: BTreeSet<Uuid>,
    pub(super) pinned_autoscale_shapes: BTreeSet<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(super) seed_barriers: Vec<SeedBarrier>,
    pub(super) seeded_disk_io_shapes: BTreeMap<String, SeededDiskIo>,
    pub(super) completed: bool,
}
impl RebuildState {
    pub(super) fn is_empty(&self) -> bool {
        *self == Self::default()
    }
    pub(in crate::runtime::upgrade) fn has_pending_recovery(&self) -> bool {
        let pol = !self.temp_policy_restores.is_empty() || !self.pending_pool_upserts.is_empty();
        !self.pending_latest_rollbacks.is_empty() || pol
    }
}
impl UpgradeState {
    pub(in crate::runtime::upgrade) fn pending_rebuild_hint(&self) -> Option<String> {
        let ks = &self.rebuild.pending_job_keys;
        let f = |j: &&PJob| j.terminal_state.is_none() && ks.contains(&j.idempotency_key);
        let j = self.pending_builds.iter().find(f);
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
    s.rebuild.run_incumbents.get(t)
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
type LockRef<'a> = Option<&'a StateFileLock>;
type StIo<'a> = (&'a UpgradeStateStore, LockRef<'a>, &'a ClusterIdentity);
pub(super) struct RebuildCtx<'a> {
    client: &'a AdminClient,
    io: StIo<'a>,
    args: &'a RebuildTemplatesArgs,
    scope: (Option<Env>, &'a LatSet),
    shutdown: SigRx,
}
impl RebuildCtx<'_> {
    fn save_state(&self, st: &UpgradeState) -> Res<()> {
        chk!(!self.args.dry_run, Ok(()));
        Ok(self.io.0.save(st, self.io.1)?)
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
    async fn reconfirm_dl(&self, dl: OptDl<'_>) -> Res<()> {
        let (c, (s, _, cl)): (ClusterIdentity, _) = (self.get_opt("/cluster", dl).await?, self.io);
        let err = || c.mismatch(s.path(), cl.id, Some(cl.name.clone())).into();
        (c.id == cl.id).then_some(()).ok_or_else(err)
    }
    async fn fetch_live(&self, dl: OptDl<'_>) -> Res<LiveTriple> {
        let r = self.get_opt("/template-releases", dl).await?;
        let wp = self.get_opt("/warm-pools", dl).await?;
        let pols = self.get_opt("/warm-pool-policies", dl).await?;
        self.reconfirm_dl(dl).await?;
        Ok((r, wp, pols))
    }
}
impl AdminClient {
    pub(super) async fn upgrade_rebuild_templates(&self, a: RebuildTemplatesArgs) -> Res<String> {
        let (tx, rx) = watch::channel(None);
        let t = tokio::spawn(async move { _ = tx.send(Some(wait_for_shutdown_signal().await)) });
        (self.run_rebuild(a, rx).await, t.abort()).0
    }
    pub(super) async fn run_rebuild(&self, args: RebuildTemplatesArgs, sig: SigRx) -> Res<String> {
        if args.dry_run && args.reconcile_policy_revisions {
            return bad_arg!("--reconcile-policy-revisions conflicts with --dry-run");
        }
        let mut seen = BTreeSet::new();
        for ExtraRebuiltSpec(tpl, _, rid) in &args.extra_rebuilt_specs {
            let n = tpl.as_str();
            let ok = !matches!(n, "seed" | "code-runtime") || rid.is_some();
            chk!(ok, bad_arg!("spec {n:?} requires =<release-id>"));
            chk!(seen.insert(n), bad_arg!("duplicate spec {n:?}"));
        }
        let io_p = args.custom_manual_disk_io_json.as_deref();
        let custom_io = io_p.map_or_else(|| Ok(Vec::new()), load_custom_disk_io_file)?;
        if !custom_io.is_empty() && args.pool_timeout <= SEED_BARRIER_WAIT {
            return bad_arg!("--pool-timeout must exceed {}", fmt_dur(SEED_BARRIER_WAIT));
        }
        let cluster = self.fetch_cluster_identity().await?;
        let sf = args.state_file.as_deref();
        let mut store = UpgradeStateStore::new(sf, cluster.clone(), args.dry_run)?;
        store.hold_lock_no_drill()?;
        let lock = store.lock_for_capture()?;
        let loaded = store.load_with_lock(lock.as_ref())?;
        let mut state = loaded.unwrap_or_else(|| UpgradeState::new(&cluster));
        state.bind_target(store.path(), store.is_custom_path(), args.environment)?;
        let pj = &state.pending_builds;
        let ok_d = state.drill_release_ids.is_empty()
            && !pj.iter().any(|j| j.terminal_state.is_none() && j.drill);
        chk! { ok_d, unsup!("unfinished --drill build in state") }
        let policy = self.fetch_upgrade_policy().await?;
        let mut target_templates = BTreeSet::from(["seed".into(), "code-runtime".into()]);
        target_templates.extend(args.extra_rebuilt_specs.iter().map(|s| s.0.to_string()));
        let (miss_t, rb0) = (|s: &str| !target_templates.contains(s), &state.rebuild);
        if let Some(k) = rb0.pending_latest_rollbacks.keys().find(|k| miss_t(k)) {
            return bad_arg!("pending :latest rollback for {k:?}");
        }
        for v in rb0.pending_pool_upserts.values() {
            let k = pend_req(v).0["template_name"].as_str().unwrap_or("");
            chk!(!miss_t(k), bad_arg!("pending pool upsert for {k:?}"));
        }
        let ctx = RebuildCtx {
            client: self,
            io: (&store, lock.as_ref(), &cluster),
            args: &args,
            scope: (policy.default_environment_ref, &target_templates),
            shutdown: sig,
        };
        use super::StateFileError::ClusterMismatch;
        let abort_rec = async |st: &mut UpgradeState| -> Res<()> {
            chk!(!args.dry_run && st.pending_rebuild_hint().is_some(), Ok(()));
            for sys in [SystemTemplate::Seed, SystemTemplate::CodeRuntime] {
                let r = clear_pend(&ctx, st, sys, true).await;
                let cm = matches!(r, Err(CliError::StateFile(ClusterMismatch { .. })));
                chk!(!cm, r);
            }
            let pu = settle_pending_upserts(&ctx, st).await;
            let cm = matches!(pu, Err(CliError::StateFile(ClusterMismatch { .. })));
            chk!(!cm, pu);
            match (pu, restore_policies(&ctx, st, false).await) {
                (Ok(()), r) | (r, Ok(())) => r,
                (Err(e1), Err(e2)) => Err(api_err(500, format!("{e1}; restore failed: {e2}"))),
            }
        };
        let want = (args.environment, PolicyEnvironmentState::Allowed, false);
        let f_e = |e: &PolEnv| (e.environment_ref, e.state, e.memory_retired) == want;
        if !policy.environments.iter().any(f_e) {
            abort_rec(&mut state).await?;
            return bad_arg!("env {} does not execute under policy", args.environment);
        }
        let caps = fetch_disk_io_caps(&ctx, custom_io.is_empty()).await?;
        let live = ctx.fetch_live(None).await?;
        if let Err(e) = pools::check_no_encryptable_manual(&live.1, &target_templates) {
            abort_rec(&mut state).await?;
            return Err(e);
        }
        state.capture_baseline_policy(policy.to_saved_snapshot());
        let live_lat = capture_snaps(&mut state, (&live.0, &live.1, &live.2), &target_templates)?;
        let rolls = &state.rebuild.pending_latest_rollbacks;
        let miss = |&n: &&String| !live_lat.contains(n) && !rolls.contains_key(n);
        let m_t = target_templates.iter().find(miss);
        m_t.map_or(Ok(()), |n| unsup!("template {n:?} has no existing :latest"))?;
        (!args.dry_run).then(|| state.rebuild.completed = false);
        ctx.save_state(&state)?;
        let jout = |v: Value| {
            serde_json::to_string_pretty(&v).map_err(|e| CliError::Decode(e.to_string()))
        };
        let fmt_out = |(v, txt)| if args.json { jout(v) } else { Ok(txt) };
        let mut snap = (live, caps, custom_io);
        let outcome = run_pipeline(&ctx, &mut state, &mut snap).await;
        let cm = matches!(outcome, Err(CliError::StateFile(ClusterMismatch { .. })));
        chk!(!(args.dry_run || cm), outcome.and_then(fmt_out));
        let cleanup = restore_policies(&ctx, &mut state, outcome.is_ok()).await;
        match (outcome, cleanup) {
            (Ok(res), Ok(())) => {
                let (rb, tt) = (&mut state.rebuild, &target_templates);
                rb.pending_latest_rollbacks.retain(|k, _| !tt.contains(k));
                let pend = rb.has_pending_recovery();
                chk!(!pend, unsup!("deferred recovery still pending"));
                _ = (rb.completed = true, ctx.save_state(&state)?);
                fmt_out(res)
            }
            (Ok(_), Err(err)) | (Err(err), Ok(())) => Err(err),
            (Err(e1), Err(e2)) => Err(api_err(500, format!("{e1}; restore failed: {e2}"))),
        }
    }
}
type PipeOut = Res<(Value, String)>;
async fn run_pipeline(ctx: Ctx<'_>, state: &mut UpgradeState, snap: &mut SnapData) -> PipeOut {
    let args = ctx.args;
    let ((init_rels, init_pools, init_pols), caps, custom_io) = snap;
    let (orig_pols, rc) = (init_pols.clone(), (&init_rels[..], &*state));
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
        let is_act = |j: &PJob| j.terminal_state.is_none() && j.template_name == sys;
        let has_pend = state.pending_builds.iter().any(is_act);
        let ok = |r: &&RebuiltTemplateRelease| {
            let k = (&r.template_name, r.environment, r.base_content_hash);
            !has_pend
                && r.verified_env
                && live_ids.contains(&r.release_id)
                && k == (&name, args.environment, base)
        };
        let rel = if let Some(r) = extras.iter().find(|e| e.template_name == name).cloned() {
            if has_pend && !args.dry_run {
                clear_pend(ctx, state, sys, false).await?;
            }
            (!args.dry_run).then(|| record_rebuilt_release(state, r.clone()));
            (ctx.save_state(state)?, r).1
        } else if let Some(r) = state.rebuild.rebuilt_releases.iter().rfind(ok).cloned() {
            r
        } else if args.dry_run {
            let nil = (Uuid::nil(), zero);
            mk_rel(&name, (nil, (args.environment, base), false))
        } else {
            let (jid, r) = build_tpl(ctx, state, (sys, base, args.build_timeout)).await?;
            (job_ids.insert(r.template_name.clone(), jid), r).1
        };
        (!rel.release_id.is_nil()).then(|| seed_hash.get_or_insert(rel.content_hash));
        rebuilt.insert(rel.template_name.clone(), rel);
    }
    for e in &extras {
        let ins = rebuilt.insert(e.template_name.clone(), e.clone()).is_none();
        (ins && !args.dry_run).then(|| record_rebuilt_release(state, e.clone()));
    }
    ctx.save_state(state)?;
    for (k, r) in &rebuilt {
        (!r.release_id.is_nil()).then(|| cands.insert(k.clone(), r.content_hash));
    }
    check_pending_upserts(state, &rebuilt, args.dry_run)?;
    if !args.dry_run {
        (*init_rels, *init_pools, *init_pols) = ctx.fetch_live(None).await?;
        let gc = ((&init_rels[..], &mut init_pols[..]), (&cands, &mut floors));
        policy_guards.extend(apply_guards(ctx, state, gc).await?);
    }
    let ex_n = extras.iter().map(|e| e.template_name.as_str());
    let mut ordered_names = vec!["seed", "code-runtime"];
    ordered_names.extend(ex_n.filter(|n| !matches!(*n, "seed" | "code-runtime")));
    let (pool_tmo, dl) = (args.pool_timeout, Instant::now() + args.pool_timeout);
    let pre_rpp = (&init_rels[..], &init_pools[..], &init_pols[..]);
    let (io_p, sc) = ((&orig_pols[..], &custom_io[..]), (*caps, &floors, dl));
    let seeds = apply_seeds(ctx, state, (&(pre_rpp, io_p, sc), &rebuilt)).await?;
    if !args.dry_run {
        let pl_tmo = || "timed out refreshing warm-pool inventory".to_string();
        (_, *init_pools, *init_pols) = ctx.fetch_live(Some((dl, &pl_tmo))).await?;
    }
    let live_rpp = (&init_rels[..], &init_pools[..], &init_pols[..]);
    let (pool_actions, waits) = stage_pools(ctx, state, (live_rpp, &rebuilt, dl)).await?;
    let mut promoted: BTreeMap<String, Uuid> = BTreeMap::new();
    if !args.dry_run {
        let rp = (&init_rels[..], &init_pools[..]);
        wait_pools(ctx, (rp, &waits[..], (pool_tmo, dl))).await?;
        ctx.reconfirm_dl(None).await?;
        for &name in &ordered_names {
            if let Some(rel) = rebuilt.get(name) {
                let rb = &state.rebuild;
                let fb = rb
                    .pending_latest_rollbacks
                    .get(name)
                    .map(|e| e.previous_release_id);
                let Some(prev) = rb.run_incumbents.get(name).map(|s| s.release_id).or(fb) else {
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
            (_, true, _) => "planned-tag".into(),
            (_, _, Some(i)) => format!("tagged latest ({i})"),
            _ => "staged".into(),
        };
        let dig = ch.map_or_else(|| "-".into(), |h| h.short_string());
        table.add_row([name.into(), uid(rid), dig, uid(pri), st]);
        let item = json!({ "template_name": name, "planned_build": planned, "planned_latest_tag": p_tag.then_some(rid).flatten(), "job_id": job_ids.get(name), "release_id": rid, "content_hash": ch, "prior_latest_release_id": pri });
        templates.push(prune_null(item));
    }
    let sf_str = ctx.io.0.path().display().to_string();
    let sfx = if args.dry_run { " (dry-run)" } else { "" };
    let env = short_ref(&args.environment.to_string());
    let (cn, cid, md) = (&ctx.io.2.name, ctx.io.2.id, args.mode);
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
type SnapIn<'a> = (RelRows<'a>, PoolRows<'a>, PolRows<'a>);
fn capture_snaps(st: &mut UpgradeState, s: SnapIn<'_>, tgts: &LatSet) -> Res<LatSet> {
    use crate::admin_client::WarmPoolConfigOwner::Manual;
    let (rels, pools, pols) = s;
    let is_l = |r: &&RelRow| r.is_firecracker() && r.tags.iter().any(|x| x == "latest");
    let mid = !st.rebuild.completed && !st.rebuild.seed_barriers.is_empty();
    (!mid && st.pending_rebuild_hint().is_none()).then(|| st.rebuild.run_incumbents.clear());
    let mut live_lat = BTreeSet::new();
    for r in rels.iter().filter(is_l) {
        let k = r.template_name.to_string();
        if tgts.contains(&k) && live_lat.insert(k.clone()) {
            let sl = SavedLatestRelease {
                release_id: r.id,
                content_hash: r.content_hash,
            };
            st.rebuild.run_incumbents.entry(k).or_insert(sl);
        }
    }
    chk!(!st.warm_pool_snapshot_captured, Ok(live_lat));
    if st.saved_warm_pools.is_empty() && st.saved_autoscaler_warm_pools.is_empty() {
        for p in pools {
            let (ow, sv) = (p.managed_by, SavedWarmPoolConfig::try_from(p.clone())?);
            if ow == Manual {
                st.saved_warm_pools.push(sv);
            } else if !sv.encryptable && sv.enabled {
                st.saved_autoscaler_warm_pools.push(sv);
            }
        }
        st.fenced_pool_shapes.clear();
    }
    if st.saved_warm_pool_policies.is_empty() {
        let fc = |p: &WPol| (p.runtime == "fc").then(|| p.spec.clone());
        st.saved_warm_pool_policies = pols.iter().filter_map(fc).collect();
    }
    if st.saved_template_tags.is_empty() {
        let (lat, mut seen) = (TemplateTag::latest(), BTreeSet::new());
        for r in rels.iter().filter(is_l) {
            if seen.insert(r.template_name.clone()) {
                let tag_row = SavedTemplateTag {
                    template_name: r.template_name.clone(),
                    tag: lat.clone(),
                    release_id: r.id,
                };
                st.saved_template_tags.push(tag_row);
            }
        }
    }
    st.warm_pool_snapshot_captured = true;
    Ok(live_lat)
}
