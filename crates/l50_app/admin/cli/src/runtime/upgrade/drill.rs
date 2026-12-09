//! `space-admin-cli runtime upgrade drill`: live-cluster runtime qualification.

use std::{collections::BTreeMap, path::Path, path::PathBuf, time::Duration};

use super::guards::TemplateReleaseRow;
use super::rebuild::env_for;
use super::records::{SavedWarmPoolPolicy, parse_duration_arg};
use super::state::{
    ClusterIdentity, StateFileError, StateFileLock, UpgradeState, UpgradeStateStore,
    acquire_state_lock_mode, check_existing_entry, read_existing_state_file, remove_state_file,
    resolve_state_file_path_with, validate_file_path, write_state_file_atomic,
};
use super::{
    AdminClient, CliError, PolicyEnvironmentState, UpgradeNodePage, UpgradeNodeStatus,
    UpgradePolicy, decode, interpret_response, opt_env, render_output, short_ref,
};
use pplx_space_admin_protocol::{
    AdminNodeGroupResponse, AdminNodeResponse, AdminNodeRuntimeInstallation,
};
use pplx_space_execution_spec::{EnvironmentReference, RuntimeKind};
use pplx_space_node_model::{NodeGroupId, NodeManagedBy, NodeRole};
use pplx_space_template_model::TemplateReference;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::time::Instant;
use uuid::Uuid;
macro_rules! ensure_drill {
    ($ok:expr, $($arg:tt)*) => {
        if !($ok) { return $crate::runtime::upgrade::drill::fail(format!($($arg)*)); }
    };
}
mod seed;
#[cfg(test)]
mod seed_support_tests;
mod support;
#[cfg(test)]
mod tests;
pub(super) use seed::PendingDrillSeedBuild;
use seed::{build_seed, normalize_digest};
use support::{
    EnvSpec, cleanup_nodes_and_sandboxes, cleanup_remaining, drill_post, fetch_env_spec,
    run_attached_command, suspend_and_verify_s3, validate_data_plane_origin, wait_op,
};
pub(super) type Res<T = ()> = Result<T, CliError>;
pub(super) fn fail<T>(msg: impl Into<String>) -> Res<T> {
    Err(CliError::Unsupported(msg.into()))
}
pub(super) fn jstr<'a>(v: &'a Value, k: &str) -> Option<&'a str> {
    v.get(k).and_then(Value::as_str)
}
pub(super) fn parse_op_ids(raw: &str, ctx: &str) -> Res<(String, String)> {
    let v: Value = decode(raw, ctx)?;
    let req = |k| {
        let s = jstr(&v, k).filter(|s| !s.is_empty());
        s.map(str::to_string)
            .ok_or_else(|| CliError::Decode(format!("{ctx} omitted {k}")))
    };
    Ok((req("sandbox_id")?, req("operation_id")?))
}
#[derive(clap::Args)]
pub(crate) struct RuntimeUpgradeDrillArgs {
    #[arg(long, value_name = "ENVIRONMENT")]
    pub(crate) environment: EnvironmentReference,
    #[arg(long, value_name = "TEMPLATE")]
    pub(crate) drill_template: Option<TemplateReference>,
    #[arg(long, value_name = "URL")]
    pub(crate) data_plane_url: Option<String>,
    #[arg(long, value_name = "PREFIX")]
    pub(crate) expected_kernel_prefix: Option<String>,
    #[arg(long)]
    pub(crate) require_cross_node: bool,
    #[arg(long, value_name = "DURATION", value_parser = parse_duration_arg, default_value = "2h")]
    pub(crate) build_timeout: Duration,
    #[arg(long, value_name = "DURATION", value_parser = parse_duration_arg, default_value = "3m")]
    pub(crate) operation_timeout: Duration,
    #[arg(long, value_name = "DURATION", value_parser = parse_duration_arg, default_value = "2s")]
    pub(crate) poll_interval: Duration,
    #[arg(long, value_name = "FILE")]
    pub(crate) state_file: Option<PathBuf>,
    #[arg(long)]
    pub(crate) dry_run: bool,
    #[arg(long, conflicts_with = "dry_run")]
    pub(crate) cleanup_only: bool,
    #[arg(long, conflicts_with = "dry_run")]
    pub(crate) uncordon_nodes: bool,
    #[arg(long, conflicts_with = "dry_run")]
    pub(crate) clear_pending: bool,
    #[arg(long)]
    pub(crate) json: bool,
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct DrillState {
    pub(super) cordoned_node_ids: Vec<Uuid>,
    /// `(idempotency_key, org_id, template)` persisted before `POST /sandboxes`.
    pub(super) pending_sandbox: Option<(String, Uuid, String)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) pending_create_op: Option<String>,
    pub(super) sandbox_ids: Vec<String>,
    pub(super) pending_seed_build: Option<PendingDrillSeedBuild>,
    pub(super) ephemeral_release_ids: Vec<Uuid>,
    pub(super) seed_policy_restores: Vec<SavedWarmPoolPolicy>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) seed_policy_written: Vec<SavedWarmPoolPolicy>,
    pub(super) temp_retain_tags: Vec<(Uuid, String)>,
}
impl DrillState {
    pub(super) fn is_empty(&self) -> bool {
        *self == Self::default()
    }
    pub(super) fn summary_line(&self) -> Option<String> {
        let (mut out, b) = (Vec::new(), usize::from);
        let mut p = |n: usize, s: &str| out.extend((n > 0).then(|| format!("{n} {s}")));
        let p0 = b(!self.seed_policy_written.is_empty());
        p(self.cordoned_node_ids.len(), "cordoned node(s)");
        p(b(self.pending_sandbox.is_some()), "pending sandbox");
        p(b(self.pending_create_op.is_some()), "pending create op");
        p(self.sandbox_ids.len(), "probe sandbox(es)");
        p(b(self.pending_seed_build.is_some()), "pending seed build");
        p(self.ephemeral_release_ids.len(), "ephemeral release(s)");
        let n_pol = self.seed_policy_restores.len().max(p0);
        p(n_pol, "seed policy restore(s)");
        p(self.temp_retain_tags.len(), "temporary tag(s)");
        (!out.is_empty()).then(|| out.join(", "))
    }
}
impl UpgradeState {
    pub(super) fn ensure_no_active_drill(&self, path: &Path) -> Result<(), StateFileError> {
        let Some(s) = self.drill.summary_line() else {
            return Ok(());
        };
        let (path, summary) = (path.to_path_buf(), format!("drill={s:?}"));
        Err(StateFileError::ActiveCleanupPending { path, summary })
    }
}
type ClusterLock = (PathBuf, StateFileLock, bool);
type LockRes<T = ()> = Result<T, StateFileError>;
type EnvRoots = (Option<std::ffi::OsString>, Option<std::ffi::OsString>);
#[cfg(not(test))]
pub(super) fn state_env_roots() -> EnvRoots {
    (std::env::var_os("XDG_STATE_HOME"), std::env::var_os("HOME"))
}
#[cfg(test)]
pub(super) fn state_env_roots() -> EnvRoots {
    static D: std::sync::LazyLock<tempfile::TempDir> =
        std::sync::LazyLock::new(|| tempfile::tempdir().expect("tempdir"));
    (Some(D.path().as_os_str().to_os_string()), None)
}
fn norm_path(p: &Path) -> PathBuf {
    let a = std::path::absolute(p).unwrap_or_else(|_| p.to_path_buf());
    let mut cur = a.as_path();
    loop {
        if let Ok(c) = cur.canonicalize() {
            return c.join(a.strip_prefix(cur).unwrap_or(Path::new("")));
        }
        let Some(par) = cur.parent() else { return a };
        cur = par;
    }
}
type OptOs<'a> = Option<&'a std::ffi::OsStr>;
type MChk<'a> = (&'a Path, &'a std::ffi::OsStr, OptOs<'a>, OptOs<'a>);
pub(super) fn is_drill_marker((p, n, x, h): MChk<'_>) -> bool {
    let s = n.to_str().and_then(|s| s.strip_suffix(".drill"));
    let Some(id) = s.and_then(|u| Uuid::parse_str(u).ok()) else {
        return false;
    };
    match resolve_state_file_path_with(None, id, x, h) {
        Ok(d) => norm_path(p) == norm_path(&d.with_extension("drill")),
        // When default roots are unset, custom --state-file commands place the
        // marker beside the state file as `<cluster_id>.drill`.
        Err(StateFileError::NoStateDirectory) => true,
        Err(_) => false,
    }
}
fn cluster_drill_path_with(
    id: Uuid,
    state_path: &Path,
    custom_path: bool,
    xdg: OptOs<'_>,
    home: OptOs<'_>,
) -> LockRes<PathBuf> {
    match resolve_state_file_path_with(None, id, xdg, home) {
        Ok(d) => Ok(d.with_extension("drill")),
        Err(StateFileError::NoStateDirectory) if custom_path => {
            Ok(state_path.with_file_name(format!("{id}.drill")))
        }
        Err(e) => Err(e),
    }
}
fn cluster_drill_path_for(st: &Store) -> LockRes<PathBuf> {
    let (xdg, home) = state_env_roots();
    cluster_drill_path_with(
        st.cluster().id,
        st.path(),
        st.is_custom_path(),
        xdg.as_deref(),
        home.as_deref(),
    )
}
fn lock_cluster_drill(st: &Store, sh: bool, allow: Option<&Path>) -> LockRes<ClusterLock> {
    let mp = cluster_drill_path_for(st)?;
    let mname = validate_file_path(&mp)?;
    let clk = acquire_state_lock_mode(&mp, mname, sh)?;
    if let Some(raw) = read_existing_state_file(&mp, mname, Some(&clk))? {
        match serde_json::from_str::<Value>(&raw) {
            Ok(v) => {
                let p = jstr(&v, "path").map_or_else(|| mp.clone(), PathBuf::from);
                if !allow.is_some_and(|a| norm_path(a) == norm_path(&p)) {
                    let s = jstr(&v, "summary").unwrap_or("uncleaned drill");
                    let summary = format!("drill={s:?}");
                    return Err(StateFileError::ActiveCleanupPending { path: p, summary });
                }
            }
            Err(_) if allow.is_some() => {}
            Err(e) => {
                let reason = e.to_string();
                return Err(StateFileError::Malformed { path: mp, reason });
            }
        }
    }
    Ok((mp, clk, !sh))
}
pub(super) fn ensure_cluster_drill_clear(st: &Store) -> LockRes<ClusterLock> {
    lock_cluster_drill(st, true, None)
}
pub(super) fn sync_cluster_drill(st: &Store, s: &UpgradeState) -> LockRes {
    let sum = s.drill.summary_line();
    if sum.is_none() && matches!(&st.cluster_lock, Some((_, _, false))) {
        return Ok(());
    }
    let mp = cluster_drill_path_for(st)?;
    let mname = validate_file_path(&mp)?;
    if sum.is_none() && !check_existing_entry(&mp, mname)? {
        return Ok(());
    }
    let has_ex = matches!(&st.cluster_lock, Some((_, _, true)));
    let owned = (!has_ex)
        .then(|| acquire_state_lock_mode(&mp, mname, false))
        .transpose()?;
    let cur = st.cluster_lock.as_ref().map(|x| &x.1);
    let lk = owned.as_ref().or(cur).expect("lock");
    let own_p = norm_path(st.path());
    if let Some(sum) = sum {
        let b = format!("{}\n", json!({ "path": own_p, "summary": sum }));
        return write_state_file_atomic(&mp, mname, b.as_bytes(), lk);
    }
    if let Some(raw) = read_existing_state_file(&mp, mname, Some(lk))? {
        let v = serde_json::from_str::<Value>(&raw).ok();
        let owner = v.as_ref().and_then(|v| jstr(v, "path"));
        if owner.is_none_or(|p| norm_path(Path::new(p)) == own_p) {
            let _ = remove_state_file(&mp, mname, lk, true)?;
        }
    }
    Ok(())
}
impl UpgradeStateStore {
    pub(super) fn hold_cluster_no_drill(&mut self) -> Result<(), StateFileError> {
        if self.dry_run {
            return Ok(());
        }
        if self.cluster_lock.is_none() {
            self.cluster_lock = Some(lock_cluster_drill(self, true, None)?);
        }
        let lock = self.lock_for_capture()?;
        self.load_with_lock(lock.as_ref())?
            .map(|s| s.ensure_no_active_drill(self.path()))
            .transpose()?;
        Ok(())
    }

    pub(super) fn hold_lock_no_drill(&mut self) -> Result<(), StateFileError> {
        if self.dry_run {
            return Ok(());
        }
        if self.cluster_lock.is_none() {
            self.cluster_lock = Some(lock_cluster_drill(self, true, None)?);
        }
        if self.held_lock.is_none() {
            let lock = self.lock_for_capture()?;
            self.load_with_lock(lock.as_ref())?
                .map(|s| s.ensure_no_active_drill(self.path()))
                .transpose()?;
            self.held_lock = lock;
        }
        Ok(())
    }

    pub(super) fn hold_drill_locks(&mut self) -> Result<(), StateFileError> {
        if self.dry_run {
            return Ok(());
        }
        if self.cluster_lock.is_none() {
            let allow = Some(self.path());
            self.cluster_lock = Some(lock_cluster_drill(self, false, allow)?);
        }
        if self.held_lock.is_none() {
            self.held_lock = self.lock_for_capture()?;
        }
        Ok(())
    }
}
impl AdminClient {
    pub(super) async fn open_guard_tag_store(&self, sf: Option<&Path>) -> Res<Store> {
        let mut st = self.open_upgrade_store(sf, false).await?;
        st.hold_lock_no_drill()?;
        Ok(st)
    }
}
type Store = UpgradeStateStore;
pub(super) struct DrillCtx<'a> {
    pub(super) client: &'a AdminClient,
    pub(super) store: &'a UpgradeStateStore,
    pub(super) state: &'a mut UpgradeState,
    pub(super) args: &'a RuntimeUpgradeDrillArgs,
    pub(super) allow_clear: bool,
    pub(super) cleared_pending: bool,
    pub(super) live_cordoned: Option<Uuid>,
}
type Ctx<'a> = DrillCtx<'a>;
type Cln<'a> = (&'a mut Vec<String>, &'a str);
impl DrillCtx<'_> {
    pub(super) fn save(&self) -> Res {
        self.store.save(self.state, None).map_err(Into::into)
    }
    pub(super) fn poll(&self) -> Duration {
        self.args.poll_interval
    }
    pub(super) fn op_timeout(&self) -> Duration {
        self.args.operation_timeout
    }
    pub(super) fn clean<T, E>(
        &mut self,
        c: Cln<'_>,
        r: Result<T, E>,
        f: impl FnOnce(&mut DrillState),
    ) where
        E: std::fmt::Display,
    {
        match r {
            Ok(_) => {
                f(&mut self.state.drill);
                c.0.extend(self.save().err().map(|e| format!("persist state: {e}")));
            }
            Err(e) => c.0.push(format!("{}: {e}", c.1)),
        }
    }
}
type EnvRef = EnvironmentReference;
#[derive(Default, Serialize)]
struct DrillReport {
    dry_run: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    cleanup_only: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    cleared_pending: bool,
    cluster_id: Uuid,
    cluster_name: String,
    state_file: String,
    environment_ref: String,
    drill_template: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    sandbox_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    guest_kernel: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    snapshot_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    snapshot_storage_location: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    origin_worker_node_id: Option<Uuid>,
    #[serde(skip_serializing_if = "Option::is_none")]
    destination_worker_node_id: Option<Uuid>,
    eligible_worker_count: usize,
    cross_node_eligible: bool,
    same_node_verified: bool,
    cross_node_verified: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    cross_node_skip_reason: Option<String>,
}
fn base_report(cl: &ClusterIdentity, st: &Store, e: EnvRef, tpl: String) -> DrillReport {
    let mut r = DrillReport::default();
    (r.cluster_id, r.cluster_name, r.drill_template) = (cl.id, cl.name.clone(), tpl);
    (r.state_file, r.environment_ref) = (st.path().display().to_string(), e.to_string());
    r
}
fn verify_kernel(k: &str, (cat, prefix): (&str, Option<&str>)) -> Res {
    let sfx = k.strip_prefix(cat);
    let ok = k == cat || sfx.is_some_and(|r| r.starts_with(['-', '+']));
    ensure_drill!(ok, "catalog kernel {cat:?}, booted {k:?}");
    if let Some(p) = prefix {
        ensure_drill!(k.starts_with(p), "expected kernel prefix {p:?}, got {k:?}");
    }
    Ok(())
}
fn verify_guest_probe(ctx: (&str, &str, &str), k_cfg: (&str, Option<&str>), out: &str) -> Res {
    let (stage, sbx, m) = ctx;
    let mut ls: Vec<_> = out.lines().map(str::trim).collect();
    ls.retain(|l| !l.is_empty());
    let ok = ls.contains(&m) && ls.contains(&"alive");
    ensure_drill!(ok, "{stage} check failed on {sbx}: {out:?}");
    let rest = ls.into_iter().find(|&l| l != m && l != "alive");
    verify_kernel(rest.unwrap_or(""), k_cfg)
}
async fn confirm_cluster(c: &AdminClient, store: &UpgradeStateStore, cl: &ClusterIdentity) -> Res {
    let live = c.fetch_cluster_identity().await?;
    let mm = || CliError::from(live.mismatch(store.path(), cl.id, Some(cl.name.clone())));
    (live.id == cl.id).then_some(()).ok_or_else(mm)
}
async fn fetch_sandbox_active_node(c: &AdminClient, sbx_id: &str, tpl: &str) -> Res<Uuid> {
    let v: Value = c.admin_get(&format!("/sandboxes/{sbx_id}")).await?;
    if let (Some((_, d)), Some(ch)) = (tpl.split_once('@'), jstr(&v, "content_hash")) {
        let same = normalize_digest(ch) == normalize_digest(d);
        ensure_drill!(same, "sandbox {sbx_id} digest {ch} != {d}");
    }
    if let Some(rt) = jstr(&v, "runtime") {
        let is_fc = RuntimeKind::parse(rt).ok() == Some(RuntimeKind::Firecracker);
        ensure_drill!(is_fc, "sandbox {sbx_id} runtime {rt}");
    }
    let opt = jstr(&v, "active_node_id").and_then(|s| s.parse().ok());
    opt.ok_or_else(|| CliError::Decode(format!("sandbox {sbx_id} omitted active_node_id")))
}
type TplEnv<'a> = (&'a TemplateReference, &'a UpgradePolicy, EnvRef);
async fn ensure_tpl_env(c: &AdminClient, t: TplEnv<'_>, st: Option<&UpgradeState>) -> Res<usize> {
    let (tpl, policy, target) = t;
    let d = tpl.artifact_digest().expect("validated digest-pinned");
    let (bare, name) = (normalize_digest(&d.to_string()), tpl.name().as_str());
    let rels: Vec<TemplateReleaseRow> = c.admin_get("/template-releases").await?;
    let hit = |r: &&TemplateReleaseRow| {
        let nm = r.template_name.as_str() == name && r.is_firecracker();
        nm && normalize_digest(&r.raw_hash) == bare
    };
    let m: Vec<Uuid> = rels.iter().filter(hit).map(|r| r.id).collect();
    ensure_drill!(!m.is_empty(), "{tpl} missing from /template-releases");
    check_no_default_twin_shadow(&tpl.to_string(), m.len(), policy, target)?;
    let pop = c.fetch_upgrade_population().await?;
    let rel_n = pop.counts_for(target).template_releases;
    ensure_drill!(rel_n > 0, "target {target} has 0 releases");
    if let Some(s) = st {
        if m.iter().any(|&id| env_for(s, id, true) == Some(target)) {
            return Ok(m.len());
        }
        let bad = |&id| env_for(s, id, false).is_some_and(|e| e != target);
        ensure_drill!(!m.iter().any(bad), "{tpl} recorded for another environment");
    }
    let mut other = pop.unbound.template_releases + pop.unrecorded.template_releases;
    other += pop.invalid.template_releases;
    for e in &pop.environments {
        other += u64::from(e.environment_ref != target) * e.counts.template_releases;
    }
    let def_ok = policy.default_environment_ref == Some(target);
    let sole = def_ok && policy.legacy_unbound_allowed == Some(false) && other == 0;
    ensure_drill!(sole, "cannot verify {tpl} is bound to {target}");
    Ok(m.len())
}
type DryA<'a> = (&'a RuntimeUpgradeDrillArgs, Uuid, &'a UpgradePolicy);
type DryB<'a> = (&'a Store, &'a ClusterIdentity);
async fn run_dry_drill(c: &AdminClient, a: DryA<'_>, b: DryB<'_>) -> Res<String> {
    let ((args, org_id, policy), (store, cl)) = (a, b);
    let existing = store.load()?;
    if let Some(mut ex) = existing.clone() {
        ex.bind_target(store.path(), store.is_custom_path(), args.environment)?;
    }
    let env = args.environment;
    let dt = args.drill_template.as_ref();
    let twins = match dt {
        Some(t) => ensure_tpl_env(c, (t, policy, env), existing.as_ref()).await?,
        None => 1,
    };
    let spec = fetch_env_spec(c, env).await?;
    if let Some(p) = args.expected_kernel_prefix.as_deref() {
        let sfx = p.strip_prefix(spec.3.as_str());
        let ok = spec.3.starts_with(p) || sfx.is_some_and(|r| r.starts_with(['-', '+']));
        ensure_drill!(ok, "catalog kernel {:?} doesn't match prefix {p:?}", spec.3);
    }
    let (workers, pages, groups) = fetch_workers(c, org_id).await?;
    confirm_cluster(c, store, cl).await?;
    let fleet = Fleet::new(&workers, &pages, (env, &spec, groups, policy.generation));
    let (eligible, cross_ok, skip, has_direct) = fleet.dry_summary();
    let sp_ok = twins <= 1 || !has_direct;
    ensure_drill!(sp_ok, "Direct workers don't boot template twins");
    if args.require_cross_node && !cross_ok {
        let why = skip.unwrap_or_default();
        return fail(format!("dry-run cross-node check failed: {why}"));
    }
    let tpl = dt.map_or_else(|| "<untagged-seed>".into(), ToString::to_string);
    let mut r = base_report(cl, store, env, tpl);
    (r.dry_run, r.eligible_worker_count) = (true, eligible);
    (r.cross_node_eligible, r.cross_node_skip_reason) = (cross_ok, skip);
    render_output(&r, args.json, render_drill_report)
}
type LiveOrg<'a> = (Uuid, &'a ClusterIdentity, &'a mut Option<Uuid>);
async fn run_live(ctx: &mut Ctx<'_>, pol: &UpgradePolicy, lc: LiveOrg<'_>) -> Res<DrillReport> {
    let ((org_id, cl, unsettled_cordon), env) = (lc, ctx.args.environment);
    let sys_spec = fetch_env_spec(ctx.client, env).await?;
    let (tpl, twins, pol_gen) = match &ctx.args.drill_template {
        Some(t) => {
            let n = ensure_tpl_env(ctx.client, (t, pol, env), Some(ctx.state)).await?;
            (t.to_string(), n, pol.generation)
        }
        None => {
            let (t, n) = build_seed(ctx, pol).await?;
            let cur = ctx.client.fetch_upgrade_policy().await?;
            ensure_target_executes(&cur, env)?;
            if n > 1 {
                ensure_drill!(
                    cur.default_environment_ref == Some(env),
                    "policy default changed during seed build; retry"
                );
            }
            (t, n, cur.generation)
        }
    };
    let sbx = create_sandbox(ctx, org_id, &tpl).await?;
    if twins > 1 {
        let post = ctx.client.fetch_upgrade_policy().await?;
        let pinned = post.generation == pol_gen && post.default_environment_ref == Some(env);
        ensure_drill!(pinned, "policy changed during sandbox create; retry");
    }
    let init_node = fetch_sandbox_active_node(ctx.client, &sbx, &tpl).await?;
    let (init_workers, init_pages, init_groups) = fetch_workers(ctx.client, org_id).await?;
    Fleet::new(
        &init_workers,
        &init_pages,
        (env, &sys_spec, init_groups, pol_gen),
    )
    .ensure_node(init_node, "initial")?;
    let is_direct_init =
        |w: &AdminNodeResponse| (w.id.as_uuid(), w.managed_by) == (init_node, NodeManagedBy::Space);
    let sp_ok = twins <= 1 || !init_workers.iter().any(is_direct_init);
    ensure_drill!(sp_ok, "Direct worker {init_node} can't boot template twins");
    let kp = ctx.args.expected_kernel_prefix.as_deref();
    let k_cfg = (sys_spec.3.as_str(), kp);
    let marker = format!("drill-{}", Uuid::now_v7());
    let setup_cmd = format!(
        "printf '%s\\n' '{marker}' >/var/tmp/runtime-drill-marker && (nohup sleep 3600 >/dev/null 2>&1 & echo $! >/var/tmp/runtime-drill-pid) && uname -r && cat /var/tmp/runtime-drill-pid"
    );
    let setup_out = run_attached_command(ctx, &sbx, &setup_cmd).await?;
    let k_opt = setup_out.lines().map(str::trim).find(|l| !l.is_empty());
    let empty_k = || CliError::Decode(format!("empty guest kernel on {sbx}"));
    let kernel = k_opt.ok_or_else(empty_k)?.to_string();
    verify_kernel(&kernel, k_cfg)?;
    let (mut snap_id, mut snap_loc) = suspend_and_verify_s3(ctx, &sbx).await?;
    sbx_act(ctx, &sbx, "force-wake", None).await?;
    let verify_cmd = "cat /var/tmp/runtime-drill-marker && uname -r && kill -0 $(cat /var/tmp/runtime-drill-pid) && echo alive";
    let wake1 = run_attached_command(ctx, &sbx, verify_cmd).await?;
    verify_guest_probe(("same-node wake", &sbx, &marker), k_cfg, &wake1)?;
    let origin = fetch_sandbox_active_node(ctx.client, &sbx, &tpl).await?;
    ensure_drill!(origin == init_node, "same-node wake moved to {origin}");
    let (workers, pages, groups) = fetch_workers(ctx.client, org_id).await?;
    let fleet = Fleet::new(&workers, &pages, (env, &sys_spec, groups, pol_gen));
    fleet.ensure_node(origin, "same-node")?;
    let (elig_n, ..) = fleet.dry_summary();
    let (cordon_origin, expect_cross, skip_reason) = match fleet.cross_node_plan(origin)? {
        Ok(cordon_origin) => (cordon_origin, true, None),
        Err(why) if ctx.args.require_cross_node => return fail(format!("cross-node: {why}")),
        Err(why) => (false, false, Some(why.to_string())),
    };
    let dest = if expect_cross {
        (snap_id, snap_loc) = suspend_and_verify_s3(ctx, &sbx).await?;
        if cordon_origin {
            let dl = Instant::now() + ctx.op_timeout();
            let node_path = format!("/nodes/{origin}");
            let origin_node: AdminNodeResponse =
                ctx.client.admin_get_dl(&node_path, Some(dl)).await?;
            let uncordoned = origin_node.cordoned == Some(false) && !has_drain(&origin_node);
            ensure_drill!(uncordoned, "origin {origin} cordoned or draining");
            if !ctx.state.drill.cordoned_node_ids.contains(&origin) {
                ctx.state.drill.cordoned_node_ids.push(origin);
                ctx.save()?;
            }
            ctx.live_cordoned = Some(origin);
            *unsettled_cordon = Some(origin);
            let (sfx, mut retried) = (format!("{node_path}:cordon"), false);
            let post = drill_post(ctx.client, (&sfx, None, None), Some(dl), &mut retried).await;
            if let Err(e) = post.and_then(|(st, body)| interpret_response(st, &body)) {
                if !retried {
                    *unsettled_cordon = None;
                    ctx.live_cordoned = None;
                    ctx.state.drill.cordoned_node_ids.retain(|&x| x != origin);
                    ctx.save()?;
                }
                return Err(e);
            }
            *unsettled_cordon = None;
        }
        sbx_act(ctx, &sbx, "force-wake", None).await?;
        let dest = fetch_sandbox_active_node(ctx.client, &sbx, &tpl).await?;
        ensure_drill!(dest != origin, "still on {origin}");
        let (dest_workers, dest_pages, dest_groups) = fetch_workers(ctx.client, org_id).await?;
        Fleet::new(
            &dest_workers,
            &dest_pages,
            (env, &sys_spec, dest_groups, pol_gen),
        )
        .ensure_node(dest, "destination")?;
        let post = ctx.client.fetch_upgrade_policy().await?;
        ensure_drill!(
            post.generation == pol_gen,
            "policy changed during drill; retry"
        );
        ensure_target_executes(&post, env)?;
        let wake2 = run_attached_command(ctx, &sbx, verify_cmd).await?;
        verify_guest_probe(("post-restore", &sbx, &marker), k_cfg, &wake2)?;
        dest
    } else {
        let post = ctx.client.fetch_upgrade_policy().await?;
        ensure_drill!(
            post.generation == pol_gen,
            "policy changed during drill; retry"
        );
        ensure_target_executes(&post, env)?;
        origin
    };
    let mut report = base_report(cl, ctx.store, env, tpl);
    report.sandbox_id = Some(sbx);
    report.guest_kernel = Some(kernel);
    report.snapshot_id = Some(snap_id);
    report.snapshot_storage_location = Some(snap_loc);
    report.origin_worker_node_id = Some(origin);
    report.destination_worker_node_id = Some(dest);
    report.eligible_worker_count = elig_n;
    report.same_node_verified = true;
    report.cross_node_eligible = expect_cross;
    report.cross_node_verified = expect_cross;
    report.cross_node_skip_reason = skip_reason;
    Ok(report)
}
async fn create_sandbox(ctx: &mut DrillCtx<'_>, org_id: Uuid, tpl: &str) -> Res<String> {
    let dl = Instant::now() + ctx.op_timeout();
    let k = format!("runtime-drill-sbx-{}", Uuid::now_v7());
    ctx.state.drill.pending_sandbox = Some((k.clone(), org_id, tpl.into()));
    ctx.save()?;
    let body = json!({ "org_id": org_id, "sandbox": { "template": tpl, "name": k } });
    let (mut retried, req) = (false, ("/sandboxes", Some(k.as_str()), Some(&body)));
    let (st, text) = drill_post(ctx.client, req, Some(dl), &mut retried).await?;
    if !retried && matches!(st.as_u16(), 400 | 401 | 403 | 404 | 409 | 422) {
        ctx.state.drill.pending_sandbox = None;
        ctx.save()?;
    }
    let (sbx_id, op_id) = parse_op_ids(&interpret_response(st, &text)?, "sandbox create")?;
    let ids = &mut ctx.state.drill.sandbox_ids;
    ids.extend((!ids.contains(&sbx_id)).then_some(sbx_id.clone()));
    let d = &mut ctx.state.drill;
    (d.pending_create_op, d.pending_sandbox) = (Some(op_id.clone()), None);
    ctx.save()?;
    wait_op(ctx.client, &op_id, ctx.poll(), dl).await?;
    ctx.state.drill.pending_create_op = None;
    ctx.save().map(|()| sbx_id)
}
pub(super) async fn sbx_act(ctx: &Ctx<'_>, sbx: &str, act: &str, dl: Option<Instant>) -> Res {
    let dl = dl.unwrap_or_else(|| Instant::now() + ctx.op_timeout());
    let idem = Uuid::now_v7().to_string();
    let sfx = format!("/sandboxes/{sbx}:{act}");
    let req = (sfx.as_str(), Some(idem.as_str()), None);
    let (st, body) = drill_post(ctx.client, req, Some(dl), &mut false).await?;
    let (_, op_id) = parse_op_ids(&interpret_response(st, &body)?, act)?;
    wait_op(ctx.client, &op_id, ctx.poll(), dl).await
}
impl AdminClient {
    pub(super) async fn upgrade_drill_command(&self, args: RuntimeUpgradeDrillArgs) -> Res<String> {
        validate_drill_args(&args)?;
        let cl: Value = self.admin_get("/cluster").await?;
        let uid = |k: &str| {
            let opt = jstr(&cl, k).and_then(|s| s.parse().ok());
            opt.ok_or_else(|| CliError::Decode(k.into()))
        };
        let (org_id, id) = (uid("managing_org_id")?, uid("id")?);
        let name = jstr(&cl, "name").unwrap_or_default().into();
        let cluster = ClusterIdentity { id, name };
        let mut store = Store::new(args.state_file.as_deref(), cluster.clone(), args.dry_run)?;
        let policy = match args.cleanup_only {
            true => None,
            false => Some(self.fetch_upgrade_policy().await?),
        };
        let (env, p_ref) = (args.environment, policy.as_ref());
        let gate = p_ref.map_or(Ok(()), |p| ensure_target_executes(p, env));
        if let Some(pol) = p_ref.filter(|_| args.dry_run) {
            return (
                gate?,
                run_dry_drill(self, (&args, org_id, pol), (&store, &cluster)).await,
            )
                .1;
        }
        store.hold_drill_locks()?;
        let loaded = store.load_with_lock(None)?;
        if let (None, false, Some(pol)) = (&loaded, args.cleanup_only, &policy) {
            ensure_target_executes(pol, args.environment)?;
        }
        let mut state = loaded.unwrap_or_else(|| UpgradeState::new(&cluster));
        confirm_cluster(self, &store, &cluster).await?;
        let mut ctx = DrillCtx {
            client: self,
            store: &store,
            state: &mut state,
            args: &args,
            allow_clear: args.clear_pending,
            cleared_pending: false,
            live_cordoned: None,
        };
        if !ctx.state.drill.is_empty() {
            let mut prior = cleanup_nodes_and_sandboxes(&mut ctx, None).await;
            let pb = ctx.state.drill.pending_seed_build.as_ref();
            let same_v = pb.is_some_and(|p| p.environment == args.environment && p.can_resume());
            let flags_ok =
                !(args.cleanup_only || args.clear_pending || args.drill_template.is_some());
            if !(flags_ok && gate.is_ok() && same_v && prior.is_empty()) {
                cleanup_remaining(&mut ctx, &mut prior).await;
            }
            let pj = prior.join("; ");
            ensure_drill!(prior.is_empty(), "prior drill cleanup failed: {pj}");
        }
        if args.cleanup_only {
            sync_cluster_drill(&store, ctx.state)?;
            let mut r = base_report(&cluster, &store, args.environment, "cleanup-only".into());
            (r.cleanup_only, r.cleared_pending) = (true, ctx.cleared_pending);
            return render_output(&r, args.json, render_drill_report);
        }
        let s0 = &*ctx.state;
        let no_t = s0.temporary_template_tags.is_empty() && s0.saved_template_tags.is_empty();
        let no_g =
            s0.clamped_warm_pool_policies.is_empty() && no_t && s0.fenced_pool_shapes.is_empty();
        let ok_s = s0.pending_builds.is_empty() && !s0.rebuild.has_pending_recovery() && no_g;
        let sd = store.path().display();
        let busy = "has pending build, rebuild, or guard state; settle first";
        ensure_drill!(ok_s, "state file {sd} {busy}");
        gate?;
        let policy = policy.expect("non-cleanup policy");
        let (sp, cp) = (store.path(), store.is_custom_path());
        let bound = ctx.state.bind_target(sp, cp, args.environment)?;
        let snap = policy.to_saved_snapshot();
        if bound | ctx.state.capture_baseline_policy(snap) {
            ctx.save()?;
        }
        ctx.allow_clear = false;
        let mut unsettled_cordon = None;
        let outcome = tokio::select! {
            res = run_live(&mut ctx, &policy, (org_id, &cluster, &mut unsettled_cordon)) => res,
            sig = tokio::signal::ctrl_c() => fail(match sig {
                Ok(()) => "qualification drill interrupted by Ctrl-C; running cleanup".into(),
                Err(e) => format!("signal listener failed ({e}); running cleanup"),
            }),
        };
        let mut errs = cleanup_nodes_and_sandboxes(&mut ctx, unsettled_cordon).await;
        cleanup_remaining(&mut ctx, &mut errs).await;
        match (outcome, errs.is_empty()) {
            (Ok(mut r), true) => {
                r.cleared_pending = ctx.cleared_pending;
                render_output(&r, args.json, render_drill_report)
            }
            (Ok(_), false) => fail(format!("drill passed, cleanup failed: {}", errs.join("; "))),
            (Err(e), true) => Err(e),
            (Err(e), false) => fail(format!("{e} (cleanup errors: {})", errs.join("; "))),
        }
    }
}
fn validate_drill_args(a: &RuntimeUpgradeDrillArgs) -> Res {
    let chk = |ok: bool, m: &str| ok.then_some(()).ok_or_else(|| CliError::Argument(m.into()));
    let dt_ok = a
        .drill_template
        .as_ref()
        .is_none_or(|t| t.artifact_digest().is_some());
    chk(dt_ok, "--drill-template must be digest-pinned")?;
    let kp_ok = !a
        .expected_kernel_prefix
        .as_deref()
        .is_some_and(|p| p.trim().is_empty());
    chk(kp_ok, "--expected-kernel-prefix is empty")?;
    let dp = a.data_plane_url.as_deref();
    dp.map_or(Ok(()), |u| validate_data_plane_origin(u).map(|_| ()))
}
pub(super) fn check_no_default_twin_shadow(t: &str, n: usize, p: &UpgradePolicy, e: EnvRef) -> Res {
    if n > 1 && p.default_environment_ref != Some(e) {
        let def = opt_env(p.default_environment_ref);
        return fail(format!(
            "template {t} has {n} environment twins while default is {def}"
        ));
    }
    Ok(())
}
fn ensure_target_executes(policy: &UpgradePolicy, target: EnvRef) -> Res {
    let def = opt_env(policy.default_environment_ref);
    match policy.entry(target) {
        Some(e) if e.state == PolicyEnvironmentState::Blocked => {
            fail(format!("target {target} is blocked"))
        }
        Some(e) if e.memory_retired => {
            fail(format!("target {target} has checkpoint memory retired"))
        }
        None if policy.default_environment_ref.is_some() => fail(format!(
            "target {target} is unset while default {def} is active"
        )),
        _ => Ok(()),
    }
}
type GroupMap = (Option<NodeGroupId>, Option<NodeGroupId>, jiff::Timestamp);
type WorkerSet = (Vec<AdminNodeResponse>, Vec<UpgradeNodePage>, GroupMap);
pub(super) fn has_drain(n: &AdminNodeResponse) -> bool {
    n.drain_phase.is_some() || n.drain_engine.is_some()
}
async fn fetch_workers(c: &AdminClient, org_id: Uuid) -> Res<WorkerSet> {
    let gs: Vec<AdminNodeGroupResponse> = match c.admin_get("/node-groups").await {
        Ok(v) => v,
        Err(CliError::Api { status: 404, .. }) => Vec::new(),
        Err(e) => return Err(e),
    };
    let def_g = gs.iter().find(|g| g.is_default).map(|g| g.id);
    let hit = |g: &&AdminNodeGroupResponse| g.org_id.is_some_and(|o| o.as_uuid() == org_id);
    let tgt_g = gs.iter().find(hit).map(|g| g.id).or(def_g);
    let q = "/nodes?role=worker&include_occupancy=false";
    let (ws, (now0, t0)) = c.admin_get_dated(q).await?;
    let pages = c.fetch_upgrade_node_pages().await?;
    let now = super::advance_eval_now(now0, t0.elapsed());
    Ok((ws, pages, (def_g, tgt_g, now)))
}
type NodeMap<'a> = BTreeMap<Uuid, (u64, &'a UpgradeNodeStatus)>;
type FleetCfg<'a> = (EnvRef, &'a EnvSpec, GroupMap, u64);
type Nodes<'a> = &'a [AdminNodeResponse];
type Pages<'a> = &'a [UpgradeNodePage];
pub(super) struct Fleet<'a> {
    workers: Nodes<'a>,
    nodes_by_id: NodeMap<'a>,
    env_ref: EnvRef,
    env_spec: &'a EnvSpec,
    default_group: Option<NodeGroupId>,
    target_group: Option<NodeGroupId>,
    eval_now: jiff::Timestamp,
    policy_gen: u64,
}
impl<'a> Fleet<'a> {
    pub(super) fn new(workers: Nodes<'a>, pages: Pages<'a>, cfg: FleetCfg<'a>) -> Self {
        let mut nodes_by_id = BTreeMap::new();
        for page in pages {
            nodes_by_id.extend(page.nodes.iter().map(|n| (n.node_id, (page.generation, n))));
        }
        let (env_ref, env_spec, (default_group, target_group, eval_now), policy_gen) = cfg;
        Self {
            workers,
            nodes_by_id,
            env_ref,
            env_spec,
            default_group,
            target_group,
            eval_now,
            policy_gen,
        }
    }
    pub(super) fn allows(&self, worker: &AdminNodeResponse) -> bool {
        let state_ok = match worker.managed_by {
            NodeManagedBy::Kubernetes => worker.state.as_deref() == Some("ready"),
            NodeManagedBy::Space => worker.state.as_deref().unwrap_or("registered") == "registered",
        };
        let Some(status) = worker.status.as_ref().filter(|s| s.reachable && !s.stale) else {
            return false;
        };
        let inventory = status.execution_inventory.as_ref();
        let Some(&(page_gen, node_status)) = self.nodes_by_id.get(&worker.id.as_uuid()) else {
            return false;
        };
        let policy_ok = page_gen == self.policy_gen
            && node_status.status_fresh == Some(true)
            && node_status.applied_current == Some(true)
            && node_status.conformance == super::NodeConformance::Conforms;
        if !policy_ok {
            return false;
        }
        let policy_received = inventory
            .and_then(|inv| inv.policy_received_at.as_deref())
            .or(node_status.policy_received_at.as_deref());
        let parse_ts = |s: &str| s.parse::<jiff::Timestamp>().ok();
        let timestamps_ok = match (
            parse_ts(&status.observed_at),
            parse_ts(&status.stale_after),
            policy_received.and_then(parse_ts),
        ) {
            (Some(observed_at), Some(stale_after), Some(received_at)) => {
                let window = stale_after.duration_since(observed_at);
                window > jiff::SignedDuration::ZERO
                    && stale_after > self.eval_now
                    && self.eval_now.max(observed_at).duration_since(received_at) < window
            }
            _ => false,
        };
        let enforced_ok = node_status
            .enforced
            .as_ref()
            .is_some_and(|e| e.allowed_environment_references.contains(&self.env_ref));
        let sched_status = worker.scheduling_status.as_deref();
        let bad_sched = matches!(sched_status, Some("draining" | "unavailable" | "unknown"));
        let inventory_ok = !inventory.is_some_and(|inv| inv.status != "complete");
        let base_ok =
            worker.role == NodeRole::Worker && state_ok && !has_drain(worker) && inventory_ok;
        if !base_ok
            || worker.read_state_error.is_some()
            || bad_sched
            || !timestamps_ok
            || !enforced_ok
        {
            return false;
        }
        let (spec, guest) = (self.env_spec, format!("linux/{}", self.env_spec.0));
        let normalize_rt =
            |s: &str| RuntimeKind::parse(s).map_or_else(|_| s.to_string(), |k| k.as_str().into());
        let has_runtime = |inst: &AdminNodeRuntimeInstallation| {
            let same_rt = normalize_rt(&inst.runtime) == normalize_rt(&spec.1)
                && inst.runtime_version == spec.2;
            same_rt && inst.guests.contains(&guest)
        };
        worker
            .runtime_installations
            .as_ref()
            .is_none_or(|list| list.iter().any(has_runtime))
    }
    pub(super) fn can_place(&self, worker: &AdminNodeResponse) -> bool {
        let sched_status = worker.scheduling_status.as_deref();
        let sched_ok = match worker.managed_by {
            NodeManagedBy::Space => sched_status == Some("ready"),
            NodeManagedBy::Kubernetes => matches!(sched_status, None | Some("ready" | "warming")),
        };
        let (max_slots, leased) = (worker.network_slots.max_slots, worker.network_slots.leased);
        let full = max_slots == Some(0) || max_slots.zip(leased).is_some_and(|(m, l)| l >= m);
        self.allows(worker) && sched_ok && !full
    }
    fn ensure_node(&self, id: Uuid, stage: &str) -> Res {
        let ok = self
            .workers
            .iter()
            .any(|w| w.id.as_uuid() == id && self.allows(w));
        ensure_drill!(ok, "{stage} worker {id} isn't ready for {}", self.env_ref);
        Ok(())
    }
    fn k8s_peers(&self, origin: &AdminNodeResponse) -> usize {
        let node_group = |n: &AdminNodeResponse| n.node_group_id.or(self.default_group);
        let is_peer = |peer: &&AdminNodeResponse| {
            let distinct_host =
                origin.k8s_node_name.is_none() || peer.k8s_node_name != origin.k8s_node_name;
            let uncordoned_k8s =
                peer.managed_by == NodeManagedBy::Kubernetes && peer.cordoned == Some(false);
            peer.id != origin.id
                && uncordoned_k8s
                && node_group(peer) == node_group(origin)
                && distinct_host
                && self.can_place(peer)
        };
        self.workers.iter().filter(is_peer).count()
    }
    pub(super) fn dry_summary(&self) -> (usize, bool, Option<String>, bool) {
        let in_org = |w: &&AdminNodeResponse| {
            self.target_group
                .is_none_or(|g| w.node_group_id.or(self.default_group) == Some(g))
        };
        let workers: Vec<_> = self.workers.iter().filter(in_org).collect();
        let is_k8s = |w: &AdminNodeResponse| w.managed_by == NodeManagedBy::Kubernetes;
        let is_eligible = |w: &&&AdminNodeResponse| {
            (!is_k8s(w) || w.cordoned == Some(false)) && self.can_place(w)
        };
        let eligible: Vec<_> = workers
            .iter()
            .copied()
            .filter(|w| is_eligible(&w))
            .collect();
        let (count, has_direct) = (eligible.len(), eligible.iter().any(|w| !is_k8s(w)));
        if !workers.is_empty() && !workers.iter().any(|w| is_k8s(w)) {
            let msg =
                "Direct substrate workers do not support node cordon; cross-node step skipped";
            return (count, false, Some(msg.into()), has_direct);
        }
        let cross_ok = eligible.iter().any(|w| is_k8s(w) && self.k8s_peers(w) > 0);
        let group_msg = "no two uncordoned workers share a node group on distinct nodes".into();
        let few_msg = format!("only {count} uncordoned worker(s)");
        let skip = (!cross_ok).then_some(if count < 2 { few_msg } else { group_msg });
        (count, cross_ok, skip, has_direct)
    }
    fn cross_node_plan(&self, origin_id: Uuid) -> Res<Result<bool, &'static str>> {
        let Some(origin) = self.workers.iter().find(|w| w.id.as_uuid() == origin_id) else {
            return Err(CliError::Decode(format!("worker {origin_id} missing")));
        };
        if origin.managed_by != NodeManagedBy::Kubernetes {
            return Ok(Err("Direct substrate does not support node cordon"));
        }
        let Some(cordoned) = origin.cordoned else {
            return fail(format!("missing Kubernetes cordon state for {origin_id}"));
        };
        let dry = !has_drain(origin) || cordoned;
        ensure_drill!(dry, "{origin_id} draining while uncordoned");
        let msg = "no other ready uncordoned worker in same node group";
        Ok((self.k8s_peers(origin) > 0).then_some(!cordoned).ok_or(msg))
    }
}
fn render_drill_report(r: &DrillReport) -> String {
    let (co, cp) = (r.cleanup_only, r.cleared_pending);
    let fl = (co, cp, r.dry_run, r.cross_node_verified);
    let h = match fl {
        (true, true, _, _) => "Runtime upgrade drill: CLEANUP COMPLETE (cleared pending state)",
        (true, false, _, _) => "Runtime upgrade drill: CLEANUP COMPLETE",
        (false, _, true, _) => "Runtime upgrade drill: DRY RUN",
        (false, _, false, true) => "Runtime upgrade drill: PASSED (cross-node S3 restore verified)",
        (false, _, false, false) => "Runtime upgrade drill: PASSED (same-node only)",
    };
    let env_s = short_ref(&r.environment_ref);
    let mut ls = vec![
        h.into(),
        format!("Cluster: {} ({})", r.cluster_name, r.cluster_id),
        format!("State file: {}", r.state_file),
        format!("Target environment: {env_s}"),
        format!("Drill template: {}", r.drill_template),
        format!("Eligible workers: {}", r.eligible_worker_count),
    ];
    let mut kv = |k, v: Option<String>| ls.extend(v.map(|x| format!("{k}: {x}")));
    kv("Probe sandbox", r.sandbox_id.clone());
    kv("Guest kernel", r.guest_kernel.clone());
    let snap = r
        .snapshot_id
        .as_ref()
        .zip(r.snapshot_storage_location.as_ref());
    kv("Snapshot", snap.map(|(s, l)| format!("{s} ({l})")));
    let pl = r.origin_worker_node_id.zip(r.destination_worker_node_id);
    kv("Restore placement", pl.map(|(o, d)| format!("{o} -> {d}")));
    kv("Cross-node note", r.cross_node_skip_reason.clone());
    ls.join("\n")
}
