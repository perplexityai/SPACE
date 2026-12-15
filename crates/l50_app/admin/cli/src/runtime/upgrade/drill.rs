//! Runtime upgrade drill state, cluster coordination locks, seed provisioning, and support helpers.

use std::{path::Path, path::PathBuf, time::Duration};

use super::records::{SavedWarmPoolPolicy, parse_duration_arg};
use super::state::{
    StateFileError, StateFileLock, UpgradeState, UpgradeStateStore, acquire_state_lock_mode,
    check_existing_entry, read_existing_state_file, remove_state_file,
    resolve_state_file_path_with, validate_file_path, write_state_file_atomic,
};
use super::{AdminClient, CliError, UpgradePolicy, decode, interpret_response, opt_env};
use pplx_space_admin_protocol::AdminNodeResponse;
use pplx_space_execution_spec::EnvironmentReference;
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

// Seed provisioning and support helpers are wired into the CLI subcommand in the follow-up drill PR.
#[allow(dead_code)]
mod seed;
#[cfg(test)]
mod seed_support_tests;
#[allow(dead_code)]
mod support;

pub(super) use seed::PendingDrillSeedBuild;
#[allow(unused_imports)]
use support::{drill_post, wait_op};

pub(super) type Res<T = ()> = Result<T, CliError>;
#[allow(dead_code)]
pub(super) fn fail<T>(msg: impl Into<String>) -> Res<T> {
    Err(CliError::Unsupported(msg.into()))
}
pub(super) fn jstr<'a>(v: &'a Value, k: &str) -> Option<&'a str> {
    v.get(k).and_then(Value::as_str)
}
#[allow(dead_code)]
pub(super) fn parse_op_ids(raw: &str, ctx: &str) -> Res<(String, String)> {
    let v: Value = decode(raw, ctx)?;
    let req = |k| {
        let s = jstr(&v, k).filter(|s| !s.is_empty());
        s.map(str::to_string)
            .ok_or_else(|| CliError::Decode(format!("{ctx} omitted {k}")))
    };
    Ok((req("sandbox_id")?, req("operation_id")?))
}

#[allow(dead_code)]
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

    #[allow(dead_code)]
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

#[allow(dead_code)]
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

#[allow(dead_code)]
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

#[allow(dead_code)]
pub(super) async fn sbx_act(ctx: &Ctx<'_>, sbx: &str, act: &str, dl: Option<Instant>) -> Res {
    let dl = dl.unwrap_or_else(|| Instant::now() + ctx.op_timeout());
    let idem = Uuid::now_v7().to_string();
    let sfx = format!("/sandboxes/{sbx}:{act}");
    let req = (sfx.as_str(), Some(idem.as_str()), None);
    let (st, body) = drill_post(ctx.client, req, Some(dl), &mut false).await?;
    let (_, op_id) = parse_op_ids(&interpret_response(st, &body)?, act)?;
    wait_op(ctx.client, &op_id, ctx.poll(), dl).await
}

#[allow(dead_code)]
pub(super) fn check_no_default_twin_shadow(t: &str, n: usize, p: &UpgradePolicy, e: EnvRef) -> Res {
    if n > 1 && p.default_environment_ref != Some(e) {
        let def = opt_env(p.default_environment_ref);
        return fail(format!(
            "template {t} has {n} environment twins while default is {def}"
        ));
    }
    Ok(())
}

#[allow(dead_code)]
pub(super) fn has_drain(n: &AdminNodeResponse) -> bool {
    n.drain_phase.is_some() || n.drain_engine.is_some()
}
