//! Local per-cluster `0600` rollback state file (`GET /admin/api/v1/cluster`
//! fenced against cross-cluster port-forward reuse).

use std::{
    collections::BTreeMap,
    ffi::{OsStr, OsString},
    fmt, io,
    path::{Component, Path, PathBuf},
};

use pplx_space_execution_spec::EnvironmentReference;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use uuid::Uuid;

use super::{rebuild::RebuildState, records::*};

pub(super) const STATE_SCHEMA_VERSION: u32 = 1;

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub(super) struct ClusterIdentity {
    pub(super) id: Uuid,
    pub(super) name: String,
}

impl ClusterIdentity {
    pub(super) fn mismatch(
        &self,
        path: &Path,
        recorded_id: Uuid,
        recorded_name: Option<String>,
    ) -> StateFileError {
        StateFileError::ClusterMismatch {
            path: path.to_path_buf(),
            recorded_id,
            recorded_name,
            live_id: self.id,
            live_name: self.name.clone(),
        }
    }
}

/// Desired-policy state of an environment in `GET /admin/api/v1/runtime-environments`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum PolicyEnvironmentState {
    Allowed,
    Deprecated,
    Blocked,
}

impl PolicyEnvironmentState {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Allowed => "allowed",
            Self::Deprecated => "deprecated",
            Self::Blocked => "blocked",
        }
    }

    pub(crate) const fn executes(self) -> bool {
        matches!(self, Self::Allowed | Self::Deprecated)
    }
}

impl fmt::Display for PolicyEnvironmentState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// One environment's saved pre-upgrade policy entry.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SavedEnvironmentPolicy {
    pub(super) environment_ref: EnvironmentReference,
    pub(super) state: PolicyEnvironmentState,
    #[serde(default)]
    pub(super) memory_retired: bool,
}

/// Pre-upgrade cluster runtime policy snapshot saved for rollback.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SavedPolicySnapshot {
    pub(super) generation: u64,
    pub(super) default_environment_ref: Option<EnvironmentReference>,
    pub(super) legacy_unbound_allowed: Option<bool>,
    pub(super) environments: Vec<SavedEnvironmentPolicy>,
}

/// Persisted per-cluster rollback state.
///
/// `deny_unknown_fields` stops an older `space-admin-cli` binary from silently
/// dropping rollback entries added by a newer slice during a load-modify-save
/// cycle.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct UpgradeState {
    pub(super) schema_version: u32,
    pub(super) cluster_id: Uuid,
    pub(super) cluster_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) target_environment: Option<EnvironmentReference>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) baseline_policy: Option<SavedPolicySnapshot>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) campaign_ids: Vec<Uuid>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) saved_warm_pools: Vec<SavedWarmPoolConfig>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) created_warm_pool_ids: Vec<Uuid>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) rollback_inferred_pool_ids: Vec<Uuid>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) saved_warm_pool_policies: Vec<SavedWarmPoolPolicy>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) saved_template_tags: Vec<SavedTemplateTag>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) temporary_template_tags: Vec<SavedTemplateTag>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(super) warm_pool_snapshot_captured: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) saved_autoscaler_warm_pools: Vec<SavedWarmPoolConfig>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) fenced_pool_shapes: Vec<FencedPoolShape>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) clamped_warm_pool_policies: Vec<SavedWarmPoolPolicy>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) rebuilt_release_ids: Vec<Uuid>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) drill_release_ids: Vec<Uuid>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(super) release_environments: BTreeMap<Uuid, EnvironmentReference>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) pending_builds: Vec<PendingBuildJob>,
    #[serde(default, skip_serializing_if = "RebuildState::is_empty")]
    pub(super) rebuild: RebuildState,
    #[serde(default, skip_serializing_if = "super::drill::DrillState::is_empty")]
    pub(super) drill: super::drill::DrillState,
}

impl UpgradeState {
    pub(super) fn new(cluster: &ClusterIdentity) -> Self {
        Self {
            schema_version: STATE_SCHEMA_VERSION,
            cluster_id: cluster.id,
            cluster_name: cluster.name.clone(),
            target_environment: None,
            baseline_policy: None,
            campaign_ids: Vec::new(),
            saved_warm_pools: Vec::new(),
            created_warm_pool_ids: Vec::new(),
            rollback_inferred_pool_ids: Vec::new(),
            saved_warm_pool_policies: Vec::new(),
            saved_template_tags: Vec::new(),
            temporary_template_tags: Vec::new(),
            warm_pool_snapshot_captured: false,
            saved_autoscaler_warm_pools: Vec::new(),
            fenced_pool_shapes: Vec::new(),
            clamped_warm_pool_policies: Vec::new(),
            rebuilt_release_ids: Vec::new(),
            drill_release_ids: Vec::new(),
            release_environments: BTreeMap::new(),
            pending_builds: Vec::new(),
            rebuild: RebuildState::default(),
            drill: super::drill::DrillState::default(),
        }
    }

    /// Bind this rollback state to `target`. Idempotent when already bound to
    /// `target`; refuses a different target until the operator resets the file.
    pub(super) fn bind_target(
        &mut self,
        path: &Path,
        custom_path: bool,
        target: EnvironmentReference,
    ) -> Result<bool, StateFileError> {
        match self.target_environment {
            None => {
                self.target_environment = Some(target);
                Ok(true)
            }
            Some(existing) if existing == target => Ok(false),
            Some(recorded) => Err(StateFileError::TargetMismatch {
                path: path.to_path_buf(),
                custom_path,
                recorded,
                requested: target,
            }),
        }
    }

    /// Save the pre-upgrade baseline policy once. Later captures keep the
    /// original snapshot so re-running a step mid-upgrade cannot overwrite the
    /// pre-upgrade baseline.
    pub(super) fn capture_baseline_policy(&mut self, snapshot: SavedPolicySnapshot) -> bool {
        if self.baseline_policy.is_some() {
            return false;
        }
        self.baseline_policy = Some(snapshot);
        true
    }
}

#[derive(Debug, Error)]
pub(crate) enum StateFileError {
    #[error(
        "could not determine local state directory (set XDG_STATE_HOME or HOME, or pass --state-file)"
    )]
    NoStateDirectory,
    #[error("invalid rollback state file path {path}: {reason}")]
    InvalidPath { path: PathBuf, reason: &'static str },
    #[error("rollback state file {path} is a {kind}; expected a regular file")]
    NotRegularFile { path: PathBuf, kind: &'static str },
    #[cfg(unix)]
    #[error("rollback state file {path} has permissions 0o{mode:03o}; expected 0600")]
    InsecurePermissions { path: PathBuf, mode: u32 },
    #[cfg(unix)]
    #[error("untrusted rollback state directory {path}: {reason}")]
    InsecureParent { path: PathBuf, reason: String },
    #[cfg(unix)]
    #[error("untrusted rollback state file {path}: owned by uid {uid}, expected {expected}")]
    InsecureFileOwner {
        path: PathBuf,
        uid: u32,
        expected: u32,
    },
    #[error(
        "rollback state file {path} belongs to cluster {recorded_id}{recorded_suffix}, not live cluster {live_id} ({live_name}); pass --state-file for another path or connect to the matching cluster",
        recorded_suffix = format_cluster_suffix(recorded_name.as_deref())
    )]
    ClusterMismatch {
        path: PathBuf,
        recorded_id: Uuid,
        recorded_name: Option<String>,
        live_id: Uuid,
        live_name: String,
    },
    #[error(
        "rollback state file {path} is bound to target environment {recorded}, not {requested}; inspect with `space-admin-cli runtime upgrade state{flag}` and run `space-admin-cli runtime upgrade state --reset{flag}` before starting another target",
        flag = format_state_file_flag(*custom_path, path)
    )]
    TargetMismatch {
        path: PathBuf,
        custom_path: bool,
        recorded: EnvironmentReference,
        requested: EnvironmentReference,
    },
    #[error(
        "rollback state file {path} has {count} pending build(s); run `space-admin-cli runtime upgrade build --settle-pending{flag}` or `--clear-pending{flag}` before resetting",
        flag = format_state_file_flag(*custom_path, path)
    )]
    PendingBuilds {
        path: PathBuf,
        custom_path: bool,
        count: usize,
    },
    #[error(
        "rollback state file {path} uses unsupported schema_version {version} (expected {STATE_SCHEMA_VERSION})"
    )]
    UnsupportedSchema { path: PathBuf, version: u64 },
    #[error("invalid rollback state file {path}: {reason}")]
    Malformed { path: PathBuf, reason: String },
    #[error(
        "rollback state file {0} has pending rebuild-templates recovery; re-run `rebuild-templates{1}` first"
    )]
    PendingRebuildRecovery(PathBuf, String),
    #[error("rollback state file {path} has uncleaned resources ({summary})")]
    ActiveCleanupPending { path: PathBuf, summary: String },
    #[error(
        "another runtime upgrade command holds the lock for rollback state file {path}; wait for it to finish before retrying"
    )]
    Locked { path: PathBuf },
    #[cfg(not(unix))]
    #[error("local rollback state files require Unix (0600 permissions, O_NOFOLLOW, and flock)")]
    UnsupportedPlatform,
    #[error("failed to {action} rollback state file {path}: {source}")]
    Io {
        path: PathBuf,
        action: &'static str,
        #[source]
        source: io::Error,
    },
}

fn format_cluster_suffix(name: Option<&str>) -> String {
    match name {
        Some(name) if !name.is_empty() => format!(" ({name})"),
        _ => String::new(),
    }
}

fn format_state_file_flag(custom_path: bool, path: &Path) -> String {
    if custom_path {
        format!(" --state-file {}", path.display())
    } else {
        String::new()
    }
}

fn io_err(path: &Path, action: &'static str) -> impl FnOnce(io::Error) -> StateFileError {
    let path = path.to_path_buf();
    move |source| StateFileError::Io {
        path,
        action,
        source,
    }
}

fn not_regular(path: &Path, kind: &'static str) -> StateFileError {
    StateFileError::NotRegularFile {
        path: path.to_path_buf(),
        kind,
    }
}

#[cfg(unix)]
fn nix_err(path: &Path, action: &'static str, err: nix::errno::Errno) -> StateFileError {
    io_err(path, action)(io::Error::from_raw_os_error(err as i32))
}

fn malformed_err(path: &Path, reason: impl Into<String>) -> StateFileError {
    StateFileError::Malformed {
        path: path.to_path_buf(),
        reason: reason.into(),
    }
}

pub(super) fn resolve_state_file_path(ovr: Option<&Path>, id: Uuid) -> StateResult<PathBuf> {
    let (xdg, home) = super::drill::state_env_roots();
    resolve_state_file_path_with(ovr, id, xdg.as_deref(), home.as_deref())
}

pub(super) fn resolve_state_file_path_with(
    override_path: Option<&Path>,
    cluster_id: Uuid,
    xdg_state_home: Option<&OsStr>,
    home: Option<&OsStr>,
) -> Result<PathBuf, StateFileError> {
    if let Some(path) = override_path {
        let name = validate_file_path(path)?;
        if super::drill::is_drill_marker((path, name, xdg_state_home, home)) {
            return Err(invalid_path(path, "reserved cluster drill marker"));
        }
        return Ok(path.to_path_buf());
    }
    // Per the XDG Base Directory Specification, relative paths in environment
    // variables are invalid and ignored.
    let abs_dir = |raw: Option<&OsStr>| {
        raw.filter(|value| !value.is_empty())
            .map(PathBuf::from)
            .filter(|path| path.is_absolute())
    };
    let base = abs_dir(xdg_state_home)
        .or_else(|| abs_dir(home).map(|dir| dir.join(".local/state")))
        .ok_or(StateFileError::NoStateDirectory)?;
    Ok(base
        .join("space-admin-cli/runtime-upgrade")
        .join(format!("{cluster_id}.json")))
}

type StateResult<T> = Result<T, StateFileError>;

fn invalid_path(path: &Path, reason: &'static str) -> StateFileError {
    StateFileError::InvalidPath {
        path: path.to_path_buf(),
        reason,
    }
}

pub(super) fn validate_file_path(path: &Path) -> StateResult<&OsStr> {
    let raw = path.as_os_str().as_encoded_bytes();
    if raw.is_empty() {
        return Err(invalid_path(path, "path must not be empty"));
    }
    if raw.ends_with(b"/") || raw.ends_with(b"\\") || raw.ends_with(b"/.") || raw.ends_with(b"\\.")
    {
        return Err(invalid_path(path, "path must name a file, not a directory"));
    }
    let Some(Component::Normal(name)) = path.components().next_back() else {
        return Err(invalid_path(path, "path must name a file, not a directory"));
    };
    let sfx = name.as_encoded_bytes().last_chunk::<5>();
    if sfx.is_some_and(|s| s.eq_ignore_ascii_case(b".lock")) {
        return Err(invalid_path(
            path,
            "path must not use the reserved .lock suffix",
        ));
    }
    Ok(name)
}

fn parent_dir_of(path: &Path) -> &Path {
    match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    }
}

fn lock_file_name(file_name: &OsStr) -> OsString {
    let mut lock_name = file_name.to_os_string();
    lock_name.push(".lock");
    lock_name
}

/// Exclusive interprocess `flock` guard serializing rollback-state mutations,
/// holding the validated directory descriptor that owns the lock.
pub(super) struct StateFileLock {
    #[cfg(unix)]
    parent_dir: std::fs::File,
    #[cfg(unix)]
    _lock: nix::fcntl::Flock<std::fs::File>,
}

/// Reader/writer for one cluster's local `0600` rollback state file.
pub(super) struct UpgradeStateStore {
    path: PathBuf,
    custom_path: bool,
    cluster: ClusterIdentity,
    pub(super) dry_run: bool,
    pub(super) held_lock: Option<StateFileLock>,
    pub(super) cluster_lock: Option<(PathBuf, StateFileLock, bool)>,
}

impl UpgradeStateStore {
    pub(super) fn new(
        override_path: Option<&Path>,
        cluster: ClusterIdentity,
        dry_run: bool,
    ) -> Result<Self, StateFileError> {
        let path = resolve_state_file_path(override_path, cluster.id)?;
        Ok(Self {
            path,
            custom_path: override_path.is_some(),
            cluster,
            dry_run,
            held_lock: None,
            cluster_lock: None,
        })
    }

    pub(super) fn path(&self) -> &Path {
        &self.path
    }

    pub(super) fn cluster(&self) -> &ClusterIdentity {
        &self.cluster
    }

    pub(super) fn is_custom_path(&self) -> bool {
        self.custom_path
    }

    /// Acquire the non-blocking exclusive lock across a `--capture` read/modify/write
    /// sequence. No-op under `--dry-run` so dry runs never touch disk.
    pub(super) fn lock_for_capture(&self) -> Result<Option<StateFileLock>, StateFileError> {
        let file_name = validate_file_path(&self.path)?;
        let _ = check_existing_entry(&self.path, file_name)?;
        if self.dry_run || self.held_lock.is_some() {
            return Ok(None);
        }
        acquire_state_lock(&self.path, file_name).map(Some)
    }

    pub(super) fn update(&self, f: impl FnOnce(&mut UpgradeState)) -> Result<(), StateFileError> {
        let lock = self.lock_for_capture()?;
        let mut st = self
            .load_with_lock(lock.as_ref())?
            .unwrap_or_else(|| UpgradeState::new(&self.cluster));
        f(&mut st);
        self.save(&st, lock.as_ref())
    }

    /// Load the rollback state file if it exists, enforcing regular-file,
    /// `0600`, cluster-ownership and schema invariants.
    pub(super) fn load(&self) -> Result<Option<UpgradeState>, StateFileError> {
        self.load_with_lock(None)
    }

    /// Load the rollback state file under an exclusive non-blocking lock when
    /// `!self.dry_run`, serializing `rollback` against concurrent writers.
    #[allow(dead_code)] // Consumed by the `runtime upgrade rollback` command handler.
    pub(super) fn load_locked(
        &self,
    ) -> Result<Option<(UpgradeState, Option<StateFileLock>)>, StateFileError> {
        let file_name = validate_file_path(&self.path)?;
        if self.dry_run {
            return Ok(self.load()?.map(|state| (state, None)));
        }
        if is_empty_for_reset(&self.path, file_name)? {
            return Ok(None);
        }
        let lock = acquire_state_lock(&self.path, file_name)?;
        Ok(self
            .load_with_lock(Some(&lock))?
            .map(|state| (state, Some(lock))))
    }

    pub(super) fn load_with_lock(
        &self,
        lock: Option<&StateFileLock>,
    ) -> Result<Option<UpgradeState>, StateFileError> {
        let file_name = validate_file_path(&self.path)?;
        let eff_lock = lock.or(self.held_lock.as_ref());
        let Some(raw) = read_existing_state_file(&self.path, file_name, eff_lock)? else {
            return Ok(None);
        };
        let value: serde_json::Value =
            serde_json::from_str(&raw).map_err(|err| malformed_err(&self.path, err.to_string()))?;
        let object = value
            .as_object()
            .ok_or_else(|| malformed_err(&self.path, "expected a JSON object"))?;

        // Check cluster ownership before schema version or field layout so a
        // state file from another cluster is always reported as a cross-cluster
        // mismatch, even across CLI versions.
        let recorded_id = object
            .get("cluster_id")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| malformed_err(&self.path, "missing string field `cluster_id`"))
            .and_then(|id| {
                Uuid::parse_str(id).map_err(|err| {
                    malformed_err(&self.path, format!("invalid `cluster_id`: {err}"))
                })
            })?;
        let recorded_name = object
            .get("cluster_name")
            .and_then(serde_json::Value::as_str)
            .map(str::to_string);
        if recorded_id != self.cluster.id {
            return Err(self
                .cluster
                .mismatch(&self.path, recorded_id, recorded_name));
        }

        let version = object
            .get("schema_version")
            .and_then(serde_json::Value::as_u64)
            .ok_or_else(|| malformed_err(&self.path, "missing integer field `schema_version`"))?;
        if version != u64::from(STATE_SCHEMA_VERSION) {
            return Err(StateFileError::UnsupportedSchema {
                path: self.path.clone(),
                version,
            });
        }

        let mut state: UpgradeState = serde_json::from_value(value)
            .map_err(|err| malformed_err(&self.path, err.to_string()))?;
        state.cluster_name.clone_from(&self.cluster.name);
        Ok(Some(state))
    }

    pub(super) fn save(
        &self,
        state: &UpgradeState,
        lock: Option<&StateFileLock>,
    ) -> Result<(), StateFileError> {
        if state.cluster_id != self.cluster.id {
            return Err(self.cluster.mismatch(
                &self.path,
                state.cluster_id,
                Some(state.cluster_name.clone()),
            ));
        }
        let file_name = validate_file_path(&self.path)?;
        if self.dry_run {
            let _ = self.load_with_lock(lock)?;
            return Ok(());
        }
        let owned_lock;
        let lock = match lock.or(self.held_lock.as_ref()) {
            Some(lock) => lock,
            None => {
                owned_lock = acquire_state_lock(&self.path, file_name)?;
                &owned_lock
            }
        };
        let _ = self.load_with_lock(Some(lock))?;
        let mut bytes = serde_json::to_vec_pretty(state)
            .map_err(|err| malformed_err(&self.path, err.to_string()))?;
        bytes.push(b'\n');
        write_state_file_atomic(&self.path, file_name, &bytes, lock)?;
        super::drill::sync_cluster_drill(self, state)
    }

    pub(super) fn reset(&self) -> Result<bool, StateFileError> {
        let file_name = validate_file_path(&self.path)?;
        let chk = |st: Option<&UpgradeState>| {
            let Some(s) = st else { return Ok(()) };
            s.ensure_no_active_drill(&self.path)?;
            let Some(h) = s.pending_rebuild_hint() else {
                return Ok(());
            };
            let f = format_state_file_flag(self.custom_path, &self.path);
            Err(StateFileError::PendingRebuildRecovery(
                self.path.clone(),
                format!("{h}{f}"),
            ))
        };
        if self.dry_run {
            let existing = self.load()?;
            chk(existing.as_ref())?;
            if let Some(state) = &existing
                && !state.pending_builds.is_empty()
            {
                return Err(StateFileError::PendingBuilds {
                    path: self.path.clone(),
                    custom_path: self.custom_path,
                    count: state.pending_builds.len(),
                });
            }
            return Ok(existing.is_some());
        }
        let _clk = super::drill::ensure_cluster_drill_clear(self)?;
        if is_empty_for_reset(&self.path, file_name)? {
            return Ok(false);
        }
        let mk_lock = || acquire_state_lock(&self.path, file_name);
        let owned = self.held_lock.is_none().then(mk_lock).transpose()?;
        let lock = self.held_lock.as_ref().or(owned.as_ref()).expect("lock");
        let existing = self.load_with_lock(Some(lock))?;
        chk(existing.as_ref())?;
        if let Some(state) = &existing
            && !state.pending_builds.is_empty()
        {
            return Err(StateFileError::PendingBuilds {
                path: self.path.clone(),
                custom_path: self.custom_path,
                count: state.pending_builds.len(),
            });
        }
        remove_state_file(&self.path, file_name, lock, existing.is_some())
    }
}

#[cfg(unix)]
fn check_parent_ancestors(parent: &Path) -> Result<(), StateFileError> {
    use std::os::unix::fs::MetadataExt as _;

    if std::fs::symlink_metadata(parent).is_ok_and(|m| m.file_type().is_symlink()) {
        return Err(not_regular(parent, "symlinked directory"));
    }
    for ancestor in parent.ancestors().skip(1) {
        if std::fs::symlink_metadata(ancestor)
            .is_ok_and(|m| m.file_type().is_symlink() && m.uid() != 0)
        {
            return Err(not_regular(ancestor, "symlinked directory"));
        }
    }
    Ok(())
}

#[cfg(unix)]
fn verify_trusted_dir_meta(meta: &std::fs::Metadata, dir: &Path) -> Result<(), StateFileError> {
    use std::os::unix::fs::MetadataExt as _;

    if !meta.is_dir() {
        return Err(not_regular(dir, "non-directory parent"));
    }
    let euid = nix::unistd::geteuid().as_raw();
    if meta.uid() != euid {
        return Err(StateFileError::InsecureParent {
            path: dir.to_path_buf(),
            reason: format!("owned by uid {}, expected {euid}", meta.uid()),
        });
    }
    let mode = meta.mode() & 0o7777;
    if mode & 0o022 != 0 {
        return Err(StateFileError::InsecureParent {
            path: dir.to_path_buf(),
            reason: format!("permissions 0o{mode:03o} allow group or world writes"),
        });
    }
    Ok(())
}

#[cfg(unix)]
fn probe_trusted_ancestor(parent: &Path) -> Result<(), StateFileError> {
    use std::os::unix::fs::MetadataExt as _;

    let mut probe = parent;
    loop {
        match std::fs::symlink_metadata(probe) {
            Ok(meta) => {
                let resolved = if meta.file_type().is_symlink() && meta.uid() == 0 {
                    std::fs::metadata(probe).map_err(io_err(probe, "stat parent directory"))?
                } else {
                    meta
                };
                return verify_trusted_dir_meta(&resolved, probe);
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                let next = parent_dir_of(probe);
                if next == probe {
                    return Ok(());
                }
                probe = next;
            }
            Err(err) => return Err(io_err(probe, "stat parent directory")(err)),
        }
    }
}

#[cfg(unix)]
fn sync_trusted_ancestors(parent: &Path) -> Result<(), StateFileError> {
    use nix::{fcntl::OFlag, sys::stat::Mode};
    use std::os::unix::fs::MetadataExt as _;

    let euid = nix::unistd::geteuid().as_raw();
    let flags = OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC;
    for ancestor in parent.ancestors().skip(1) {
        let Ok(meta) = std::fs::symlink_metadata(ancestor) else {
            break;
        };
        if !meta.is_dir() || meta.uid() != euid {
            break;
        }
        let fd = nix::fcntl::open(ancestor, flags, Mode::empty())
            .map_err(|err| nix_err(ancestor, "open parent directory", err))?;
        std::fs::File::from(fd)
            .sync_all()
            .map_err(io_err(ancestor, "sync parent directory"))?;
    }
    Ok(())
}

#[cfg(unix)]
fn open_trusted_parent(path: &Path, create: bool) -> Result<Option<std::fs::File>, StateFileError> {
    use nix::{errno::Errno, fcntl::OFlag, sys::stat::Mode};
    use std::os::unix::fs::DirBuilderExt as _;

    let parent = parent_dir_of(path);
    check_parent_ancestors(parent)?;
    if create {
        probe_trusted_ancestor(parent)?;
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(parent)
            .map_err(io_err(path, "create parent directory"))?;
    }

    let flags = OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC;
    let fd = match nix::fcntl::open(parent, flags, Mode::empty()) {
        Ok(fd) => fd,
        Err(Errno::ENOENT) if !create => return Ok(None),
        Err(Errno::ELOOP) => return Err(not_regular(parent, "symlinked directory")),
        Err(Errno::ENOTDIR) => return Err(not_regular(parent, "non-directory parent")),
        Err(err) => return Err(nix_err(parent, "open parent directory", err)),
    };
    let dir_file = std::fs::File::from(fd);
    let meta = dir_file
        .metadata()
        .map_err(io_err(parent, "fstat parent directory"))?;
    verify_trusted_dir_meta(&meta, parent)?;
    if create {
        sync_trusted_ancestors(parent)?;
    }
    Ok(Some(dir_file))
}

#[cfg(unix)]
fn stat_entry_in(
    parent_dir: &std::fs::File,
    name: &OsStr,
    display_path: &Path,
) -> Result<bool, StateFileError> {
    match nix::sys::stat::fstatat(parent_dir, name, nix::fcntl::AtFlags::AT_SYMLINK_NOFOLLOW) {
        Err(nix::errno::Errno::ENOENT) => Ok(false),
        Err(err) => Err(nix_err(display_path, "stat", err)),
        Ok(st) => match st.st_mode & nix::libc::S_IFMT {
            nix::libc::S_IFLNK => Err(not_regular(display_path, "symlink")),
            nix::libc::S_IFREG => Ok(true),
            _ => Err(not_regular(display_path, "non-regular file")),
        },
    }
}

#[cfg(unix)]
fn open_nofollow_in(
    parent_dir: &std::fs::File,
    name: &OsStr,
    display_path: &Path,
    flags: nix::fcntl::OFlag,
    mode: nix::sys::stat::Mode,
    action: &'static str,
) -> Result<Option<std::fs::File>, StateFileError> {
    use nix::{errno::Errno, fcntl::OFlag};
    let flags = flags | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC;
    match nix::fcntl::openat(parent_dir, name, flags, mode) {
        Ok(fd) => Ok(Some(std::fs::File::from(fd))),
        Err(Errno::ENOENT) if !flags.contains(OFlag::O_CREAT) => Ok(None),
        Err(Errno::ELOOP) => Err(not_regular(display_path, "symlink")),
        Err(err) => Err(nix_err(display_path, action, err)),
    }
}

#[cfg(unix)]
pub(super) fn check_existing_entry(path: &Path, file_name: &OsStr) -> Result<bool, StateFileError> {
    let Some(parent_dir) = open_trusted_parent(path, false)? else {
        probe_trusted_ancestor(parent_dir_of(path))?;
        return Ok(false);
    };
    stat_entry_in(&parent_dir, file_name, path)
}

#[cfg(not(unix))]
pub(super) fn check_existing_entry(_: &Path, _: &OsStr) -> StateResult<bool> {
    Err(StateFileError::UnsupportedPlatform)
}

/// Check `lock_name` before `file_name` inside the validated parent directory:
/// `--capture` creates and locks `<state>.lock` before writing `<state>`, so
/// seeing neither in that order linearizes cleanly before any later capture.
#[cfg(unix)]
fn is_empty_for_reset(path: &Path, file_name: &OsStr) -> Result<bool, StateFileError> {
    let Some(parent_dir) = open_trusted_parent(path, false)? else {
        return Ok(true);
    };
    let lock_name = lock_file_name(file_name);
    let lock_path = parent_dir_of(path).join(&lock_name);
    let lock_exists = stat_entry_in(&parent_dir, &lock_name, &lock_path)?;
    let state_exists = stat_entry_in(&parent_dir, file_name, path)?;
    Ok(!lock_exists && !state_exists)
}
#[cfg(not(unix))]
fn is_empty_for_reset(_: &Path, _: &OsStr) -> StateResult<bool> {
    Err(StateFileError::UnsupportedPlatform)
}

#[cfg(unix)]
fn verify_private_regular_file(
    file: &std::fs::File,
    path: &Path,
    repair_restrictive_umask: bool,
) -> Result<(), StateFileError> {
    use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};

    let meta = file.metadata().map_err(io_err(path, "fstat"))?;
    if !meta.is_file() {
        return Err(not_regular(path, "non-regular file"));
    }
    let euid = nix::unistd::geteuid().as_raw();
    if meta.uid() != euid {
        return Err(StateFileError::InsecureFileOwner {
            path: path.to_path_buf(),
            uid: meta.uid(),
            expected: euid,
        });
    }
    if meta.nlink() > 1 {
        return Err(not_regular(path, "hardlinked file"));
    }
    let mode = meta.mode() & 0o7777;
    if mode & 0o7077 != 0 || (!repair_restrictive_umask && mode != 0o600) {
        return Err(StateFileError::InsecurePermissions {
            path: path.to_path_buf(),
            mode,
        });
    }
    if mode != 0o600 {
        file.set_permissions(std::fs::Permissions::from_mode(0o600))
            .map_err(io_err(path, "chmod"))?;
    }
    Ok(())
}

#[cfg(unix)]
fn verify_locked_parent(lock: &StateFileLock, path: &Path) -> Result<(), StateFileError> {
    use std::os::unix::fs::MetadataExt as _;

    let parent = parent_dir_of(path);
    let Some(current) = open_trusted_parent(path, false)? else {
        return Err(StateFileError::InsecureParent {
            path: parent.to_path_buf(),
            reason: "directory was removed or replaced while lock was held".to_string(),
        });
    };
    let lock_meta = lock
        .parent_dir
        .metadata()
        .map_err(io_err(parent, "fstat locked directory"))?;
    let cur_meta = current
        .metadata()
        .map_err(io_err(parent, "fstat parent directory"))?;
    if (lock_meta.dev(), lock_meta.ino()) != (cur_meta.dev(), cur_meta.ino()) {
        return Err(StateFileError::InsecureParent {
            path: parent.to_path_buf(),
            reason: "directory changed while lock was held".to_string(),
        });
    }
    Ok(())
}

#[cfg(unix)]
pub(super) fn read_existing_state_file(
    path: &Path,
    file_name: &OsStr,
    lock: Option<&StateFileLock>,
) -> Result<Option<String>, StateFileError> {
    use std::io::Read as _;

    let owned_dir;
    let parent_dir = match lock {
        Some(lock) => {
            verify_locked_parent(lock, path)?;
            &lock.parent_dir
        }
        None => {
            let Some(dir) = open_trusted_parent(path, false)? else {
                return Ok(None);
            };
            owned_dir = dir;
            &owned_dir
        }
    };
    if !stat_entry_in(parent_dir, file_name, path)? {
        return Ok(None);
    }
    let Some(mut file) = open_nofollow_in(
        parent_dir,
        file_name,
        path,
        nix::fcntl::OFlag::O_RDONLY,
        nix::sys::stat::Mode::empty(),
        "open",
    )?
    else {
        return Ok(None);
    };
    verify_private_regular_file(&file, path, false)?;
    let mut raw = String::new();
    file.read_to_string(&mut raw)
        .map_err(io_err(path, "read"))?;
    Ok(Some(raw))
}
#[cfg(not(unix))]
pub(super) fn read_existing_state_file(
    _: &Path,
    _: &OsStr,
    _: Option<&StateFileLock>,
) -> StateResult<Option<String>> {
    Err(StateFileError::UnsupportedPlatform)
}

#[cfg(unix)]
pub(super) fn write_state_file_atomic(
    path: &Path,
    file_name: &OsStr,
    bytes: &[u8],
    lock: &StateFileLock,
) -> Result<(), StateFileError> {
    use std::{io::Write as _, os::unix::fs::PermissionsExt as _};

    verify_locked_parent(lock, path)?;
    pplx_space_atomic_file::write_at(
        &lock.parent_dir,
        file_name,
        ".runtime-upgrade-",
        pplx_space_atomic_file::Durability::Durable,
        |mut file| -> io::Result<()> {
            file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
            file.write_all(bytes)
        },
    )
    .map(|_| ())
    .map_err(|err| io_err(path, "write")(io::Error::other(err)))
}
#[cfg(not(unix))]
pub(super) fn write_state_file_atomic(
    _: &Path,
    _: &OsStr,
    _: &[u8],
    _: &StateFileLock,
) -> StateResult<()> {
    Err(StateFileError::UnsupportedPlatform)
}
fn acquire_state_lock(p: &Path, f: &OsStr) -> StateResult<StateFileLock> {
    acquire_state_lock_mode(p, f, false)
}

#[cfg(unix)]
pub(super) fn acquire_state_lock_mode(
    state_path: &Path,
    file_name: &OsStr,
    shared: bool,
) -> Result<StateFileLock, StateFileError> {
    use nix::{
        fcntl::{Flock, FlockArg, OFlag},
        sys::stat::Mode,
    };

    let parent_dir = open_trusted_parent(state_path, true)?.expect("create=true returns parent fd");
    let lock_name = lock_file_name(file_name);
    let lock_path = parent_dir_of(state_path).join(&lock_name);
    let _ = stat_entry_in(&parent_dir, &lock_name, &lock_path)?;
    let file = open_nofollow_in(
        &parent_dir,
        lock_name.as_os_str(),
        &lock_path,
        OFlag::O_RDWR | OFlag::O_CREAT,
        Mode::from_bits_truncate(0o600),
        "open lock",
    )?
    .expect("O_CREAT returns file");
    verify_private_regular_file(&file, &lock_path, true)?;

    let (ex, sh) = (
        FlockArg::LockExclusiveNonblock,
        FlockArg::LockSharedNonblock,
    );
    match Flock::lock(file, if shared { sh } else { ex }) {
        Ok(_lock) => Ok(StateFileLock { parent_dir, _lock }),
        Err((_, nix::errno::Errno::EWOULDBLOCK)) => Err(StateFileError::Locked {
            path: state_path.to_path_buf(),
        }),
        Err((_, err)) => Err(nix_err(&lock_path, "lock", err)),
    }
}
#[cfg(not(unix))]
pub(super) fn acquire_state_lock_mode(_: &Path, _: &OsStr, _: bool) -> StateResult<StateFileLock> {
    Err(StateFileError::UnsupportedPlatform)
}

#[cfg(unix)]
pub(super) fn remove_state_file(
    path: &Path,
    file_name: &OsStr,
    lock: &StateFileLock,
    existed: bool,
) -> Result<bool, StateFileError> {
    verify_locked_parent(lock, path)?;
    let removed = if existed {
        match nix::unistd::unlinkat(
            &lock.parent_dir,
            file_name,
            nix::unistd::UnlinkatFlags::NoRemoveDir,
        ) {
            Ok(()) => true,
            Err(nix::errno::Errno::ENOENT) => false,
            Err(err) => return Err(nix_err(path, "remove", err)),
        }
    } else {
        false
    };
    lock.parent_dir
        .sync_all()
        .map_err(io_err(path, "sync parent directory"))?;
    Ok(removed)
}
#[cfg(not(unix))]
pub(super) fn remove_state_file(
    _: &Path,
    _: &OsStr,
    _: &StateFileLock,
    _: bool,
) -> StateResult<bool> {
    Err(StateFileError::UnsupportedPlatform)
}
