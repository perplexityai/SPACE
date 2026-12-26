//! Rolling btrfs snapshot scheduler.
//!
//! Manages per-sandbox snapshot timers. On each 1-minute tick, creates
//! tiered snapshots (1m, 10m, 1h) and prunes old ones according to
//! the retention policy. Also creates full (checkpoint) snapshots at
//! 10m, 1h, and 6h intervals.

use std::collections::HashMap;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::Mutex;

use crate::guest_filesystem_flush::{
    GuestSnapshotPreparationBudget, flush_guest_filesystems_via_spaced_host,
    prepare_guest_for_vm_snapshot_via_spaced_host,
};
use crate::node_state_sync::mark_sandbox_dirty;
use crate::runtime_reconciliation::{mark_quarantined_best_effort, observe_vm_state};
use crate::service::write_gate::{LockedWriter, Producer};
use crate::state::SandboxState;
use pplx_space_artifact_model::SandboxArtifactMetadata;
use pplx_space_events::{
    SandboxEventDetails, SandboxEventSource, SandboxEventType, emit_sandbox_event,
};
use pplx_space_execution_spec::{EmptyDiskSlots, RuntimeKind, SnapshotExecutionMetadata};
use pplx_space_node_mgr_client::proto::{
    CaptureVmStateRequest, PauseSandboxRequest, ResumeSandboxRequest, SyncGuestRequest,
};
use pplx_space_node_runtime_core::vm_state::VmState;
use pplx_space_sandbox_model::{SandboxId, SandboxQuarantineReasonCode};
use pplx_space_snapshot_model::{ArtifactKind, LocalArtifactId, SnapshotName};

const TICK_INTERVAL: Duration = Duration::from_secs(60);

fn lock_db(ctx: &CheckpointContext) -> Result<crate::db::ConnectionGuard<'_>, String> {
    ctx.db
        .lock()
        .map_err(|error| format!("database mutex poisoned: {error}"))
}

/// `do_checkpoint`'s admission to the node-local SQLite `sandboxes.state`:
/// `started` or `paused` to `checkpointing`, under the connection guard that
/// read the state. Guard refusals and a missing row render
/// `SandboxStateWriteNotApplied`, and a from-state refusal reports the state
/// found; this module's
/// errors are strings, so it cannot use the service's status mapping.
fn begin_checkpoint_state(db: &crate::db::Connection, sandbox_id: &str) -> Result<(), String> {
    use crate::db::{SandboxStateWriteNotApplied, StateWriteOutcome, StateWriteRefusal};
    let edge = &crate::db::edges::CHECKPOINT_BEGIN;
    let not_applied = match crate::db::update_state_from(db, sandbox_id, edge)
        .map_err(|error| format!("db error: {error}"))?
    {
        StateWriteOutcome::Applied { .. } => return Ok(()),
        StateWriteOutcome::Refused {
            found,
            refusal: StateWriteRefusal::FromState,
        } => {
            return Err(format!(
                "sandbox state write was superseded: sandbox is {found}"
            ));
        }
        StateWriteOutcome::Refused {
            refusal: StateWriteRefusal::Guard(guard),
            ..
        } => SandboxStateWriteNotApplied::Guard(guard),
        StateWriteOutcome::Missing => SandboxStateWriteNotApplied::Missing,
    };
    Err(not_applied.to_string())
}

pub(crate) fn write_file_atomic(
    path: impl AsRef<std::path::Path>,
    contents: &[u8],
) -> std::io::Result<()> {
    let path = path.as_ref();
    let parent = path.parent().ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "atomic write path has no parent",
        )
    })?;
    let mut temporary = tempfile::NamedTempFile::new_in(parent)?;
    temporary.write_all(contents)?;
    temporary.as_file().sync_all()?;
    temporary.persist(path).map_err(|error| error.error)?;
    sync_parent_dir(parent)?;
    Ok(())
}

fn sync_parent_dir(parent: &std::path::Path) -> std::io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        std::fs::File::open(parent)?.sync_all()?;
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = parent;
    }
    Ok(())
}

/// Write a sidecar `snapshot.json` next to snapshot data for recovery.
/// If the directory doesn't exist (e.g. disk snapshots managed by btrfs),
/// this is best-effort and failures are logged but not propagated.
fn write_snapshot_sidecar(
    snapshot_dir: &str,
    sandbox_id: &str,
    snapshot_name: &str,
    snapshot_type: &str,
    retention_tier: &str,
) {
    let meta = serde_json::json!({
        "sandbox_id": sandbox_id,
        "name": snapshot_name,
        "type": snapshot_type,
        "retention_tier": retention_tier,
        "timestamp": snapshot_timestamp(jiff::Timestamp::now()),
    });
    let path = format!("{snapshot_dir}/snapshot.json");
    if let Err(e) = std::fs::write(
        &path,
        serde_json::to_string_pretty(&meta).unwrap_or_default(),
    ) {
        tracing::warn!(
            sandbox_id,
            snapshot_name,
            path,
            error = %e,
            "failed to write scheduled snapshot sidecar"
        );
    }
}

/// The execution metadata a checkpoint records in its `runtime.json`,
/// scheduled or requested. It's built on the host that just took the
/// checkpoint, so this host's CPU is the checkpoint's capture CPU. It stays
/// in the local sidecar: an artifact backup builds its metadata from
/// `snapshot.json`, not `runtime.json`.
fn checkpoint_sidecar_execution_metadata(
    metadata: SandboxArtifactMetadata,
) -> Result<SnapshotExecutionMetadata, pplx_space_execution_spec::ExecutionMetadataError> {
    Ok(SnapshotExecutionMetadata::new(metadata.execution)?
        .with_cpu_budget(metadata.cpu_budget)
        .with_guest_memory(metadata.guest_memory)
        .with_empty_disk_slots(metadata.empty_disk_slots)
        .with_host_cpu(pplx_space_execution_spec::HostCpu::current().cloned()))
}

/// The sandbox's `metadata.json` under `cache_root`. The directory name is
/// the one the host layout gives the sandbox, so every spelling of its ID
/// names the file the layout names.
pub(crate) fn sandbox_metadata_path_in(cache_root: &Path, sandbox_id: &str) -> PathBuf {
    let layout_dir = pplx_space_host_layout::paths::sandbox_cache_dir(sandbox_id);
    let directory = Path::new(&layout_dir)
        .file_name()
        .unwrap_or(std::ffi::OsStr::new(sandbox_id));
    cache_root.join(directory).join("metadata.json")
}

/// Starts the error of a record that is not there, as against one that is there
/// and cannot be read.
const NO_RECORD: &str = "no metadata.json at ";

/// The empty disk slots the sandbox's record on this node holds. `Err` when
/// there is no record or it cannot be read; neither is a count of zero. Each
/// launch writes the record, so a sandbox without one has lost it.
pub(crate) fn recorded_empty_disk_slots(metadata_path: &Path) -> Result<EmptyDiskSlots, String> {
    let bytes = match std::fs::read(metadata_path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Err(format!("{NO_RECORD}{}", metadata_path.display()));
        }
        Err(error) => return Err(format!("read {}: {error}", metadata_path.display())),
    };
    serde_json::from_slice::<SandboxArtifactMetadata>(&bytes)
        .map(|metadata| metadata.empty_disk_slots)
        .map_err(|error| match count_no_node_can_have(&bytes) {
            Some(count) => format!("{NOT_A_COUNT}{count} in {}", metadata_path.display()),
            None => format!("parse {}: {error}", metadata_path.display()),
        })
}

/// Starts the error of a record whose count is over the limit or no number.
/// Neither the launch nor the jail stands in for such a record.
const NOT_A_COUNT: &str = "the record holds an empty disk slot count that no node can have: ";

fn count_no_node_can_have(record: &[u8]) -> Option<serde_json::Value> {
    let record: serde_json::Value = serde_json::from_slice(record).ok()?;
    let count = record.get("empty_disk_slots")?;
    let valid = count
        .as_u64()
        .is_some_and(|count| count <= u64::from(EmptyDiskSlots::MAX));
    (!valid).then(|| count.clone())
}

/// The way out of a capture that is refused over a missing record that the start
/// can do without. It reads no count, so it gives the node's setting. A draining node
/// refuses that start until its drain is cancelled.
const STOP_AND_START: &str = "a stop ends the VM and what is in its memory is lost, and the next start takes the slot count from this node's setting, so the sandbox can come back with fewer slots than it has now, and with none where the setting is 0; to go on, delete the sandbox, or, after cancelling any drain of its node, stop and start the sandbox to write the record again";

/// The way out where a stop can leave the sandbox unable to start: over a root
/// disk on the node, a start refuses a damaged record, and takes a missing one
/// for an execution that a saved environment does not match.
const DO_NOT_STOP: &str = "this refusal leaves the VM as it is; do not stop the sandbox, because a stop may leave it unable to start; copy out the data you need, or have an operator repair the record";

/// Why a capture of a sandbox whose stored launch count is no count is refused.
pub(crate) const UNREADABLE_LAUNCH_COUNT: &str =
    "the launch count in the database is not one this release can have written";

pub(crate) const WAY_OUT_OF_UNREADABLE_LAUNCH_COUNT: &str = "this refusal leaves the VM as it is; a stop and start records the count of the new VM and loses what is in memory, or delete the sandbox";

/// What to tell of a capture refused because the slots cannot be counted, from
/// the error of the read of the record and the sandbox's saved execution.
pub(crate) fn way_out_of_refused_capture(
    error: &str,
    sandbox: &crate::db::SandboxRow,
) -> &'static str {
    let names_an_environment = sandbox
        .execution_metadata
        .as_ref()
        .is_some_and(|saved| saved.environment().is_some());
    if error.starts_with(NO_RECORD) && !names_an_environment {
        STOP_AND_START
    } else {
        DO_NOT_STOP
    }
}

/// The jail root of the sandbox's Firecracker VM. A test with a cache root of
/// its own keeps the jails beneath that root.
fn sandbox_jail_root_in(cache_root: &Path, sandbox_id: &str) -> PathBuf {
    #[cfg(test)]
    if cache_root != Path::new(pplx_space_host_layout::paths::SANDBOX_CACHE_DIR) {
        return cache_root.join("jails").join(sandbox_id);
    }
    #[cfg(not(test))]
    let _ = cache_root;
    pplx_space_host_layout::paths::jail_root(sandbox_id)
}

/// Why the jail of a VM gave no list of its slot files.
#[derive(Debug, thiserror::Error)]
enum UnseenJail {
    #[error("no jail at {}", .0.display())]
    Absent(PathBuf),
    #[error("{0}")]
    LookFailed(String),
}

/// The capture that asks for the count.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum SlotCountUse {
    Checkpoint,
    /// A suspend, a donor clone or a template's base snapshot.
    OtherCapture,
}

/// The names of the empty disk slot files in the jail at `jail_root`. A jail
/// that is not there was not looked at: a VM that is gone is no VM without
/// slots.
fn empty_disk_slot_files(jail_root: &Path) -> Result<Vec<String>, UnseenJail> {
    let present = |path: &Path| match std::fs::symlink_metadata(path) {
        Ok(found) => Ok(Some(found)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(UnseenJail::LookFailed(format!(
            "look at {}: {error}",
            path.display()
        ))),
    };
    if !present(jail_root)?.is_some_and(|found| found.is_dir()) {
        return Err(UnseenJail::Absent(jail_root.to_path_buf()));
    }
    let mut files = Vec::new();
    for slot in EmptyDiskSlots::new(EmptyDiskSlots::MAX)
        .into_iter()
        .flat_map(EmptyDiskSlots::slots)
    {
        let name = slot.file_name();
        if present(&jail_root.join(&name))?.is_some() {
            files.push(name);
        }
    }
    Ok(files)
}

/// The empty disk slots the sandbox has, from `recorded`, the read of its
/// record. A record that cannot be read is not a count of zero: the count is
/// then the one its VM was `launched` with, or what the jail of the VM shows.
/// Slot files of a VM with no count are returned, by name, for the caller to
/// refuse with. A jail that gave no list of them refuses where no launch
/// recorded a count. Not asked where [`SandboxConfig::no_empty_disk_slots`].
///
/// [`SandboxConfig::no_empty_disk_slots`]: crate::config::SandboxConfig::no_empty_disk_slots
pub(crate) fn empty_disk_slots_of_sandbox(
    recorded: Result<EmptyDiskSlots, String>,
    launched: Option<EmptyDiskSlots>,
    sandbox: &crate::db::SandboxRow,
    cache_root: &Path,
    use_of_count: SlotCountUse,
    node_gives_slots: bool,
) -> Result<EmptyDiskSlots, String> {
    recorded.or_else(|error| {
        // Only a Firecracker guest boots with slots. An unknown runtime is
        // taken as that one.
        let other_runtime = sandbox
            .execution_metadata
            .as_ref()
            .is_some_and(|saved| saved.runtime().kind != RuntimeKind::Firecracker);
        if other_runtime {
            return Ok(EmptyDiskSlots::default());
        }
        if error.starts_with(NOT_A_COUNT) {
            return Err(error);
        }
        if let Some(slots) = launched.filter(|slots| !slots.is_zero()) {
            return Ok(slots);
        }
        match empty_disk_slot_files(&sandbox_jail_root_in(cache_root, &sandbox.id)) {
            Ok(files) if files.is_empty() => Ok(EmptyDiskSlots::default()),
            Ok(files) => Err(format!(
                "{error}; the jail of its VM holds {}",
                files.join(", ")
            )),
            Err(unseen) => match launched {
                Some(none) => Ok(none),
                None if !node_gives_slots => {
                    tracing::warn!(
                        sandbox_id = %sandbox.id,
                        %error,
                        %unseen,
                        "no launch count and no look into the jail; saving as without empty disk slots, as this node gives none"
                    );
                    Ok(EmptyDiskSlots::default())
                }
                None => {
                    if use_of_count == SlotCountUse::Checkpoint
                        && matches!(unseen, UnseenJail::LookFailed(_))
                    {
                        crate::metrics::sandbox::worker::sandbox_checkpoint_refused_jail_unread();
                    }
                    Err(format!(
                        "{error}; {unseen}; no launch recorded the count of its VM"
                    ))
                }
            },
        }
    })
}

/// A checkpoint's `runtime.json` was not written. Holds the empty disk slots
/// of the sandbox's record when the record was read at that time, and `None`
/// when it was not.
struct SidecarNotWritten(Option<EmptyDiskSlots>);

/// Write the checkpoint's `runtime.json` from the sandbox's record at
/// `sandbox_metadata_path`. `Ok` only when the file is on disk. Every failure
/// is logged and returned for the caller to decide: a checkpoint of a VM
/// without empty disk slots is complete without the file, one of a VM with
/// slots is not.
fn write_snapshot_execution_sidecar(
    snapshot_dir: &str,
    sandbox_metadata_path: &Path,
    sandbox_id: &str,
    snapshot_name: &str,
) -> Result<(), SidecarNotWritten> {
    let sandbox_metadata_path = sandbox_metadata_path.display().to_string();
    let bytes = match std::fs::read(&sandbox_metadata_path) {
        Ok(bytes) => bytes,
        Err(error) => {
            tracing::warn!(
                sandbox_id,
                snapshot_name,
                path = sandbox_metadata_path,
                %error,
                "failed to read sandbox execution metadata for scheduled snapshot"
            );
            return Err(SidecarNotWritten(None));
        }
    };
    let metadata = match serde_json::from_slice::<SandboxArtifactMetadata>(&bytes) {
        Ok(metadata) => metadata,
        Err(error) => {
            tracing::warn!(
                sandbox_id,
                snapshot_name,
                path = sandbox_metadata_path,
                %error,
                "failed to parse sandbox execution metadata for scheduled snapshot"
            );
            return Err(SidecarNotWritten(None));
        }
    };
    let not_written = SidecarNotWritten(Some(metadata.empty_disk_slots));
    let execution = match checkpoint_sidecar_execution_metadata(metadata) {
        Ok(execution) => execution,
        Err(error) => {
            tracing::warn!(
                sandbox_id,
                snapshot_name,
                %error,
                "sandbox execution metadata is not valid for scheduled snapshot"
            );
            return Err(not_written);
        }
    };
    let path = format!("{snapshot_dir}/runtime.json");
    let contents = match serde_json::to_vec_pretty(&execution) {
        Ok(contents) => contents,
        Err(error) => {
            tracing::warn!(
                sandbox_id,
                snapshot_name,
                %error,
                "failed to serialize scheduled snapshot execution metadata"
            );
            return Err(not_written);
        }
    };
    if let Err(error) = write_file_atomic(&path, &contents) {
        tracing::warn!(
            sandbox_id,
            snapshot_name,
            path,
            %error,
            "failed to write scheduled snapshot execution metadata"
        );
        return Err(not_written);
    }
    Ok(())
}

const CACHE_DIR: &str = pplx_space_host_layout::paths::SANDBOX_CACHE_DIR;

struct SandboxSnapshotState {
    tick_count: u64,
    pending_checkpoint: Option<CheckpointTier>,
    template: String,
    /// The unowned GC staging under the sandbox's `snapshots/` after its last
    /// complete retention pass (`retention::prune_and_capture`), or `None`
    /// before the first.
    unowned_staging: Option<usize>,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum CheckpointTier {
    TenMinutes,
    OneHour,
    SixHours,
}

impl CheckpointTier {
    fn due(tick: u64) -> Option<Self> {
        if tick.is_multiple_of(360) {
            Some(Self::SixHours)
        } else if tick.is_multiple_of(60) {
            Some(Self::OneHour)
        } else if tick.is_multiple_of(10) {
            Some(Self::TenMinutes)
        } else {
            None
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::TenMinutes => "10m",
            Self::OneHour => "1h",
            Self::SixHours => "6h",
        }
    }
}

/// Shared context for checkpoint operations.
pub struct CheckpointContext {
    pub db: crate::db::SharedConnection,
    pub auto_lifecycle: crate::auto_lifecycle::AutoLifecycleCoordinator,
    pub health_lifecycle: crate::watchdog::HealthLifecycleEpochs,
    pub node_manager: crate::node_manager_transport::NodeManagerConnector,
    /// The artifact locks each capture takes, admitting it as a node-local
    /// artifact producer.
    pub(crate) write_gate: crate::service::write_gate::NodeWriteGate,
    /// This node's sandbox settings: a checkpoint needs the empty disk slots
    /// the node gives a sandbox.
    pub(crate) config: crate::config::SandboxConfig,
    /// The sandbox cache root: [`CACHE_DIR`], or a test's own root.
    pub(crate) cache_root: PathBuf,
}

#[cfg(test)]
impl CheckpointContext {
    /// A cache root that nothing creates, for a test whose checkpoints read
    /// and write no file.
    pub(crate) fn absent_cache_root() -> PathBuf {
        std::env::temp_dir().join(format!("space-sbx-mgr-test-{}", uuid::Uuid::now_v7()))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CheckpointCompletion {
    Complete,
    CompleteWithLifecycleError(String),
    /// Capture was skipped: no snapshot files were written, so callers must
    /// not publish an artifact for this run — a published row would point at
    /// files that do not exist and poison the next restore.
    SkippedNoCapture(&'static str),
}

impl CheckpointCompletion {
    pub fn into_lifecycle_result(self) -> Result<(), String> {
        match self {
            Self::Complete | Self::SkippedNoCapture(_) => Ok(()),
            Self::CompleteWithLifecycleError(reason) => Err(reason),
        }
    }

    /// When set, nothing was captured and no artifact may be published.
    pub fn skip_reason(&self) -> Option<&'static str> {
        match self {
            Self::SkippedNoCapture(reason) => Some(reason),
            Self::Complete | Self::CompleteWithLifecycleError(_) => None,
        }
    }
}

pub struct SnapshotScheduler {
    sandboxes: Arc<Mutex<HashMap<String, SandboxSnapshotState>>>,
    _task: tokio::task::JoinHandle<()>,
}

impl SnapshotScheduler {
    #[cfg(test)]
    pub fn new(ctx: Arc<CheckpointContext>) -> Self {
        Self::new_with_ownership(
            ctx,
            Arc::new(crate::service::drain::DrainState::default()),
            tokio_util::sync::CancellationToken::new(),
            &tokio_util::task::TaskTracker::new(),
        )
    }

    pub(crate) fn new_with_ownership(
        ctx: Arc<CheckpointContext>,
        drain_state: Arc<crate::service::drain::DrainState>,
        shutdown: tokio_util::sync::CancellationToken,
        tracker: &tokio_util::task::TaskTracker,
    ) -> Self {
        let sandboxes: Arc<Mutex<HashMap<String, SandboxSnapshotState>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let sched_sandboxes = sandboxes.clone();
        let sched_ctx = ctx.clone();
        let guard = crate::service::drain::CriticalTaskGuard::new(
            "snapshot scheduler",
            shutdown.clone(),
            shutdown.clone(),
            Arc::clone(&drain_state),
        );
        let task = tracker.spawn(async move {
            let _guard = guard;
            scheduler_loop(sched_sandboxes, sched_ctx, drain_state, shutdown).await;
        });
        Self {
            sandboxes,
            _task: task,
        }
    }

    pub async fn add_sandbox(&self, sandbox_id: String, template: String) {
        let mut map = self.sandboxes.lock().await;
        map.entry(sandbox_id).or_insert(SandboxSnapshotState {
            tick_count: 0,
            pending_checkpoint: None,
            template,
            unowned_staging: None,
        });
    }

    pub async fn remove_sandbox(&self, sandbox_id: &str) {
        let mut map = self.sandboxes.lock().await;
        map.remove(sandbox_id);
    }

    pub(crate) fn try_retirement<'a>(
        &'a self,
        sandbox_id: &str,
    ) -> Option<impl FnOnce() + use<'a>> {
        let mut sandboxes = self.sandboxes.try_lock().ok()?;
        let sandbox_id = sandbox_id.to_owned();
        Some(move || {
            sandboxes.remove(&sandbox_id);
        })
    }

    #[cfg(test)]
    pub async fn is_active(&self, sandbox_id: &str) -> bool {
        let map = self.sandboxes.lock().await;
        map.contains_key(sandbox_id)
    }
}

async fn scheduler_loop(
    sandboxes: Arc<Mutex<HashMap<String, SandboxSnapshotState>>>,
    ctx: Arc<CheckpointContext>,
    drain_state: Arc<crate::service::drain::DrainState>,
    shutdown: tokio_util::sync::CancellationToken,
) {
    let mut interval = tokio::time::interval(TICK_INTERVAL);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            biased;
            _ = shutdown.cancelled() => break,
            _ = interval.tick() => {},
        }

        // Snapshot current state to avoid holding the lock during RPCs
        let entries: Vec<(String, String)> = {
            let map = sandboxes.lock().await;
            map.iter()
                .map(|(id, s)| (id.clone(), s.template.clone()))
                .collect()
        };

        for (id, template) in entries {
            if shutdown.is_cancelled() {
                return;
            }
            let Ok(_writer) =
                crate::service::drain::acquire_state_writer(&drain_state, "ScheduledCheckpoint")
            else {
                // Dependency replacement may temporarily close admission;
                // leave work for the next tick without advancing its cadence.
                break;
            };
            let (mut ticked, mut unowned_staging) = (None, None);
            if let Err(e) = run_scheduled_tick(&sandboxes, &id, async |tick, checkpoint| {
                ticked = Some(tick);
                process_tick(&id, &template, tick, checkpoint, &ctx, &mut unowned_staging).await
            })
            .await
            {
                tracing::warn!(
                    sandbox_id = %id,
                    error = %e,
                    "snapshot scheduler tick failed"
                );
            }
            if let Some(tick) = ticked {
                retention::record_unowned_staging(&sandboxes, &id, tick, unowned_staging).await;
            }
        }
        retention::emit_unowned_staging_gauge(&sandboxes).await;
    }
}

async fn run_scheduled_tick(
    sandboxes: &Mutex<HashMap<String, SandboxSnapshotState>>,
    sandbox_id: &str,
    operation: impl AsyncFnOnce(u64, Option<CheckpointTier>) -> Result<CheckpointCompletion, String>,
) -> Result<(), String> {
    let (tick, checkpoint) = {
        let mut map = sandboxes.lock().await;
        let Some(state) = map.get_mut(sandbox_id) else {
            return Ok(());
        };
        state.tick_count += 1;
        // One pending capture coalesces missed due tiers without replaying the
        // disk cadence. A larger tier takes precedence when it becomes due.
        state.pending_checkpoint = state
            .pending_checkpoint
            .max(CheckpointTier::due(state.tick_count));
        (state.tick_count, state.pending_checkpoint)
    };
    let completion = operation(tick, checkpoint).await?;
    {
        // Discharge known completion before reporting a follow-up lifecycle
        // error. Never mutate a replacement stop/start registration: only this
        // single scheduler advances ticks, and a fresh registration starts at 0.
        let mut map = sandboxes.lock().await;
        if let Some(state) = map.get_mut(sandbox_id)
            && state.tick_count == tick
        {
            state.pending_checkpoint = None;
        }
    }
    completion.into_lifecycle_result()
}

async fn process_tick(
    sandbox_id: &str,
    _template: &str,
    tick: u64,
    checkpoint_tier: Option<CheckpointTier>,
    ctx: &CheckpointContext,
    unowned_staging: &mut Option<usize>,
) -> Result<CheckpointCompletion, String> {
    let mut node_client = ctx
        .node_manager
        .connect()
        .await
        .map_err(|e| e.to_string())?;

    let execution_fence: Option<pplx_space_node_mgr_client::proto::ExecutionFence> = {
        let db = lock_db(ctx)?;
        crate::db::read::sandbox_view(&db, sandbox_id)
            .node_execution_fence()
            .map_err(|error| error.to_string())?
            .map(Into::into)
    };

    // Helper: create btrfs disk snapshot + write sidecar
    async fn create_disk_snapshot(
        node_client: &mut pplx_space_node_mgr_client::NodeManagerGrpcClient,
        sandbox_id: &str,
        snap_name: &str,
        tier: &str,
        execution_fence: Option<pplx_space_node_mgr_client::proto::ExecutionFence>,
    ) -> Result<(), String> {
        node_client
            .create_btrfs_snapshot(
                pplx_space_node_mgr_client::proto::CreateBtrfsSnapshotRequest {
                    sandbox_id: sandbox_id.to_string(),
                    snapshot_name: snap_name.to_string(),
                    writable: false,
                    execution_fence,
                },
            )
            .await
            .map_err(|e| format!("{tier} snapshot: {e}"))?;
        // Note: no sidecar for disk snapshots — btrfs subvolumes are read-only.
        // Metadata (type, tier) is encoded in the name and parsed by node-manager.
        Ok(())
    }

    // Disk snapshots publish under the artifact lock so backup selection never
    // races their creation or their retention deletion; `prune_and_capture`
    // takes it for each, and between them, with it released, deletes the
    // pruned snapshots' staging and flushes the guest.
    //
    // Retention keeps a pinned, leased or unreadable snapshot and capture goes
    // on, so such snapshots can hold a tier above its `KEEP_*` count. This tick
    // may also add one snapshot per due tier above its retention count; the
    // next successful prune removes that surplus before creating more. A
    // failed prune, or unowned GC staging at `UNOWNED_STAGING_LIMIT`, fails the
    // tick before any capture, the full checkpoint included, so a failing
    // node-manager delete stops growth at a bound instead of adding a snapshot
    // and its staging every tick. Deletions from completed pages remain useful
    // progress on a retry.
    let ts = prune_and_capture(
        &mut node_client,
        ctx,
        sandbox_id,
        CACHE_DIR,
        tick,
        unowned_staging,
        async |node_client| {
            // This flush belongs to the disk-only snapshots below. A full
            // checkpoint scheduled later on the same tick performs its own
            // pre-memory preparation.
            flush_guest_filesystems_via_spaced_host(sandbox_id)
                .await
                .map_err(|error| error.to_string())?;
            node_client
                .sync_guest(SyncGuestRequest {
                    sandbox_id: sandbox_id.to_string(),
                })
                .await
                .map_err(|e| format!("host rootfs sync failed: {e}"))?;
            Ok(snapshot_timestamp(jiff::Timestamp::now()))
        },
        async |node_client, ts| {
            // Always create a 1m disk snapshot.
            let disk_1m_name = format!("d-1m-{ts}");
            create_disk_snapshot(
                node_client,
                sandbox_id,
                &disk_1m_name,
                "1m",
                execution_fence.clone(),
            )
            .await?;
            if let Err(error) =
                publish_named_artifact(ctx, sandbox_id, &disk_1m_name, ArtifactKind::Disk)
            {
                tracing::warn!(
                    sandbox_id,
                    snapshot_name = %disk_1m_name,
                    error = %error,
                    "created scheduled disk snapshot but failed to publish local artifact registry entry"
                );
            }

            // Every 5th tick: d-5m (filesystem state ~5 min ago).
            if tick.is_multiple_of(5) {
                let disk_5m_name = format!("d-5m-{ts}");
                create_disk_snapshot(
                    node_client,
                    sandbox_id,
                    &disk_5m_name,
                    "5m",
                    execution_fence.clone(),
                )
                .await?;
                if let Err(error) =
                    publish_named_artifact(ctx, sandbox_id, &disk_5m_name, ArtifactKind::Disk)
                {
                    tracing::warn!(
                        sandbox_id,
                        snapshot_name = %disk_5m_name,
                        error = %error,
                        "created scheduled disk snapshot but failed to publish local artifact registry entry"
                    );
                }
            }
            Ok(())
        },
    )
    .await?;

    if let Some(tier) = checkpoint_tier {
        let tier = tier.as_str();
        let name = format!("f-{tier}-{ts}");
        return do_scheduled_checkpoint(ctx, sandbox_id, &name)
            .await
            .map_err(|error| format!("scheduled {tier} checkpoint failed: {error}"));
    }

    Ok(CheckpointCompletion::Complete)
}

fn publish_named_artifact(
    ctx: &CheckpointContext,
    sandbox_id: &str,
    snapshot_name: &str,
    artifact_kind: ArtifactKind,
) -> Result<(), String> {
    let snapshot_name = SnapshotName::parse(snapshot_name.to_string())
        .map_err(|error| format!("generated scheduled snapshot name is invalid: {error}"))?;
    let local_artifact_id = LocalArtifactId::new();
    let local_path =
        pplx_space_host_layout::paths::sandbox_snapshot_dir(sandbox_id, snapshot_name.as_str());
    crate::local_artifacts::LocalArtifacts::new(ctx.db.clone())
        .publish_named_snapshot(
            sandbox_id,
            local_artifact_id,
            artifact_kind,
            &snapshot_name,
            &local_path,
        )
        .map_err(|error| format!("persist scheduled local artifact: {error}"))?;
    emit_sandbox_event(
        sandbox_id,
        SandboxEventType::LocalArtifactPublished,
        SandboxEventSource::SbxManager,
        SandboxEventDetails::default()
            .local_artifact_id(local_artifact_id.to_string())
            .artifact_kind(artifact_kind.as_str())
            .artifact_origin("snapshot")
            .snapshot_id(snapshot_name.to_string()),
    );
    Ok(())
}

async fn do_scheduled_checkpoint(
    ctx: &CheckpointContext,
    sandbox_id: &str,
    snapshot_name: &str,
) -> Result<CheckpointCompletion, String> {
    let (_wake_guard, _artifact_guard) = ctx
        .write_gate
        .lock_for_publication(
            sandbox_id,
            ArtifactKind::Full,
            LockedWriter::Producer(Producer::ScheduledCheckpoint),
        )
        .await
        .map_err(|refusal| refusal.to_string())?;
    let completion = do_checkpoint(ctx, sandbox_id, snapshot_name).await?;
    // A skipped capture wrote nothing: publishing would create a Ready
    // artifact row (and event) pointing at files that do not exist.
    if let Some(reason) = completion.skip_reason() {
        tracing::info!(
            sandbox_id,
            snapshot_name,
            reason,
            "scheduled checkpoint skipped; nothing published"
        );
        return Ok(completion);
    }
    publish_named_artifact(ctx, sandbox_id, snapshot_name, ArtifactKind::Full)?;
    Ok(completion)
}

fn restore_checkpoint_state_best_effort(
    ctx: &CheckpointContext,
    sandbox_id: &str,
    restore_state: SandboxState,
) {
    match lock_db(ctx).and_then(|db| {
        crate::db::restore_checkpoint_state(&db, sandbox_id, restore_state)
            .map_err(|error| error.to_string())
    }) {
        Ok(true) => {
            mark_sandbox_dirty(&ctx.db, sandbox_id);
            crate::usage_reports::sandbox_started(sandbox_id);
        }
        Ok(false) => tracing::warn!(
            sandbox_id,
            %restore_state,
            "checkpoint rollback state restoration was superseded"
        ),
        Err(error) => tracing::warn!(
            sandbox_id,
            %restore_state,
            %error,
            "failed to restore stable sandbox state after checkpoint failure"
        ),
    }
}

fn quarantine_checkpoint_resume_failure(ctx: &CheckpointContext, sandbox_id: &str, reason: &str) {
    mark_quarantined_best_effort(
        &ctx.db,
        sandbox_id,
        SandboxState::Checkpointing,
        SandboxQuarantineReasonCode::CheckpointResumeFailed,
        reason,
    );
}

fn finish_completed_checkpoint_after_resume_error(
    ctx: &CheckpointContext,
    sandbox_id: &str,
    reason: String,
    vm_state: Option<VmState>,
) -> Result<(), String> {
    let (stable_state, lifecycle_result) = match vm_state {
        Some(VmState::Running) => (SandboxState::Started, Ok(())),
        Some(VmState::Paused) => (SandboxState::Paused, Err(reason.clone())),
        _ => {
            quarantine_checkpoint_resume_failure(ctx, sandbox_id, &reason);
            return Err(reason);
        }
    };
    restore_checkpoint_state_best_effort(ctx, sandbox_id, stable_state);
    tracing::warn!(
        sandbox_id,
        observed_vm_state = %vm_state.map_or_else(|| "unknown".to_string(), |state| state.to_string()),
        %stable_state,
        error = %reason,
        "checkpoint resume response was lost; reconciled from Firecracker state"
    );
    lifecycle_result
}

/// How many times [`discard_incomplete_checkpoint`] asks node-manager to
/// delete the directory, and how long it waits between asks. Node-manager
/// refuses a delete with `Unavailable` while another operation on the
/// sandbox, such as the guest-network reconciler, holds its mutation claim,
/// which it does only briefly.
const INCOMPLETE_CHECKPOINT_DELETE_ATTEMPTS: usize = 3;
const INCOMPLETE_CHECKPOINT_DELETE_BACKOFF: Duration = Duration::from_millis(250);

/// Delete the snapshot directory a checkpoint created before its VM state
/// capture failed, returning `error` with any failure to delete appended. The
/// directory holds the disk but no VM state, so it restores nothing, yet the
/// listing still shows it, as incomplete, and with no row nothing removes it
/// while the sandbox runs: retention spares a manual checkpoint's name. Only
/// a directory this checkpoint created is deleted: a failed create may have
/// met an existing snapshot of the same name. A delete refused as
/// `Unavailable` is asked again, up to
/// [`INCOMPLETE_CHECKPOINT_DELETE_ATTEMPTS`] times; the caller has already
/// rolled the sandbox back, so the outcome changes nothing else.
async fn discard_incomplete_checkpoint(
    node_client: &mut pplx_space_node_mgr_client::NodeManagerGrpcClient,
    sandbox_id: &str,
    snapshot_name: &str,
    error: String,
) -> String {
    let mut attempt = 1;
    let status = loop {
        match node_client
            .delete_btrfs_snapshot(
                pplx_space_node_mgr_client::proto::DeleteBtrfsSnapshotRequest {
                    sandbox_id: sandbox_id.to_string(),
                    snapshot_name: snapshot_name.to_string(),
                },
            )
            .await
        {
            Ok(_) => return error,
            Err(status) if status.code() == tonic::Code::NotFound => return error,
            Err(status)
                if status.code() == tonic::Code::Unavailable
                    && attempt < INCOMPLETE_CHECKPOINT_DELETE_ATTEMPTS =>
            {
                attempt += 1;
                tokio::time::sleep(INCOMPLETE_CHECKPOINT_DELETE_BACKOFF).await;
            }
            Err(status) => break status,
        }
    };
    tracing::warn!(
        sandbox_id,
        snapshot_name,
        attempt,
        error = %status,
        "failed to delete an incomplete checkpoint's snapshot directory"
    );
    format!("{error}; delete the incomplete checkpoint {snapshot_name}: {status}")
}

async fn rollback_checkpoint_failure(
    ctx: &CheckpointContext,
    node_client: &mut pplx_space_node_mgr_client::NodeManagerGrpcClient,
    sandbox_id: &str,
    execution_fence: Option<pplx_space_node_mgr_client::proto::ExecutionFence>,
    previous_state: SandboxState,
    checkpoint_error: String,
) -> String {
    if previous_state == SandboxState::Paused {
        restore_checkpoint_state_best_effort(ctx, sandbox_id, SandboxState::Paused);
        return checkpoint_error;
    }
    let sandbox_id_typed = match sandbox_id.parse::<SandboxId>() {
        Ok(sandbox_id) => sandbox_id,
        Err(error) => return format!("{checkpoint_error}; invalid sandbox ID: {error}"),
    };

    let mut resume_result = node_client
        .resume_sandbox(ResumeSandboxRequest {
            execution_fence,
            sandbox_id: sandbox_id.to_string(),
        })
        .await
        .map(|_| ())
        .map_err(|error| error.to_string());
    let observation = if resume_result.is_err() {
        let observation = observe_vm_state(
            &sandbox_id_typed,
            "checkpoint rollback resume reconciliation",
            &ctx.node_manager,
        )
        .await;
        if let Some(probe_error) = observation.unobservable_reason()
            && let Err(resume_error) = &mut resume_result
        {
            resume_error.push_str("; ");
            resume_error.push_str(probe_error);
        }
        Some(observation)
    } else {
        None
    };
    let error = finish_checkpoint_rollback(
        ctx,
        sandbox_id,
        previous_state,
        checkpoint_error,
        resume_result,
        observation.as_ref().and_then(|value| value.state()),
    );
    resume_checkpoint_observation(ctx, sandbox_id).await;
    error
}

/// Successful capture, failed capture and an ambiguous resume all converge on
/// the reconciled lifecycle state. Never reconnect into a still-paused VM.
async fn resume_checkpoint_observation(ctx: &CheckpointContext, sandbox_id: &str) {
    let running = lock_db(ctx).is_ok_and(|db| {
        crate::db::read::sandbox(&db, sandbox_id)
            .is_ok_and(|row| row.is_some_and(|row| row.state.is_unowned(SandboxState::Started)))
    });
    if running
        && let Err(error) = crate::service::notify_resume_clock_sync_best_effort(
            sandbox_id,
            pplx_space_spaced_host_client::proto::ResumeReason::SuspendResume,
        )
        .await
    {
        // Capable customer guests retry through the configuration observer
        // under the artifact lock. Legacy/pool/builder guests have no such
        // observer; metadata quiescence never owns customer admission.
        tracing::warn!(sandbox_id, %error, "checkpoint resume notification awaits reconciliation");
    }
}

fn finish_checkpoint_rollback(
    ctx: &CheckpointContext,
    sandbox_id: &str,
    previous_state: SandboxState,
    checkpoint_error: String,
    resume_result: Result<(), String>,
    observed_vm_state: Option<VmState>,
) -> String {
    debug_assert_eq!(previous_state, SandboxState::Started);
    match resume_result {
        Ok(_) => {
            restore_checkpoint_state_best_effort(ctx, sandbox_id, SandboxState::Started);
            checkpoint_error
        }
        Err(resume_error) => {
            let reason = format!(
                "{checkpoint_error}; resume after checkpoint rollback failed: {resume_error}"
            );
            match observed_vm_state {
                Some(VmState::Running) => {
                    restore_checkpoint_state_best_effort(ctx, sandbox_id, SandboxState::Started)
                }
                Some(VmState::Paused) => {
                    restore_checkpoint_state_best_effort(ctx, sandbox_id, SandboxState::Paused)
                }
                _ => quarantine_checkpoint_resume_failure(ctx, sandbox_id, &reason),
            }
            reason
        }
    }
}

fn finish_checkpoint_success(
    ctx: &CheckpointContext,
    sandbox_id: &str,
    previous_state: SandboxState,
) -> Result<(), String> {
    let restored = {
        let db = lock_db(ctx)?;
        crate::db::restore_checkpoint_state(&db, sandbox_id, previous_state)
            .map_err(|error| error.to_string())?
    };
    if restored && previous_state == SandboxState::Started {
        crate::usage_reports::sandbox_started(sandbox_id);
    }
    if !restored {
        tracing::warn!(
            sandbox_id,
            %previous_state,
            "checkpoint completed after lifecycle restoration was superseded; preserving the newer state and publishing the artifact"
        );
    }
    Ok(())
}

fn no_count_in_checkpoint(snapshot_name: &str, slots: EmptyDiskSlots) -> String {
    format!(
        "checkpoint {snapshot_name} of a VM with {} empty disk slots has no runtime.json; a restore would boot it without them",
        slots.count()
    )
}

/// Perform a full checkpoint: pause vCPUs, snapshot VM state + memory, then resume.
/// On any error, try to resume the VM and restore its prior stable state. If
/// the resume outcome is uncertain, preserve the runtime behind quarantine.
pub async fn do_checkpoint(
    ctx: &CheckpointContext,
    sandbox_id: &str,
    snapshot_name: &str,
) -> Result<CheckpointCompletion, String> {
    let sandbox_id_typed = sandbox_id
        .parse::<SandboxId>()
        .map_err(|error| format!("invalid sandbox ID: {error}"))?;
    let sandbox_metadata_path = sandbox_metadata_path_in(&ctx.cache_root, sandbox_id);
    // 1. Read sandbox, check state, and transition to Checkpointing atomically
    let (previous_state, execution_fence, execution, slots_before_the_pause) = {
        let db = lock_db(ctx)?;
        let sandbox =
            crate::db::read::sandbox(&db, sandbox_id).map_err(|e| format!("db error: {e}"))?;
        let sandbox = match sandbox {
            Some(s) => s,
            None => return Err(format!("sandbox {sandbox_id} not found in DB")),
        };
        if let Some(pool_template) = sandbox.pool_template.as_deref() {
            tracing::warn!(
                sandbox_id,
                pool_template,
                "disabling scheduled snapshots for pre-warm pool sandbox"
            );
            if let Err(error) = crate::db::update_snapshots_enabled(&db, sandbox_id, false) {
                tracing::warn!(
                    sandbox_id,
                    pool_template,
                    %error,
                    "failed to disable scheduled snapshots for pre-warm pool sandbox"
                );
            }
            return Ok(CheckpointCompletion::SkippedNoCapture(
                "pre-warm pool sandbox",
            ));
        }

        // A plaintext-flagged sandbox with committed COW state must not be
        // checkpointed — the capture reads only the origin rootfs file while
        // the guest's writes live in the COW (rationale in
        // `ensure_no_plaintext_pool_cow_for_snapshots`). Skip this tick
        // rather than disable: the state resolves once the claim stamps the
        // row or collapses the COW.
        if !sandbox.volume_encryption
            && crate::rootfs_encryption::committed_cow_state_exists(sandbox_id)
        {
            tracing::warn!(
                sandbox_id,
                "skipping checkpoint: plaintext-flagged sandbox with committed COW state"
            );
            return Ok(CheckpointCompletion::SkippedNoCapture(
                "plaintext-flagged sandbox with committed COW state",
            ));
        }

        // Only checkpoint if Started or Paused (skip silently for transient states)
        if !sandbox.state.is_unowned(SandboxState::Started)
            && !sandbox.state.is_unowned(SandboxState::Paused)
        {
            return Ok(CheckpointCompletion::SkippedNoCapture(
                "sandbox is not started or paused",
            ));
        }

        // The check above admits only an unowned started or paused row.
        let previous_state = sandbox.state.lifecycle();

        // A VM may have slots that its record cannot count, and a checkpoint
        // without their count restores without the drives. It is counted
        // before any state changes, so a refusal leaves the VM untouched.
        if sandbox.launched_empty_disk_slots_unreadable {
            return Err(format!(
                "checkpoint refused: cannot read the recorded empty disk slots of sandbox {sandbox_id}: {UNREADABLE_LAUNCH_COUNT}; no snapshot was saved; {WAY_OUT_OF_UNREADABLE_LAUNCH_COUNT}"
            ));
        }
        let launched = sandbox.launched_empty_disk_slots;
        let slots_before_the_pause = if ctx.config.no_empty_disk_slots(launched) {
            Default::default()
        } else {
            empty_disk_slots_of_sandbox(
                recorded_empty_disk_slots(&sandbox_metadata_path),
                launched,
                &sandbox,
                &ctx.cache_root,
                SlotCountUse::Checkpoint,
                !ctx.config.empty_disk_slots.is_zero(),
            )
            .map_err(|error| {
                let way_out = way_out_of_refused_capture(&error, &sandbox);
                format!(
                    "checkpoint refused: cannot read the recorded empty disk slots of sandbox {sandbox_id}: {error}; no snapshot was saved; {way_out}"
                )
            })?
        };

        // Transition to Checkpointing while still holding the lock
        begin_checkpoint_state(&db, sandbox_id)?;
        (
            previous_state,
            sandbox.node_execution_fence(),
            sandbox.execution_metadata.clone(),
            slots_before_the_pause,
        )
    };
    if previous_state == SandboxState::Started {
        ctx.health_lifecycle.record_edge(sandbox_id).await;
    }

    // 2. Connect to node-manager
    let mut node_client = match ctx.node_manager.connect().await {
        Ok(node_client) => node_client,
        Err(error) => {
            restore_checkpoint_state_best_effort(ctx, sandbox_id, previous_state);
            return Err(format!("cannot connect to node-manager: {error}"));
        }
    };

    // 3. Flush and disconnect guest bridge clients, then pause vCPUs.
    // A VM that was already paused cannot service the preparation RPC.
    if previous_state == SandboxState::Started
        && let Err(e) = prepare_guest_for_vm_snapshot_via_spaced_host(
            sandbox_id,
            GuestSnapshotPreparationBudget::Standard,
        )
        .await
    {
        restore_checkpoint_state_best_effort(ctx, sandbox_id, SandboxState::Started);
        resume_checkpoint_observation(ctx, sandbox_id).await;
        return Err(format!(
            "guest snapshot preparation for checkpoint failed: {e}"
        ));
    }

    if previous_state == SandboxState::Started
        && let Err(e) = node_client
            .pause_sandbox(PauseSandboxRequest {
                execution_fence: execution_fence.clone(),
                sandbox_id: sandbox_id.to_string(),
                balloon_hint_timeout_ms: None,
            })
            .await
    {
        // A transport failure can hide a successfully applied pause. Resume is
        // idempotent, so reconcile to running before restoring Started.
        return Err(rollback_checkpoint_failure(
            ctx,
            &mut node_client,
            sandbox_id,
            execution_fence.clone(),
            previous_state,
            format!("pause for checkpoint failed: {e}"),
        )
        .await);
    }

    if let Err(e) = node_client
        .sync_guest(SyncGuestRequest {
            sandbox_id: sandbox_id.to_string(),
        })
        .await
    {
        let reason = format!("host rootfs sync for checkpoint failed: {e}");
        return Err(rollback_checkpoint_failure(
            ctx,
            &mut node_client,
            sandbox_id,
            execution_fence.clone(),
            previous_state,
            reason,
        )
        .await);
    }

    // 4. Create the full snapshot directory as a writable btrfs snapshot of instance/.
    // This captures disk state at the exact pause point. VM state files (vmstate, memory)
    // are then written into this same directory, making it a self-contained checkpoint.
    // Uses node-manager RPC (runs as root) for btrfs operations.
    let snapshot_dir = format!(
        "{}/{sandbox_id}/snapshots/{snapshot_name}",
        ctx.cache_root.display()
    );
    if let Err(e) = node_client
        .create_btrfs_snapshot(
            pplx_space_node_mgr_client::proto::CreateBtrfsSnapshotRequest {
                sandbox_id: sandbox_id.to_string(),
                snapshot_name: snapshot_name.to_string(),
                writable: true,
                execution_fence: execution_fence.clone(),
            },
        )
        .await
    {
        let reason = if e.code() == tonic::Code::FailedPrecondition {
            "btrfs disk snapshot unavailable for checkpoint"
        } else {
            "btrfs disk snapshot for checkpoint failed"
        };
        tracing::warn!(
            sandbox_id,
            snapshot_name,
            status_code = ?e.code(),
            error = %e,
            reason,
            "checkpoint disk snapshot failed"
        );
        return Err(rollback_checkpoint_failure(
            ctx,
            &mut node_client,
            sandbox_id,
            execution_fence.clone(),
            previous_state,
            format!("{reason}: {e}"),
        )
        .await);
    }
    // With slots the count is on disk before the memory capture: node-manager
    // finishes a capture whose sandbox-manager stopped, and a directory with
    // memory and no count rolls back to a VM without its slot drives. Without
    // slots it is written after the resume, and the pause is no longer.
    let count_written_in_pause = slots_before_the_pause.count() > 0;
    if count_written_in_pause
        && write_snapshot_execution_sidecar(
            &snapshot_dir,
            &sandbox_metadata_path,
            sandbox_id,
            snapshot_name,
        )
        .is_err()
    {
        let error = rollback_checkpoint_failure(
            ctx,
            &mut node_client,
            sandbox_id,
            execution_fence.clone(),
            previous_state,
            no_count_in_checkpoint(snapshot_name, slots_before_the_pause),
        )
        .await;
        return Err(discard_incomplete_checkpoint(
            &mut node_client,
            sandbox_id,
            snapshot_name,
            error,
        )
        .await);
    }
    if let Err(e) = node_client
        .capture_vm_state(crate::service::snapshot_capture::bind(
            CaptureVmStateRequest {
                execution_fence: execution_fence.clone(),
                sandbox_id: sandbox_id.to_string(),
                artifacts: crate::service::snapshot_capture::artifacts(),
                storage: Some(pplx_space_node_mgr_client::proto::VmStateStorage {
                    directory: Some(snapshot_dir.clone()),
                    encrypted_volume_mount: None,
                }),
                environment_reference: None,
            },
            execution.as_ref(),
        ))
        .await
    {
        let error = rollback_checkpoint_failure(
            ctx,
            &mut node_client,
            sandbox_id,
            execution_fence.clone(),
            previous_state,
            format!("checkpoint snapshot failed: {e}"),
        )
        .await;
        return Err(discard_incomplete_checkpoint(
            &mut node_client,
            sandbox_id,
            snapshot_name,
            error,
        )
        .await);
    }

    // 5. Resume vCPUs (skip if sandbox was already paused — caller manages resume)
    let (resume_state_reconciled, lifecycle_error) = if previous_state == SandboxState::Started {
        if let Err(e) = node_client
            .resume_sandbox(ResumeSandboxRequest {
                execution_fence: execution_fence.clone(),
                sandbox_id: sandbox_id.to_string(),
            })
            .await
        {
            let reason = format!("resume after checkpoint failed: {e}");
            let observation = observe_vm_state(
                &sandbox_id_typed,
                "completed checkpoint resume reconciliation",
                &ctx.node_manager,
            )
            .await;
            let reason = match observation.unobservable_reason() {
                Some(probe_error) => format!("{reason}; {probe_error}"),
                None => reason,
            };
            let lifecycle_error = finish_completed_checkpoint_after_resume_error(
                ctx,
                sandbox_id,
                reason,
                observation.state(),
            )
            .err();
            (true, lifecycle_error)
        } else {
            (false, None)
        }
    } else {
        (false, None)
    };

    // 6. Restore state — back to Started if we resumed, back to Paused if we didn't
    if !resume_state_reconciled {
        finish_checkpoint_success(ctx, sandbox_id, previous_state)?;
    }
    if previous_state == SandboxState::Started {
        resume_checkpoint_observation(ctx, sandbox_id).await;
    }

    // 7. Write sidecar metadata for recovery
    let retention_tier = if snapshot_name.starts_with("f-10m-") {
        "10m"
    } else if snapshot_name.starts_with("f-1h-") {
        "1h"
    } else if snapshot_name.starts_with("f-6h-") {
        "6h"
    } else {
        "" // manual checkpoint — no retention tier
    };
    write_snapshot_sidecar(
        &snapshot_dir,
        sandbox_id,
        snapshot_name,
        "full",
        retention_tier,
    );
    // Not written a second time: a later read of the record must not replace
    // the count of a VM with slots.
    if !count_written_in_pause
        && let Err(not_written) = write_snapshot_execution_sidecar(
            &snapshot_dir,
            &sandbox_metadata_path,
            sandbox_id,
            snapshot_name,
        )
    {
        // The saved VM state names the slot drives. Without `runtime.json` a
        // restore takes the path of a snapshot from before the count existed
        // and boots none, so this checkpoint is not one to keep.
        let slots = not_written.0.unwrap_or(slots_before_the_pause);
        if slots.count() > 0 {
            let error = no_count_in_checkpoint(snapshot_name, slots);
            let error = match lifecycle_error {
                Some(reason) => format!("{error}; {reason}"),
                None => error,
            };
            return Err(discard_incomplete_checkpoint(
                &mut node_client,
                sandbox_id,
                snapshot_name,
                error,
            )
            .await);
        }
    }

    Ok(match lifecycle_error {
        Some(reason) => CheckpointCompletion::CompleteWithLifecycleError(reason),
        None => CheckpointCompletion::Complete,
    })
}

pub(crate) fn snapshot_timestamp(now: jiff::Timestamp) -> String {
    // Snapshot names carry a UTC suffix regardless of the host's local zone.
    now.strftime("%Y%m%dT%H%M%SZ").to_string()
}

mod retention;
use retention::prune_and_capture;

#[cfg(test)]
mod tests;
