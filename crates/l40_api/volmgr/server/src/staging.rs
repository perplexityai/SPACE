//! Reflink-based source staging for push jobs.
//!
//! The volume-manager push pipeline persists job intent in SQLite and runs
//! the actual S3 upload from a worker task — so the wall-clock gap between
//! "caller submitted a push" and "worker opens the file to upload" can be
//! arbitrarily large (queueing, retries, restarts). If the caller's source
//! file is unlinked or overwritten in that window, the upload fails with
//! `entity not found` and the job is marked permanently failed. The
//! recurring symptom is a source file that vanished between submit and
//! execute when the caller re-runs an operation over the same paths.
//!
//! Staging takes a btrfs reflink of the caller's `local_path` into a
//! vol-mgr-owned directory at submit time. The reflink is a fresh inode
//! sharing blocks via copy-on-write: future unlinks of the original or
//! writes through the original's path don't affect the staged copy. The
//! upload worker reads bytes from the staged path, then unlinks it after a
//! terminal outcome. On Linux the fast path requests a reflink explicitly;
//! when the filesystem cannot clone the source, staging falls back to a full
//! data copy and emits a warning so enqueue latency degradation is observable.
//!
//! Process restarts are handled by [`cleanup_orphans`], which runs at
//! startup before the worker recovers any jobs: it removes any staged file
//! whose owning job is no longer in `pending`/`running` state (either
//! because the job completed/failed before crash, or because the file
//! belongs to a dedup-loser submission that crashed before cleaning up).

use std::collections::HashSet;
use std::os::unix::fs::DirBuilderExt;
use std::path::{Path, PathBuf};
use std::time::{Instant, SystemTime};

use pplx_space_page_cache as page_cache;
use uuid::Uuid;

/// Vol-mgr's staging area for in-flight push sources. One file per active
/// push job, named after the staging UUID embedded in the job payload's
/// `staged_path`.
#[derive(Clone, Debug)]
pub struct StagingDir {
    root: PathBuf,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StagingMode {
    #[cfg(target_os = "linux")]
    Reflink,
    #[cfg(target_os = "macos")]
    CloneOrCopy,
    CopyFallback,
}

impl StagingMode {
    const fn as_str(self) -> &'static str {
        match self {
            #[cfg(target_os = "linux")]
            Self::Reflink => "reflink",
            #[cfg(target_os = "macos")]
            Self::CloneOrCopy => "clone_or_copy",
            Self::CopyFallback => "copy_fallback",
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum StagingError {
    #[error("prepare staging dir {path}: {source}")]
    CreateDir {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("stage source {src} -> {dst}: {message}")]
    Stage {
        src: PathBuf,
        dst: PathBuf,
        message: String,
    },
}

impl StagingDir {
    /// Create a `StagingDir` rooted at `root`, ensuring the directory
    /// exists. Idempotent.
    pub fn ensure(root: impl Into<PathBuf>) -> Result<Self, StagingError> {
        let root = root.into();
        // Shared ancestors keep ordinary creation permissions. Provisioning owns
        // mode/group on an existing leaf; only an unprovisioned leaf gets a
        // restrictive default, since upload copies may contain VM memory.
        let ensure = || -> std::io::Result<()> {
            if let Some(parent) = root.parent() {
                std::fs::create_dir_all(parent)?;
            }
            match std::fs::DirBuilder::new().mode(0o750).create(&root) {
                Err(error)
                    if error.kind() == std::io::ErrorKind::AlreadyExists && root.is_dir() =>
                {
                    Ok(())
                }
                result => result,
            }
        };
        ensure().map_err(|source| StagingError::CreateDir {
            path: root.clone(),
            source,
        })?;
        Ok(Self { root })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Reflink `src` into the staging dir under a fresh UUID name and
    /// return the staged path. The caller is responsible for unlinking
    /// the returned path after the upload completes (success or permanent
    /// failure) and on dedup misses.
    ///
    /// Async because the fallback path (non-btrfs filesystems where
    /// explicit reflinking is unavailable) can move arbitrarily
    /// large files: a synchronous wrapper would block a tokio worker
    /// thread for the entire copy duration. The reflink fast-path on
    /// btrfs/APFS completes in microseconds, so awaiting here costs
    /// effectively nothing in production.
    pub async fn stage(&self, src: &Path) -> Result<PathBuf, StagingError> {
        // UUIDv7 is the SPACE-wide default for new ids (see CLAUDE.md). The
        // timestamp prefix gives `ls /space/cache/firecracker/.volmgr-staging`
        // a free chronological sort that mirrors submit order, which is the
        // first thing an operator needs while triaging a stuck push.
        let staged = self.root.join(Uuid::now_v7().to_string());
        let started_at = Instant::now();
        let mode = reflink_copy(src, &staged)
            .await
            .map_err(|message| StagingError::Stage {
                src: src.to_path_buf(),
                dst: staged.clone(),
                message,
            })?;
        if mode == StagingMode::CopyFallback {
            tracing::warn!(
                source_path = %src.display(),
                staged_path = %staged.display(),
                staging_mode = mode.as_str(),
                elapsed_ms = started_at.elapsed().as_millis(),
                "volume push source staged with full-copy fallback"
            );
        } else {
            tracing::debug!(
                source_path = %src.display(),
                staged_path = %staged.display(),
                staging_mode = mode.as_str(),
                elapsed_ms = started_at.elapsed().as_millis(),
                "volume push source staged"
            );
        }
        page_cache::advise_path_dontneed(src, "stage volume upload source");
        page_cache::advise_path_dontneed(&staged, "stage volume upload copy");
        Ok(staged)
    }
}

/// Reflink-or-copy `src` to `dst`. Linux shares descriptor-based copy mechanics
/// with node-manager and restore staging, including verified NoCoW inheritance.
async fn reflink_copy(src: &Path, dst: &Path) -> Result<StagingMode, String> {
    #[cfg(target_os = "linux")]
    {
        let src = src.to_path_buf();
        let dst = dst.to_path_buf();
        tokio::task::spawn_blocking(move || pplx_space_reflink::copy_file(&src, &dst))
            .await
            .map_err(|error| format!("join staged copy: {error}"))?
            .map(|cloned| {
                if cloned {
                    StagingMode::Reflink
                } else {
                    StagingMode::CopyFallback
                }
            })
            .map_err(|error| format!("stage reflink or sparse copy: {error}"))
    }

    #[cfg(target_os = "macos")]
    {
        // macOS supports clonefile on APFS; cp -c uses it when available
        // and falls back to a regular copy otherwise. Mirroring the
        // node-runtime-core helper so test/dev environments behave the
        // same.
        let status = tokio::process::Command::new("cp")
            .arg("-c")
            .arg(src)
            .arg(dst)
            .status()
            .await
            .map_err(|e| format!("spawn cp -c: {e}"))?;
        if status.success() {
            return Ok(StagingMode::CloneOrCopy);
        }
    }

    #[cfg(not(target_os = "linux"))]
    {
        tokio::fs::copy(src, dst)
            .await
            .map_err(|error| format!("copy: {error}"))?;
        Ok(StagingMode::CopyFallback)
    }
}

/// Reflink `src` to `dst` without a full-copy fallback.
///
/// Shadow comparisons call this immediately before a pull becomes visible as
/// complete. Falling back to a byte copy there would put large artifacts back
/// on the restore hot path, so unsupported filesystems skip shadow validation
/// instead.
pub(crate) async fn reflink_only(src: &Path, dst: &Path) -> Result<(), String> {
    #[cfg(target_os = "linux")]
    {
        let src = src.to_path_buf();
        let dst = dst.to_path_buf();
        tokio::task::spawn_blocking(move || pplx_space_reflink::reflink_file(&src, &dst))
            .await
            .map_err(|error| format!("join shadow reflink: {error}"))?
            .map_err(|error| format!("shadow reflink: {error}"))
    }

    #[cfg(not(target_os = "linux"))]
    {
        let _ = (src, dst);
        Err("reflink-only shadow snapshots require Linux".to_string())
    }
}

/// Extension [`compress_temp_path`] gives a compressed sibling.
const COMPRESS_TEMP_EXTENSION: &str = "zst.tmp";
/// Name prefix and suffix of a btrfs-send stream spooled by [`send_temp_file`].
const SEND_TEMP_PREFIX: &str = "send-";
const SEND_TEMP_SUFFIX: &str = ".zst.tmp";
/// Name prefix and suffix of a [`sparse_shadow_source_path`] snapshot.
const SPARSE_SHADOW_SOURCE_PREFIX: &str = "sparse-shadow-source-";
const SPARSE_SHADOW_SOURCE_SUFFIX: &str = ".tmp";
/// Fragment and suffix [`sparse_shadow_output_path`] appends to a snapshot's
/// name.
const SPARSE_SHADOW_OUTPUT_INFIX: &str = ".sparse-shadow-";
const SPARSE_SHADOW_OUTPUT_SUFFIX: &str = ".tmp";

/// Sibling path a push compresses `src` into before upload. A staged copy's
/// sibling lives in the staging directory and is named after it.
pub(crate) fn compress_temp_path(src: &Path) -> PathBuf {
    src.with_extension(COMPRESS_TEMP_EXTENSION)
}

/// Temporary file in `dir` that a btrfs-send push spools its compressed
/// stream into. It is removed when dropped; a killed process leaves it.
pub(crate) fn send_temp_file(dir: &Path) -> std::io::Result<tempfile::NamedTempFile> {
    tempfile::Builder::new()
        .prefix(SEND_TEMP_PREFIX)
        .suffix(SEND_TEMP_SUFFIX)
        .tempfile_in(dir)
}

/// Path in `staging_dir` for a reflink snapshot that a background sparse
/// shadow comparison reads.
pub(crate) fn sparse_shadow_source_path(staging_dir: &Path) -> PathBuf {
    staging_dir.join(format!(
        "{SPARSE_SHADOW_SOURCE_PREFIX}{}{SPARSE_SHADOW_SOURCE_SUFFIX}",
        Uuid::now_v7()
    ))
}

/// Sibling path a sparse shadow comparison writes its sparse rewrite of the
/// `source` snapshot into.
pub(crate) fn sparse_shadow_output_path(source: &Path) -> PathBuf {
    let mut output = source.to_path_buf();
    let mut name = output.file_name().unwrap_or_default().to_os_string();
    name.push(format!(
        "{SPARSE_SHADOW_OUTPUT_INFIX}{}{SPARSE_SHADOW_OUTPUT_SUFFIX}",
        Uuid::now_v7()
    ));
    output.set_file_name(name);
    output
}

/// What a file in the staging directory is, derived from its name. Each
/// producer that writes into the directory has its own variant, so a leftover
/// file points at the code path that left it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum StagingFileKind {
    /// A push source staged by [`StagingDir::stage`]; a job names it.
    StagedCopy,
    /// A staged copy's zstd sibling, from [`compress_temp_path`].
    CompressTemp,
    /// A staged copy's ciphertext sibling, from
    /// [`pplx_space_aes_gcm_stream::encrypted_sibling`].
    EncryptTemp,
    /// A btrfs-send stream spool, from [`send_temp_file`].
    SendTemp,
    /// A sparse shadow comparison's files: the source snapshot, from
    /// [`sparse_shadow_source_path`], and its sparse rewrite, from
    /// [`sparse_shadow_output_path`].
    SparseShadowTemp,
    /// An unfinished reflink or copy into the directory.
    ReflinkTemp,
    Other,
}

impl StagingFileKind {
    pub const ALL: [Self; 7] = [
        Self::StagedCopy,
        Self::CompressTemp,
        Self::EncryptTemp,
        Self::SendTemp,
        Self::SparseShadowTemp,
        Self::ReflinkTemp,
        Self::Other,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::StagedCopy => "staged_copy",
            Self::CompressTemp => "compress_temp",
            Self::EncryptTemp => "encrypt_temp",
            Self::SendTemp => "send_temp",
            Self::SparseShadowTemp => "sparse_shadow_temp",
            Self::ReflinkTemp => "reflink_temp",
            Self::Other => "other",
        }
    }

    /// Classify a staging-directory entry by its file name.
    pub fn classify(name: &std::ffi::OsStr) -> Self {
        let Some(name) = name.to_str() else {
            return Self::Other;
        };
        if name.starts_with(SEND_TEMP_PREFIX) && name.ends_with(SEND_TEMP_SUFFIX) {
            Self::SendTemp
        } else if is_sparse_shadow_name(name) {
            Self::SparseShadowTemp
        } else if name.starts_with(pplx_space_reflink::TEMPORARY_PREFIX) {
            Self::ReflinkTemp
        } else if is_staged_copy_name(name) {
            Self::StagedCopy
        } else if let Some(stem) = staged_copy_stem(name) {
            if sibling_name(compress_temp_path, stem) == name {
                Self::CompressTemp
            } else if sibling_name(pplx_space_aes_gcm_stream::encrypted_sibling, stem) == name {
                Self::EncryptTemp
            } else {
                Self::Other
            }
        } else {
            Self::Other
        }
    }
}

impl std::fmt::Display for StagingFileKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// [`StagingDir::stage`] names a staged copy with a UUID's hyphenated form;
/// other UUID text forms are some other file.
fn is_staged_copy_name(name: &str) -> bool {
    Uuid::try_parse(name).is_ok_and(|id| id.hyphenated().to_string() == name)
}

/// The staged-copy name a transform sibling was derived from: everything
/// before the first `.`, when that is a staged copy's name.
fn staged_copy_stem(name: &str) -> Option<&str> {
    let (stem, _) = name.split_once('.')?;
    is_staged_copy_name(stem).then_some(stem)
}

/// A sparse shadow source snapshot, `<prefix><uuid><suffix>`, or its output,
/// that name followed by `<infix><uuid><suffix>`.
fn is_sparse_shadow_name(name: &str) -> bool {
    fn uuid_then<'a>(rest: &'a str, suffix: &str) -> Option<&'a str> {
        let (id, rest) = rest.split_at_checked(uuid::fmt::Hyphenated::LENGTH)?;
        is_staged_copy_name(id).then_some(())?;
        rest.strip_prefix(suffix)
    }
    let Some(rest) = name
        .strip_prefix(SPARSE_SHADOW_SOURCE_PREFIX)
        .and_then(|rest| uuid_then(rest, SPARSE_SHADOW_SOURCE_SUFFIX))
    else {
        return false;
    };
    rest.is_empty()
        || rest
            .strip_prefix(SPARSE_SHADOW_OUTPUT_INFIX)
            .and_then(|rest| uuid_then(rest, SPARSE_SHADOW_OUTPUT_SUFFIX))
            .is_some_and(str::is_empty)
}

/// File name `sibling` derives for a staged copy named `stem`, so
/// classification follows the producers' own naming.
fn sibling_name(sibling: fn(&Path) -> PathBuf, stem: &str) -> String {
    sibling(Path::new(stem))
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default()
}

/// Per-kind tallies; an absent kind reads 0.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct KindCounts(std::collections::BTreeMap<StagingFileKind, u64>);

impl KindCounts {
    pub fn get(&self, kind: StagingFileKind) -> u64 {
        self.0.get(&kind).copied().unwrap_or(0)
    }

    fn add(&mut self, kind: StagingFileKind, value: u64) {
        let count = self.0.entry(kind).or_default();
        *count = count.saturating_add(value);
    }

    fn raise_to(&mut self, kind: StagingFileKind, value: u64) {
        let max = self.0.entry(kind).or_default();
        *max = (*max).max(value);
    }
}

/// Size and age of one staging-directory file.
#[derive(Clone, Copy, Debug)]
struct StagingFileFacts {
    kind: StagingFileKind,
    logical_bytes: u64,
    allocated_bytes: u64,
    age: Option<std::time::Duration>,
}

impl StagingFileFacts {
    fn of(kind: StagingFileKind, metadata: &std::fs::Metadata, now: SystemTime) -> Self {
        use std::os::unix::fs::MetadataExt;
        Self {
            kind,
            logical_bytes: metadata.len(),
            // `st_blocks` is in 512-byte units regardless of the block size.
            allocated_bytes: metadata.blocks().saturating_mul(512),
            age: metadata
                .modified()
                .ok()
                .and_then(|modified| now.duration_since(modified).ok()),
        }
    }
}

/// Per-file INFO lines the startup sweep writes before folding the rest into
/// its summary. Enough to see which producers left files on a typical node
/// without letting a directory of thousands of leftovers flood the log.
pub const SWEEP_LOGGED_FILES_LIMIT: usize = 50;

/// What one [`cleanup_orphans`] pass did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SweepReport {
    pub removed: u64,
    pub kept: u64,
    pub failed: u64,
    pub removed_by_kind: KindCounts,
    pub failed_by_kind: KindCounts,
    pub removed_logical_bytes: u64,
    pub removed_allocated_bytes: u64,
    /// Removed or failed files written as their own log line; the rest are
    /// counted only in the summary.
    pub files_logged: u64,
    /// The directory could not be listed, or the listing was incomplete.
    pub listing_failed: bool,
    pub duration: std::time::Duration,
}

/// Remove every file under `staging_dir` whose path is not in `keep`.
///
/// Call at startup, before [`JobWorker::recover_and_log`], with `keep`
/// populated from the staged paths of every job currently in
/// `pending`/`running`. Files left behind by jobs that completed or
/// permanently failed before the previous process exit are unreferenced
/// and removed. Per-file errors are logged at WARN and counted, not
/// surfaced (an unremovable staging file is a noisy disk-leak, not a
/// correctness bug).
///
/// Unlinking a large file on btrfs can take seconds because the cost grows
/// with the extents freed, and this pass runs before the service reports
/// ready. Each removal is therefore logged with its kind, size, age and
/// unlink time (up to [`SWEEP_LOGGED_FILES_LIMIT`] lines) and every pass,
/// including one that cannot list the directory, emits the startup-sweep
/// duration.
///
/// [`JobWorker::recover_and_log`]: pplx_space_volmgr_store::jobs::JobWorker::recover_and_log
pub fn cleanup_orphans(staging_dir: &Path, keep: &HashSet<PathBuf>) -> SweepReport {
    let started_at = Instant::now();
    let mut report = SweepReport::default();
    let entries = match std::fs::read_dir(staging_dir) {
        Ok(entries) => entries,
        Err(error) => {
            tracing::warn!(
                path = %staging_dir.display(),
                %error,
                "could not list the staging directory for the orphan sweep"
            );
            report.listing_failed = true;
            report.duration = started_at.elapsed();
            crate::metrics::staging_startup_sweep(&report);
            return report;
        }
    };
    let now = SystemTime::now();
    for entry in entries {
        // Entries returned around an enumeration error are still swept, as
        // before; the error only marks the pass as incomplete.
        let entry = match entry {
            Ok(entry) => entry,
            Err(error) => {
                if !report.listing_failed {
                    tracing::warn!(
                        path = %staging_dir.display(),
                        %error,
                        "staging directory listing was incomplete for the orphan sweep"
                    );
                    report.listing_failed = true;
                }
                continue;
            }
        };
        let path = entry.path();
        // Follows symlinks, as `Path::is_file` does: the removal set is
        // unchanged from the size-blind sweep this replaced.
        let Ok(metadata) = std::fs::metadata(&path) else {
            continue;
        };
        if !metadata.is_file() {
            continue;
        }
        if keep.contains(&path) {
            report.kept += 1;
            continue;
        }
        let facts = StagingFileFacts::of(
            StagingFileKind::classify(&entry.file_name()),
            &metadata,
            now,
        );
        let unlink_started_at = Instant::now();
        let result = std::fs::remove_file(&path);
        let unlink_ms = unlink_started_at.elapsed().as_millis();
        let log_this_file = report.files_logged < SWEEP_LOGGED_FILES_LIMIT as u64;
        if log_this_file {
            report.files_logged += 1;
        }
        let age_secs = facts.age.map(|age| age.as_secs());
        match result {
            Ok(()) => {
                report.removed += 1;
                report.removed_by_kind.add(facts.kind, 1);
                report.removed_logical_bytes = report
                    .removed_logical_bytes
                    .saturating_add(facts.logical_bytes);
                report.removed_allocated_bytes = report
                    .removed_allocated_bytes
                    .saturating_add(facts.allocated_bytes);
                if log_this_file {
                    tracing::info!(
                        file = %entry.file_name().to_string_lossy(),
                        kind = facts.kind.as_str(),
                        logical_bytes = facts.logical_bytes,
                        allocated_bytes = facts.allocated_bytes,
                        age_secs,
                        unlink_ms,
                        "removed orphan staging file"
                    );
                }
            }
            Err(error) => {
                report.failed += 1;
                report.failed_by_kind.add(facts.kind, 1);
                if log_this_file {
                    tracing::warn!(
                        file = %entry.file_name().to_string_lossy(),
                        path = %path.display(),
                        kind = facts.kind.as_str(),
                        logical_bytes = facts.logical_bytes,
                        allocated_bytes = facts.allocated_bytes,
                        age_secs,
                        unlink_ms,
                        %error,
                        "failed to remove orphan staging file"
                    );
                }
            }
        }
    }
    report.duration = started_at.elapsed();
    if report.removed > 0 || report.failed > 0 {
        let removed = |kind| report.removed_by_kind.get(kind);
        tracing::info!(
            removed = report.removed,
            kept = report.kept,
            failed = report.failed,
            removed_logical_bytes = report.removed_logical_bytes,
            removed_allocated_bytes = report.removed_allocated_bytes,
            duration_ms = report.duration.as_millis(),
            files_not_logged = (report.removed + report.failed).saturating_sub(report.files_logged),
            removed_staged_copy = removed(StagingFileKind::StagedCopy),
            removed_compress_temp = removed(StagingFileKind::CompressTemp),
            removed_encrypt_temp = removed(StagingFileKind::EncryptTemp),
            removed_send_temp = removed(StagingFileKind::SendTemp),
            removed_sparse_shadow_temp = removed(StagingFileKind::SparseShadowTemp),
            removed_reflink_temp = removed(StagingFileKind::ReflinkTemp),
            removed_other = removed(StagingFileKind::Other),
            "cleaned up orphan staging files"
        );
    }
    crate::metrics::staging_startup_sweep(&report);
    report
}

/// Point-in-time contents of the staging directory, from [`read_inventory`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StagingInventory {
    pub files: KindCounts,
    pub logical_bytes: KindCounts,
    pub allocated_bytes: KindCounts,
    /// Age in seconds of the oldest file of each kind; 0 with no files.
    pub oldest_age_secs: KindCounts,
}

/// Outcome of one [`read_inventory`].
#[derive(Debug)]
pub enum InventoryRead {
    Read(StagingInventory),
    /// The directory could not be opened or fully listed; any partial
    /// totals were discarded.
    Failed(std::io::Error),
    /// Cancellation was observed before the read finished.
    Cancelled,
}

/// List the staging directory and stat each file, without changing it or
/// touching any job state. Files may appear or vanish while it reads: an
/// entry that cannot be statted is skipped, but an error enumerating the
/// directory fails the whole read. Cancellation is checked before opening
/// the directory and before each advance of the listing.
pub fn read_inventory(
    staging_dir: &Path,
    now: SystemTime,
    cancel: &tokio_util::sync::CancellationToken,
) -> InventoryRead {
    if cancel.is_cancelled() {
        return InventoryRead::Cancelled;
    }
    let mut entries = match std::fs::read_dir(staging_dir) {
        Ok(entries) => entries,
        Err(error) => return InventoryRead::Failed(error),
    };
    let mut inventory = StagingInventory::default();
    loop {
        if cancel.is_cancelled() {
            return InventoryRead::Cancelled;
        }
        let entry = match entries.next() {
            None => break,
            Some(Ok(entry)) => entry,
            Some(Err(error)) => return InventoryRead::Failed(error),
        };
        let Ok(metadata) = std::fs::metadata(entry.path()) else {
            continue;
        };
        if !metadata.is_file() {
            continue;
        }
        let facts = StagingFileFacts::of(
            StagingFileKind::classify(&entry.file_name()),
            &metadata,
            now,
        );
        inventory.files.add(facts.kind, 1);
        inventory.logical_bytes.add(facts.kind, facts.logical_bytes);
        inventory
            .allocated_bytes
            .add(facts.kind, facts.allocated_bytes);
        inventory
            .oldest_age_secs
            .raise_to(facts.kind, facts.age.map_or(0, |age| age.as_secs()));
    }
    InventoryRead::Read(inventory)
}

/// Publish the staging inventory every `interval` until `shutdown`. `read`
/// runs on a blocking thread and should return [`InventoryRead::Cancelled`]
/// once it observes its token; this returns only after `read` has returned.
/// A tick whose directory cannot be fully listed publishes nothing, and the
/// change from readable to unreadable is logged once.
pub async fn run_inventory<F>(
    interval: std::time::Duration,
    shutdown: tokio_util::sync::CancellationToken,
    read: F,
) where
    F: Fn(&tokio_util::sync::CancellationToken) -> InventoryRead + Send + Sync + 'static,
{
    let read = std::sync::Arc::new(read);
    let mut tick = tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut readable = true;
    loop {
        tokio::select! { biased; _ = shutdown.cancelled() => return, _ = tick.tick() => {} }
        let read = std::sync::Arc::clone(&read);
        let cancel = shutdown.clone();
        // Awaited even after shutdown, so the read never outlives the loop:
        // it checks for cancellation between filesystem calls, and this
        // waits for the call already in flight.
        match tokio::task::spawn_blocking(move || read(&cancel)).await {
            Ok(InventoryRead::Read(inventory)) => {
                readable = true;
                crate::metrics::staging_inventory(&inventory);
            }
            Ok(InventoryRead::Failed(error)) => {
                if std::mem::replace(&mut readable, false) {
                    tracing::warn!(%error, "could not list the staging directory for its inventory");
                }
            }
            Ok(InventoryRead::Cancelled) => return,
            Err(error) => tracing::warn!(%error, "staging inventory read failed"),
        }
    }
}

#[cfg(test)]
mod tests;
