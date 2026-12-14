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
//! Process restarts leave staged files whose owning job is no longer in
//! `pending`/`running` state (the job reached a terminal state before the
//! exit, or the submission was abandoned before its row was inserted).
//! Startup handles them in two phases. [`plan_orphans`] runs before the
//! worker recovers any jobs and freezes the list of names to delete; it does
//! no deletes. [`reap_orphans`] deletes exactly that list in the background
//! after the production socket is bound. An unlink of a large reflinked file
//! can take seconds of btrfs metadata work, so deleting before bind kept the
//! socket missing for minutes on nodes with many orphans.
//!
//! Deleting after bind is safe because the frozen list never gains a name
//! that becomes live later: new submissions get fresh UUIDv7 names, terminal
//! jobs are never revived, and fixed-name temporaries of kept sources
//! (`<staged>.zst.tmp`, `<staged>.enc.tmp`) are excluded from the plan
//! because a recovered job recreates them under the same name.

use std::collections::HashSet;
use std::os::unix::fs::DirBuilderExt;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use pplx_space_page_cache as page_cache;
use tokio_util::sync::CancellationToken;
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

/// Staged files that no recovered job can reference, frozen at startup.
///
/// Built by [`plan_orphans`] before job recovery and consumed by
/// [`reap_orphans`] after the socket is bound. The list is never refreshed:
/// a name created after planning is not an orphan candidate.
#[derive(Debug, Default)]
pub struct OrphanPlan {
    paths: Vec<PathBuf>,
}

impl OrphanPlan {
    pub fn len(&self) -> usize {
        self.paths.len()
    }

    pub fn is_empty(&self) -> bool {
        self.paths.is_empty()
    }

    pub fn paths(&self) -> &[PathBuf] {
        &self.paths
    }
}

/// List every regular file under `staging_dir` that no active job owns.
///
/// Call at startup, before [`JobWorker::recover_and_log`], with `keep`
/// populated from the staged paths of every job currently in
/// `pending`/`running`. A file is kept when its path is in `keep` or when its
/// name is a kept name followed by a `.` suffix: the executor writes
/// `<staged>.zst.tmp` and `<staged>.enc.tmp` next to a source, and a recovered
/// job recreates those temporaries under the same name, so a later delete
/// could remove a live file. Only lists the directory; nothing is deleted.
///
/// [`JobWorker::recover_and_log`]: pplx_space_volmgr_store::jobs::JobWorker::recover_and_log
pub fn plan_orphans(staging_dir: &Path, keep: &HashSet<PathBuf>) -> OrphanPlan {
    let Ok(entries) = std::fs::read_dir(staging_dir) else {
        return OrphanPlan::default();
    };
    let kept_names: HashSet<&std::ffi::OsStr> = keep
        .iter()
        .filter(|path| path.parent() == Some(staging_dir))
        .filter_map(|path| path.file_name())
        .collect();
    let mut paths = Vec::new();
    for entry in entries.flatten() {
        if !entry.file_type().is_ok_and(|kind| kind.is_file()) {
            continue;
        }
        let path = entry.path();
        if keep.contains(&path) || is_kept_sibling(&entry.file_name(), &kept_names) {
            continue;
        }
        paths.push(path);
    }
    paths.sort();
    OrphanPlan { paths }
}

/// Whether `name` is `<kept>.<suffix>` for a kept staged name.
fn is_kept_sibling(name: &std::ffi::OsStr, kept_names: &HashSet<&std::ffi::OsStr>) -> bool {
    let Some(name) = name.to_str() else {
        return false;
    };
    name.match_indices('.').any(|(dot, _)| {
        name.get(..dot)
            .is_some_and(|prefix| kept_names.contains(std::ffi::OsStr::new(prefix)))
    })
}

/// Outcome of one [`reap_orphans`] run.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ReapSummary {
    /// Files this run unlinked.
    pub removed: usize,
    /// Files already gone when their turn came.
    pub already_gone: usize,
    /// Unlinks that failed; the file stays for the next start.
    pub failed: usize,
    /// Files not attempted because the run was cancelled.
    pub remaining: usize,
}

/// Delete the files in `plan`, one at a time, pausing `pause` between files.
///
/// Runs after the production socket is bound, alongside normal traffic, so
/// it stays serial and paced: each unlink of a large reflinked file is btrfs
/// metadata work that competes with live reflinks and restores. Cancelling
/// `cancel` stops before the next file; an unlink already running finishes
/// first. A file that is already gone counts as done. Files left by a
/// cancelled or failed run are orphans again at the next start.
pub async fn reap_orphans(
    plan: OrphanPlan,
    pause: Duration,
    cancel: CancellationToken,
) -> ReapSummary {
    let started_at = Instant::now();
    let total = plan.paths.len();
    let mut summary = ReapSummary::default();
    for (index, path) in plan.paths.into_iter().enumerate() {
        if cancel.is_cancelled() {
            summary.remaining = total - index;
            break;
        }
        let shown = path.display().to_string();
        let unlink = tokio::task::spawn_blocking(move || {
            let metadata = std::fs::symlink_metadata(&path).ok();
            let unlink_started = Instant::now();
            let result = std::fs::remove_file(&path);
            (metadata, unlink_started.elapsed(), result)
        })
        .await;
        match unlink {
            Ok((metadata, elapsed, Ok(()))) => {
                summary.removed += 1;
                let size_bytes = metadata.as_ref().map(std::fs::Metadata::len);
                let age_secs = metadata
                    .and_then(|metadata| metadata.modified().ok())
                    .and_then(|modified| modified.elapsed().ok())
                    .map(|age| age.as_secs());
                tracing::info!(
                    path = %shown,
                    size_bytes,
                    age_secs,
                    unlink_ms = elapsed.as_millis(),
                    "removed orphan staging file"
                );
            }
            Ok((_, _, Err(error))) if error.kind() == std::io::ErrorKind::NotFound => {
                summary.already_gone += 1;
            }
            Ok((_, _, Err(error))) => {
                summary.failed += 1;
                tracing::warn!(path = %shown, %error, "failed to remove orphan staging file");
            }
            Err(error) => {
                summary.failed += 1;
                tracing::warn!(path = %shown, %error, "orphan staging unlink task failed");
            }
        }
        if index + 1 < total {
            tokio::select! {
                () = cancel.cancelled() => {
                    summary.remaining = total - index - 1;
                    break;
                }
                () = tokio::time::sleep(pause) => {}
            }
        }
    }
    if total > 0 {
        tracing::info!(
            planned = total,
            removed = summary.removed,
            already_gone = summary.already_gone,
            failed = summary.failed,
            remaining = summary.remaining,
            elapsed_ms = started_at.elapsed().as_millis(),
            "cleaned up orphan staging files"
        );
    }
    summary
}

#[cfg(test)]
mod tests;
