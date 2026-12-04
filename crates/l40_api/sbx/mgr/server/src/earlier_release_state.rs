//! A count of the node state under the sandbox cache root that only earlier
//! releases wrote, emitted so the code that still tolerates each kind can be
//! removed once no node holds any. The kinds are named by their path in
//! [`EarlierReleaseState`].
//!
//! Counting only lists directories and looks up one file name per snapshot
//! directory: it opens no file, keeps no directory open between passes and
//! takes no lock.
//!
//! A sweep visits the cache root's entries in ascending name order, a pass at a
//! time, up to the greatest name the root held when the sweep started; a name
//! after it waits for the next sweep. Between passes the sweep remembers only
//! the name of the last root entry it finished and that end. Each pass reopens
//! the root, reads every sandbox directory it reaches whole and stops after the
//! root entry during which the entries it visited and enumerated below the root
//! reach [`PASS_BUDGET`]. So a pass reads the whole root listing once, which the
//! budget does not count, plus at most [`PASS_BUDGET`] entries and one
//! sandbox's subtree. Nothing writes these kinds any more, so an entry present
//! for the whole sweep is counted exactly once, and a sweep that counts none of
//! a kind leaves none of it behind.
//!
//! A root that does not exist when a sweep starts holds nothing, so each kind
//! counts zero. A root that disappears after the sweep's first pass fails every
//! kind for that sweep, as an unreadable root does: the entries the sweep had
//! not reached were never counted.

use std::collections::BinaryHeap;
use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::time::Duration;

use pplx_space_sandbox_model::SandboxId;
use tokio_util::sync::CancellationToken;

use crate::metrics::sandbox::worker::EarlierReleaseState;

const PASS_INTERVAL: Duration = Duration::from_secs(10);
const SWEEP_INTERVAL: Duration = Duration::from_secs(5 * 60);
/// A pass stops after the root entry during which the entries it visited and
/// enumerated below the root reach this many.
const PASS_BUDGET: usize = 2048;

const TRANSFER_BINDING_FILE: &str = ".transfer.json";
const TEMPLATE_SNAPSHOT_STAGING_DIR: &str = "template-snapshot-staging";
/// node-manager's `capture_encrypted_instance` stages a capture in
/// `snapshots/` under this prefix, private to node-manager's uid.
const ENCRYPTED_CAPTURE_STAGE_PREFIX: &str = ".encrypted-capture-";

/// Count, sweep after sweep, until `shutdown`. A sweep starts at most every
/// [`SWEEP_INTERVAL`], runs one pass every [`PASS_INTERVAL`] and emits its
/// counts when it reaches the end of the root. A shutdown during a pass
/// returns without waiting for it; the pass's remaining reads finish on its
/// blocking thread.
pub(crate) async fn run(cache_root: PathBuf, shutdown: CancellationToken) {
    let mut scan = CacheScan::default();
    loop {
        let sweep_started = tokio::time::Instant::now();
        let tally = loop {
            if shutdown.is_cancelled() {
                return;
            }
            let root = cache_root.clone();
            let mut pass = std::mem::take(&mut scan);
            let task = tokio::task::spawn_blocking(move || {
                let tally = pass.next_pass(&root, PASS_BUDGET);
                (pass, tally)
            });
            let joined = tokio::select! {
                _ = shutdown.cancelled() => return,
                joined = task => joined,
            };
            match joined {
                Ok((next, Some(tally))) => {
                    scan = next;
                    break tally;
                }
                Ok((next, None)) => scan = next,
                // The scan went with the task; the next sweep starts afresh.
                Err(error) => {
                    break CacheTally::failed(&cache_root, &std::io::Error::other(error));
                }
            }
            tokio::select! {
                _ = shutdown.cancelled() => return,
                _ = tokio::time::sleep(PASS_INTERVAL) => {}
            }
        };
        emit(tally);
        tokio::select! {
            _ = shutdown.cancelled() => return,
            _ = tokio::time::sleep_until(sweep_started + SWEEP_INTERVAL) => {}
        }
    }
}

fn emit(tally: CacheTally) {
    use crate::metrics::sandbox::worker::{
        earlier_release_state_count, earlier_release_state_count_failed,
    };
    for (kind, count) in tally.into_kinds() {
        match count {
            KindCount::Counted(count) => {
                earlier_release_state_count(kind, count);
                earlier_release_state_count_failed(kind, false);
            }
            KindCount::Failed { path, error } => {
                tracing::warn!(%kind, path = %path.display(), %error, "could not count node state that earlier releases wrote");
                earlier_release_state_count_failed(kind, true);
            }
        }
    }
}

/// What a sweep found of one kind.
#[derive(Debug)]
enum KindCount {
    Counted(u64),
    /// Part of the tree this kind is counted in could not be read: the first
    /// such path and its error.
    Failed {
        path: PathBuf,
        error: std::io::Error,
    },
}

impl Default for KindCount {
    fn default() -> Self {
        Self::Counted(0)
    }
}

impl KindCount {
    fn add_one(&mut self) {
        if let Self::Counted(count) = self {
            *count += 1;
        }
    }

    fn fail(&mut self, path: &Path, error: &std::io::Error) {
        if let Self::Counted(_) = self {
            *self = Self::Failed {
                path: path.to_path_buf(),
                error: std::io::Error::new(error.kind(), error.to_string()),
            };
        }
    }
}

/// One sweep's count of each kind.
#[derive(Debug, Default)]
struct CacheTally {
    snapshot_import_staging: KindCount,
    snapshot_transfer_binding: KindCount,
    unscoped_restore_metadata_staging: KindCount,
    suffixed_gc_staging: KindCount,
}

impl CacheTally {
    fn failed(path: &Path, error: &std::io::Error) -> Self {
        let mut tally = Self::default();
        tally.fail_all(path, error);
        tally
    }

    fn fail_all(&mut self, path: &Path, error: &std::io::Error) {
        self.snapshot_import_staging.fail(path, error);
        self.snapshot_transfer_binding.fail(path, error);
        self.unscoped_restore_metadata_staging.fail(path, error);
        self.suffixed_gc_staging.fail(path, error);
    }

    fn into_kinds(self) -> [(EarlierReleaseState, KindCount); 4] {
        [
            (
                EarlierReleaseState::SnapshotImportStaging,
                self.snapshot_import_staging,
            ),
            (
                EarlierReleaseState::SnapshotTransferBinding,
                self.snapshot_transfer_binding,
            ),
            (
                EarlierReleaseState::UnscopedRestoreMetadataStaging,
                self.unscoped_restore_metadata_staging,
            ),
            (
                EarlierReleaseState::SuffixedGcStaging,
                self.suffixed_gc_staging,
            ),
        ]
    }
}

/// A sweep in progress: the last root entry it finished, the greatest root
/// name when it started, and what it has counted so far.
#[derive(Default)]
struct CacheScan {
    after: Option<OsString>,
    end: Option<OsString>,
    tally: CacheTally,
}

impl CacheScan {
    /// Count the root entries after the last one finished, in ascending name
    /// order, until `budget` entries have been examined. Returns the sweep's
    /// tally when it reaches the sweep's end, and starts the next sweep from
    /// the beginning. A root that can't be read fails every kind and ends the
    /// sweep; so does a root that does not exist on a pass after the sweep's
    /// first. On the first pass a root that does not exist counts zero.
    fn next_pass(&mut self, cache_root: &Path, budget: usize) -> Option<CacheTally> {
        let page = match RootPage::read(
            cache_root,
            self.after.as_deref(),
            self.end.as_deref(),
            budget,
        ) {
            Ok(page) => page,
            Err(error)
                if error.kind() == std::io::ErrorKind::NotFound
                    && self.after.is_none()
                    && self.end.is_none() =>
            {
                return Some(self.finish());
            }
            Err(error) => {
                self.tally.fail_all(cache_root, &error);
                return Some(self.finish());
            }
        };
        if self.end.is_none() {
            self.end = page.greatest;
        }
        let mut examined = 0;
        let visiting = page.entries.len();
        for (index, (name, is_dir)) in page.entries.into_iter().enumerate() {
            examined += 1;
            let path = cache_root.join(&name);
            match is_dir {
                Ok(true) => examined += self.count_root_directory(&name, &path),
                Ok(false) => {}
                // An entry of unknown type could be any kind.
                Err(kind) => self.tally.fail_all(&path, &kind.into()),
            }
            self.after = Some(name);
            if examined >= budget && index + 1 < visiting {
                return None;
            }
        }
        page.exhausted.then(|| self.finish())
    }

    fn finish(&mut self) -> CacheTally {
        self.after = None;
        self.end = None;
        std::mem::take(&mut self.tally)
    }

    /// Returns the number of entries examined below `path`.
    fn count_root_directory(&mut self, name: &OsStr, path: &Path) -> usize {
        let Some(name_str) = name.to_str() else {
            return 0;
        };
        if is_snapshot_import_staging(name_str) {
            self.tally.snapshot_import_staging.add_one();
            0
        } else if crate::snapshot_restore::remote_restore_metadata_staging_sandbox_id(name)
            .is_some()
        {
            self.tally.unscoped_restore_metadata_staging.add_one();
            0
        } else if SandboxId::from_str(name_str).is_ok() {
            self.count_sandbox(path)
        } else {
            0
        }
    }

    /// `<sandbox>/`, `<sandbox>/snapshots/` and
    /// `<sandbox>/template-snapshot-staging/`, and one name lookup in each
    /// snapshot directory. Returns the number of entries enumerated.
    fn count_sandbox(&mut self, sandbox: &Path) -> usize {
        let mut examined = 0;
        for dir in [
            sandbox.to_path_buf(),
            sandbox.join(TEMPLATE_SNAPSHOT_STAGING_DIR),
        ] {
            match subdirectories(&dir) {
                Ok(listing) => {
                    examined += listing.enumerated;
                    for name in listing.names {
                        if is_suffixed_gc_staging(&name) {
                            self.tally.suffixed_gc_staging.add_one();
                        }
                    }
                }
                Err(error) => self.tally.suffixed_gc_staging.fail(&dir, &error),
            }
        }
        let snapshots = sandbox.join(pplx_space_artifact_model::SNAPSHOT_DIR_NAME);
        let listing = match subdirectories(&snapshots) {
            Ok(listing) => listing,
            Err(error) => {
                self.tally
                    .snapshot_transfer_binding
                    .fail(&snapshots, &error);
                self.tally.suffixed_gc_staging.fail(&snapshots, &error);
                return examined;
            }
        };
        examined += listing.enumerated;
        for name in listing.names {
            if is_suffixed_gc_staging(&name) {
                self.tally.suffixed_gc_staging.add_one();
                continue;
            }
            if name
                .to_str()
                .is_some_and(crate::local_artifacts::is_gc_staging_name)
            {
                continue;
            }
            if name
                .to_str()
                .is_some_and(|name| name.starts_with(ENCRYPTED_CAPTURE_STAGE_PREFIX))
            {
                continue;
            }
            let binding = snapshots.join(&name).join(TRANSFER_BINDING_FILE);
            match std::fs::symlink_metadata(&binding) {
                Ok(metadata) if metadata.is_file() => {
                    self.tally.snapshot_transfer_binding.add_one();
                }
                Ok(_) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => self.tally.snapshot_transfer_binding.fail(&binding, &error),
            }
        }
        examined
    }
}

/// The root entries one pass visits: at most `limit` of them, the first in
/// name order after `after` and up to `end`, each with whether it is a
/// directory.
struct RootPage {
    entries: Vec<(OsString, Result<bool, std::io::ErrorKind>)>,
    /// Whether no entry up to `end` follows these.
    exhausted: bool,
    /// The greatest name in the root.
    greatest: Option<OsString>,
}

impl RootPage {
    /// A root that does not exist is a `NotFound` error: [`CacheScan::next_pass`]
    /// counts it as empty on a sweep's first pass and fails the sweep on a
    /// later one.
    fn read(
        root: &Path,
        after: Option<&OsStr>,
        end: Option<&OsStr>,
        limit: usize,
    ) -> std::io::Result<Self> {
        let entries = std::fs::read_dir(root)?;
        let mut heap = BinaryHeap::new();
        let mut exhausted = true;
        let mut greatest: Option<OsString> = None;
        for entry in entries {
            let entry = entry?;
            let name = entry.file_name();
            if greatest.as_ref().is_none_or(|greatest| &name > greatest) {
                greatest = Some(name.clone());
            }
            if after.is_some_and(|after| name.as_os_str() <= after)
                || end.is_some_and(|end| name.as_os_str() > end)
            {
                continue;
            }
            let is_dir = entry
                .file_type()
                .map(|file_type| file_type.is_dir())
                .map_err(|error| error.kind());
            if heap.len() < limit {
                heap.push((name, is_dir));
            } else {
                exhausted = false;
                if let Some(mut last) = heap.peek_mut()
                    && name < last.0
                {
                    *last = (name, is_dir);
                }
            }
        }
        Ok(Self {
            entries: heap.into_sorted_vec(),
            exhausted,
            greatest,
        })
    }
}

/// A directory's subdirectories, and how many entries listing it enumerated.
struct Subdirectories {
    names: Vec<OsString>,
    enumerated: usize,
}

/// `dir`'s subdirectories; none when `dir` does not exist.
fn subdirectories(dir: &Path) -> std::io::Result<Subdirectories> {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(Subdirectories {
                names: Vec::new(),
                enumerated: 0,
            });
        }
        Err(error) => return Err(error),
    };
    let mut listing = Subdirectories {
        names: Vec::new(),
        enumerated: 0,
    };
    for entry in entries {
        let entry = entry?;
        listing.enumerated += 1;
        if entry.file_type()?.is_dir() {
            listing.names.push(entry.file_name());
        }
    }
    Ok(listing)
}

/// `.snapshot-import-<sandbox id>_<UUIDv7>`, by the name rule
/// `reclaim_abandoned_transfer_staging_entry` applies.
fn is_snapshot_import_staging(name: &str) -> bool {
    let Some((sandbox, transfer)) = name
        .strip_prefix(".snapshot-import-")
        .and_then(|ids| ids.split_once('_'))
    else {
        return false;
    };
    sandbox.parse::<SandboxId>().is_ok()
        && transfer
            .parse::<uuid::Uuid>()
            .is_ok_and(|transfer| transfer.get_version_num() == 7)
}

/// `<name>.gc-pending-<artifact id>`, GC staging with the staged name in front
/// of the marker.
fn is_suffixed_gc_staging(name: &OsStr) -> bool {
    name.to_str().is_some_and(|name| {
        crate::local_artifacts::gc_staging_id(name).is_some()
            && name
                .rsplit_once(crate::local_artifacts::GC_PENDING_MARKER)
                .is_some_and(|(staged, _)| !staged.is_empty())
    })
}

#[cfg(test)]
mod tests;
