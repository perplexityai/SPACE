//! A count of the node state under the sandbox cache root that only earlier
//! releases wrote, emitted so the code that still tolerates each kind can be
//! removed once no node holds any, and of the entries of the cache and run
//! roots whose name parses as a sandbox id but is not its canonical spelling,
//! or that are not real directories, emitted so the code's four readings of
//! "sandbox directory" can become one once no node holds any. The kinds are
//! named by their path in [`EarlierReleaseState`].
//!
//! Counting only lists directories and looks up one file name per snapshot
//! directory: it opens no file, keeps no directory open between passes and
//! takes no lock.
//!
//! A sweep visits the cache root's entries and then the run root's, each in
//! ascending name order, a pass at a time, up to the greatest name that root
//! held when its first pass read it; a name after it waits for the next sweep.
//! Between passes the sweep remembers only the name of the last root entry it
//! finished and that end. Each pass reopens one root. A cache root pass reads
//! every sandbox directory it reaches whole and stops after the root entry
//! during which the entries it visited and enumerated below the root reach
//! [`PASS_BUDGET`]; a run root pass reads nothing below the root and stops
//! after [`PASS_BUDGET`] root entries. So a pass reads one root listing once,
//! which the budget does not count, plus at most [`PASS_BUDGET`] entries and
//! one sandbox's subtree. An entry present for the whole sweep is counted
//! exactly once. Nothing writes the earlier releases' kinds any more, so a
//! sweep that counts none of one leaves none of it behind.
//!
//! A root that does not exist at its first pass of a sweep holds nothing, so
//! each kind counted in it counts zero. A root that disappears after that pass
//! fails every kind counted in it for that sweep, as an unreadable root does:
//! the entries the sweep had not reached were never counted.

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
/// A cache root pass stops after the root entry during which the entries it
/// visited and enumerated below the root reach this many, and a run root pass
/// after this many root entries.
const PASS_BUDGET: usize = 2048;

const TRANSFER_BINDING_FILE: &str = ".transfer.json";
const TEMPLATE_SNAPSHOT_STAGING_DIR: &str = "template-snapshot-staging";
/// node-manager's `capture_encrypted_instance` stages a capture in
/// `snapshots/` under this prefix, private to node-manager's uid.
const ENCRYPTED_CAPTURE_STAGE_PREFIX: &str = ".encrypted-capture-";

/// Count, sweep after sweep, until `shutdown`. A sweep starts at most every
/// [`SWEEP_INTERVAL`], runs one pass every [`PASS_INTERVAL`] and emits its
/// counts when it reaches the end of the run root. A shutdown during a pass
/// returns without waiting for it; the pass's remaining reads finish on its
/// blocking thread.
pub(crate) async fn run(cache_root: PathBuf, run_root: PathBuf, shutdown: CancellationToken) {
    let mut scan = Sweep::default();
    loop {
        let sweep_started = tokio::time::Instant::now();
        let (cache, run) = loop {
            if shutdown.is_cancelled() {
                return;
            }
            let reading = scan.root(&cache_root, &run_root).to_path_buf();
            let roots = (cache_root.clone(), run_root.clone());
            let mut pass = std::mem::take(&mut scan);
            let task = tokio::task::spawn_blocking(move || {
                let tally = pass.next_pass(&roots.0, &roots.1, PASS_BUDGET);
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
                    let error = std::io::Error::other(error);
                    break (
                        CacheTally::failed(&reading, &error),
                        SandboxNameTally::failed(&reading, &error),
                    );
                }
            }
            tokio::select! {
                _ = shutdown.cancelled() => return,
                _ = tokio::time::sleep(PASS_INTERVAL) => {}
            }
        };
        emit(
            cache
                .into_kinds()
                .into_iter()
                .chain(run.into_kinds(RUN_ROOT_NAME_KINDS)),
        );
        tokio::select! {
            _ = shutdown.cancelled() => return,
            _ = tokio::time::sleep_until(sweep_started + SWEEP_INTERVAL) => {}
        }
    }
}

fn emit(kinds: impl IntoIterator<Item = (EarlierReleaseState, KindCount)>) {
    use crate::metrics::sandbox::worker::{
        earlier_release_state_count, earlier_release_state_count_failed,
    };
    for (kind, count) in kinds {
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

/// One sweep's count of each kind in the cache root.
#[derive(Debug, Default)]
struct CacheTally {
    snapshot_import_staging: KindCount,
    snapshot_transfer_binding: KindCount,
    unscoped_restore_metadata_staging: KindCount,
    suffixed_gc_staging: KindCount,
    sandbox_names: SandboxNameTally,
}

impl CacheTally {
    fn failed(path: &Path, error: &std::io::Error) -> Self {
        let mut tally = Self::default();
        tally.fail_all(path, error);
        tally
    }

    fn fail_all(&mut self, path: &Path, error: &std::io::Error) {
        self.fail_entry_kinds(path, error);
        self.sandbox_names.fail_all(path, error);
    }

    /// The kinds a root entry of unknown type could be or hold. The sandbox
    /// name kinds are [`SandboxNameTally::count`]'s.
    fn fail_entry_kinds(&mut self, path: &Path, error: &std::io::Error) {
        self.snapshot_import_staging.fail(path, error);
        self.snapshot_transfer_binding.fail(path, error);
        self.unscoped_restore_metadata_staging.fail(path, error);
        self.suffixed_gc_staging.fail(path, error);
    }

    fn into_kinds(self) -> [(EarlierReleaseState, KindCount); 6] {
        let [noncanonical, not_directory] = self.sandbox_names.into_kinds(CACHE_ROOT_NAME_KINDS);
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
            noncanonical,
            not_directory,
        ]
    }
}

/// The sandbox name kinds of one root: its non-canonical names, then its
/// entries that are not real directories.
const CACHE_ROOT_NAME_KINDS: [EarlierReleaseState; 2] = [
    EarlierReleaseState::CacheRootNoncanonicalSandboxName,
    EarlierReleaseState::CacheRootSandboxNameNotDirectory,
];
const RUN_ROOT_NAME_KINDS: [EarlierReleaseState; 2] = [
    EarlierReleaseState::RunRootNoncanonicalSandboxName,
    EarlierReleaseState::RunRootSandboxNameNotDirectory,
];

/// One sweep's count, in one root, of the entries whose name parses as a
/// sandbox id but is not its canonical spelling, and of those that are not
/// real directories. An entry can be both.
#[derive(Debug, Default)]
struct SandboxNameTally {
    noncanonical: KindCount,
    not_directory: KindCount,
}

impl SandboxNameTally {
    fn failed(path: &Path, error: &std::io::Error) -> Self {
        let mut tally = Self::default();
        tally.fail_all(path, error);
        tally
    }

    fn fail_all(&mut self, path: &Path, error: &std::io::Error) {
        self.noncanonical.fail(path, error);
        self.not_directory.fail(path, error);
    }

    /// Count the root entry `name` at `path`, given whether it is a directory,
    /// without following a symlink.
    fn count(&mut self, name: &OsStr, is_dir: &Result<bool, std::io::ErrorKind>, path: &Path) {
        let Some((name, id)) = name
            .to_str()
            .and_then(|name| Some((name, SandboxId::from_str(name).ok()?)))
        else {
            return;
        };
        if id.to_string() != name {
            self.noncanonical.add_one();
        }
        match is_dir {
            Ok(true) => {}
            Ok(false) => self.not_directory.add_one(),
            Err(kind) => self.not_directory.fail(path, &(*kind).into()),
        }
    }

    fn into_kinds(self, kinds: [EarlierReleaseState; 2]) -> [(EarlierReleaseState, KindCount); 2] {
        let [noncanonical, not_directory] = kinds;
        [
            (noncanonical, self.noncanonical),
            (not_directory, self.not_directory),
        ]
    }
}

/// A sweep in progress: the cache root's passes, then the run root's.
#[derive(Default)]
struct Sweep {
    cache: CacheScan,
    /// The cache root's tally, once its last pass has ended.
    cache_tally: Option<CacheTally>,
    run: RunScan,
}

impl Sweep {
    /// Run the sweep's next pass. Returns both roots' tallies when the run
    /// root's last pass ends, and starts the next sweep from the beginning.
    fn next_pass(
        &mut self,
        cache_root: &Path,
        run_root: &Path,
        budget: usize,
    ) -> Option<(CacheTally, SandboxNameTally)> {
        if let Some(cache) = self.cache_tally.take() {
            match self.run.next_pass(run_root, budget) {
                Some(run) => return Some((cache, run)),
                None => self.cache_tally = Some(cache),
            }
        } else {
            self.cache_tally = self.cache.next_pass(cache_root, budget);
        }
        None
    }

    /// The root the next pass reads.
    fn root<'a>(&self, cache_root: &'a Path, run_root: &'a Path) -> &'a Path {
        if self.cache_tally.is_some() {
            run_root
        } else {
            cache_root
        }
    }
}

/// The cache root's part of a sweep in progress: the last root entry it
/// finished, the greatest root name when it started, and what it has counted
/// so far.
#[derive(Default)]
struct CacheScan {
    cursor: RootCursor,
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
        let page = match self.cursor.next_page(cache_root, budget) {
            Ok(page) => page,
            Err(error) => {
                self.tally.fail_all(cache_root, &error);
                return Some(self.finish());
            }
        };
        let mut examined = 0;
        let visiting = page.entries.len();
        for (index, (name, is_dir)) in page.entries.into_iter().enumerate() {
            examined += 1;
            let path = cache_root.join(&name);
            self.tally.sandbox_names.count(&name, &is_dir, &path);
            match is_dir {
                Ok(true) => examined += self.count_root_directory(&name, &path),
                Ok(false) => {}
                // An entry of unknown type could be or hold any of these kinds.
                Err(kind) => self.tally.fail_entry_kinds(&path, &kind.into()),
            }
            self.cursor.after = Some(name);
            if examined >= budget && index + 1 < visiting {
                return None;
            }
        }
        page.exhausted.then(|| self.finish())
    }

    fn finish(&mut self) -> CacheTally {
        self.cursor = RootCursor::default();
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

/// The run root's part of a sweep in progress: the last root entry it
/// finished, the greatest root name when its first pass read it, and what it
/// has counted so far.
#[derive(Default)]
struct RunScan {
    cursor: RootCursor,
    tally: SandboxNameTally,
}

impl RunScan {
    /// Count up to `budget` root entries after the last one finished, in
    /// ascending name order. Returns the tally when it reaches the end, and
    /// starts the next sweep from the beginning. A root that can't be read
    /// fails both kinds and ends the sweep; so does a root that does not exist
    /// on a pass after the sweep's first. On the first pass a root that does
    /// not exist counts zero.
    fn next_pass(&mut self, run_root: &Path, budget: usize) -> Option<SandboxNameTally> {
        let page = match self.cursor.next_page(run_root, budget) {
            Ok(page) => page,
            Err(error) => {
                self.tally.fail_all(run_root, &error);
                return Some(self.finish());
            }
        };
        for (name, is_dir) in page.entries {
            self.tally.count(&name, &is_dir, &run_root.join(&name));
            self.cursor.after = Some(name);
        }
        page.exhausted.then(|| self.finish())
    }

    fn finish(&mut self) -> SandboxNameTally {
        self.cursor = RootCursor::default();
        std::mem::take(&mut self.tally)
    }
}

/// Where a sweep is in one root: the last root entry it finished, and the
/// greatest name the root held at the sweep's first pass of it.
#[derive(Default)]
struct RootCursor {
    after: Option<OsString>,
    end: Option<OsString>,
}

impl RootCursor {
    /// The root entries the next pass visits: at most `limit` of them, after
    /// the last one finished and up to the end, which the sweep's first pass of
    /// the root takes. A root that does not exist on that first pass holds
    /// nothing; one that does not exist on a later pass is an error, as is one
    /// that can't be read.
    fn next_page(&mut self, root: &Path, limit: usize) -> std::io::Result<RootPage> {
        let mut page = match RootPage::read(root, self.after.as_deref(), self.end.as_deref(), limit)
        {
            Err(error)
                if error.kind() == std::io::ErrorKind::NotFound
                    && self.after.is_none()
                    && self.end.is_none() =>
            {
                RootPage::missing()
            }
            page => page?,
        };
        if self.end.is_none() {
            self.end = page.greatest.take();
        }
        Ok(page)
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
    /// What a root that does not exist holds.
    fn missing() -> Self {
        Self {
            entries: Vec::new(),
            exhausted: true,
            greatest: None,
        }
    }

    /// A root that does not exist is a `NotFound` error, which
    /// [`RootCursor::next_page`] reads as empty on the root's first pass of a
    /// sweep.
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
