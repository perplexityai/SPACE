//! Build admission: whether `StartBuild` may enqueue new work.
//!
//! Two independent reasons close admission. Process shutdown (SIGTERM) is
//! one-way and also stops queue pickup in [`crate::run`]. The operator drain
//! used for builder replacement only closes admission: jobs already accepted
//! keep running, so the node's queue empties on its own while status reads
//! keep answering. The operator drain is persisted as a marker file beside the
//! job store, so a restarted build-manager on a draining node stays draining.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::{PoisonError, RwLock, RwLockReadGuard};

/// Suffix appended to the build-manager database path to name the operator
/// drain marker (for example `build-manager.db.draining`).
pub const DRAIN_MARKER_SUFFIX: &str = ".draining";

/// Where the operator drain marker for the job store at `db_path` lives.
pub fn drain_marker_path(db_path: &Path) -> PathBuf {
    let mut path = db_path.as_os_str().to_owned();
    path.push(DRAIN_MARKER_SUFFIX);
    PathBuf::from(path)
}

/// Why an operator drain change was refused.
#[derive(Debug, thiserror::Error)]
pub enum SetDrainingError {
    /// Shutdown already closed admission for good.
    #[error("build-manager is shutting down; admission cannot be reopened")]
    ShuttingDown,
    /// The marker could not be written or removed. Admission stays closed.
    #[error("persist build-manager drain marker {path}: {source}")]
    Persist {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct AdmissionState {
    pub(crate) operator_draining: bool,
    /// The operator drain is durable: its marker is on disk, or the gate has
    /// no marker to write. A drain whose marker write failed still closes
    /// admission but is not durable, since a restart would reopen it.
    pub(crate) drain_persisted: bool,
    pub(crate) shutting_down: bool,
    /// Bumped by every change, so a reader that snapshots the state twice can
    /// tell whether a drain, undrain or shutdown happened in between.
    pub(crate) epoch: u64,
}

impl AdmissionState {
    pub(crate) fn closed(self) -> bool {
        self.operator_draining || self.shutting_down
    }

    /// Whether the node is fenced for retirement: an operator drain that a
    /// restart keeps. Shutdown alone is not, because the next build-manager
    /// on the node opens admission again.
    pub(crate) fn retirement_fenced(self) -> bool {
        self.operator_draining && self.drain_persisted
    }
}

/// The admission gate. `StartBuild` holds a read guard from its check
/// through its enqueue, and every change takes the write lock, so once a
/// change that closes admission returns no submission that saw it open can
/// still be enqueued.
pub(crate) struct Admission {
    state: RwLock<AdmissionState>,
    marker: Option<PathBuf>,
}

impl Admission {
    /// An unpersisted gate, open until closed.
    #[cfg(test)]
    pub(crate) fn in_memory() -> Self {
        Self {
            state: RwLock::new(AdmissionState::default()),
            marker: None,
        }
    }

    /// A gate persisted at `marker`; starts closed when the marker exists.
    pub(crate) fn persisted(marker: PathBuf) -> io::Result<Self> {
        let operator_draining = marker.try_exists()?;
        if operator_draining {
            tracing::warn!(
                marker = %marker.display(),
                "build-manager starting in operator drain; new builds are refused"
            );
        }
        // A marker left by a drain whose sync failed may exist without being
        // durable, so the successor confirms it before it reports drained. A
        // failed confirmation still keeps admission closed.
        let drain_persisted = operator_draining && confirm_marker(&marker).is_ok();
        if operator_draining && !drain_persisted {
            tracing::warn!(
                marker = %marker.display(),
                "could not confirm the drain marker is durable; reissue drain before retiring the node"
            );
        }
        Ok(Self {
            state: RwLock::new(AdmissionState {
                operator_draining,
                drain_persisted,
                shutting_down: false,
                epoch: 0,
            }),
            marker: Some(marker),
        })
    }

    /// Whether the drain marker is durably on disk now. Processes that share
    /// a store share one marker, so a peer's undrain removes this process's
    /// fence too, and a peer's interrupted drain can leave an unsynced
    /// replacement; each read syncs the marker and its directory rather than
    /// trusting existence. A gate with no marker answers `true`.
    pub(crate) fn marker_present(&self) -> io::Result<bool> {
        let Some(marker) = self.marker.as_deref() else {
            return Ok(true);
        };
        match confirm_marker(marker) {
            Ok(()) => Ok(true),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(error),
        }
    }

    pub(crate) fn read_gate(&self) -> RwLockReadGuard<'_, AdmissionState> {
        self.state.read().unwrap_or_else(PoisonError::into_inner)
    }

    /// A copy of the current state; the read guard is released on return.
    pub(crate) fn snapshot(&self) -> AdmissionState {
        *self.read_gate()
    }

    pub(crate) fn begin_shutdown(&self) {
        let mut state = self.state.write().unwrap_or_else(PoisonError::into_inner);
        state.epoch += 1;
        state.shutting_down = true;
    }

    /// Closing takes effect in memory before the marker is written, and
    /// reopening removes the marker before it takes effect, so a persistence
    /// failure always leaves admission closed.
    pub(crate) fn set_operator_draining(&self, draining: bool) -> Result<(), SetDrainingError> {
        let mut state = self.state.write().unwrap_or_else(PoisonError::into_inner);
        state.epoch += 1;
        if draining {
            state.operator_draining = true;
            let result = self.persist(true);
            state.drain_persisted = result.is_ok();
            result
        } else {
            if state.shutting_down {
                return Err(SetDrainingError::ShuttingDown);
            }
            // The fence is dropped before the marker is touched: a removal
            // that fails partway (unlinked, directory not synced) leaves
            // admission closed but never a stale retirement verdict.
            state.drain_persisted = false;
            self.persist(false)?;
            state.operator_draining = false;
            Ok(())
        }
    }

    fn persist(&self, draining: bool) -> Result<(), SetDrainingError> {
        let Some(marker) = &self.marker else {
            return Ok(());
        };
        let result = if draining {
            write_marker(marker)
        } else {
            remove_marker(marker)
        };
        result.map_err(|source| SetDrainingError::Persist {
            path: marker.clone(),
            source,
        })
    }
}

fn write_marker(marker: &Path) -> io::Result<()> {
    let file = std::fs::File::create(marker)?;
    file.sync_all()?;
    sync_parent(marker)
}

fn confirm_marker(marker: &Path) -> io::Result<()> {
    std::fs::File::open(marker)?.sync_all()?;
    sync_parent(marker)
}

fn remove_marker(marker: &Path) -> io::Result<()> {
    match std::fs::remove_file(marker) {
        // An earlier removal may have unlinked the marker and then failed to
        // sync, so a retry syncs the directory before it reports success.
        Ok(()) => sync_parent(marker),
        Err(error) if error.kind() == io::ErrorKind::NotFound => sync_parent(marker),
        Err(error) => Err(error),
    }
}

/// A relative marker with no directory part lives in the current directory,
/// so that directory is the one whose entry has to reach disk.
fn sync_parent(path: &Path) -> io::Result<()> {
    match path.parent() {
        Some(parent) if parent.as_os_str().is_empty() => std::fs::File::open(".")?.sync_all(),
        Some(parent) => std::fs::File::open(parent)?.sync_all(),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests;
