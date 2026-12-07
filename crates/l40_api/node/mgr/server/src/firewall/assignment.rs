//! The firewall assignment this node durably accepted: [`FirewallAssignments`]
//! accepts the control plane's assignments in generation order and publishes
//! each one only after its record is durable. Accepted is not installed:
//! nothing here touches nftables. Only [`FirewallAssignments::revert`], after
//! a generation's first install was refused, takes the record back.
//!
//! The record is one file, in production
//! [`NODE_MANAGER_FIREWALL_ASSIGNMENT_FILE`](pplx_space_host_layout::paths::NODE_MANAGER_FIREWALL_ASSIGNMENT_FILE)
//! beside node-manager's database. A node-manager that predates it ignores it.
//! Two files beside it, which the record's format never names, so a release
//! that predates them reads the record as before:
//! - `.fallback.json`, written before each new generation's record: what a
//!   refusal of that generation's first install reverts to, until a pass
//!   decides. One for a newer generation whose record never landed still
//!   carries the record's own unless it names the record; any other is stale.
//! - `.refused.json`: a generation refused here, by its trial or its first
//!   install, until a pass keeps it or a newer one. One no newer than the
//!   record counts only while the record is undecided.
//!
//! Either one unreadable is logged and read as absent.

use std::io::Write as _;
use std::path::{Path, PathBuf};
#[cfg(test)]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use arc_swap::ArcSwapOption;
use pplx_space_accounts::NodeId;
use pplx_space_firewall_rules_model::FirewallRuleRevision;
use pplx_space_firewall_rules_protocol::{DecodeError, decode_revision, encode_revision};
use tonic::Status;
use uuid::Uuid;

use crate::service::artifact_fs::{self, AtomicWriteError, BoundedReadError, MAX_RECORD_BYTES};

#[cfg(test)]
pub(crate) mod tests;

const RECORD_FORMAT_VERSION: u32 = 1;
const SIDECAR_FORMAT_VERSION: u32 = 1;

/// The record file; `revision` is the canonical document.
#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    format_version: u32,
    node_id: Uuid,
    generation: u64,
    revision_id: Uuid,
    revision: String,
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct FallbackFile {
    format_version: u32,
    generation: u64,
    previous: Option<Record>,
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct RefusalFile {
    format_version: u32,
    node_id: Uuid,
    generation: u64,
    revision_id: Uuid,
    error: String,
}

/// Read first, so a newer format is reported as one.
#[derive(serde::Deserialize)]
struct Format {
    format_version: u32,
}

/// An assignment as delivered: the node it names is checked, not trusted.
#[derive(Clone, Copy, Debug)]
pub struct IncomingAssignment<'a> {
    pub node_id: NodeId,
    pub generation: u64,
    pub revision_id: Uuid,
    pub document: &'a str,
}

/// One coherent accepted assignment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DesiredAssignment {
    pub node_id: NodeId,
    pub generation: u64,
    pub revision_id: Uuid,
    pub revision: FirewallRuleRevision,
}

/// What a refused first install of `generation` reverts to: the record
/// before it, or none.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Fallback {
    pub generation: u64,
    pub previous: Option<Arc<DesiredAssignment>>,
}

/// A delivered generation this node refused, with nft's error.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refusal {
    pub node_id: NodeId,
    pub generation: u64,
    pub revision_id: Uuid,
    pub error: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Reverted {
    /// The record is now this, or gone.
    To(Option<Arc<DesiredAssignment>>),
    /// The generation is no longer the undecided record, so nothing changed.
    Moved,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Acceptance {
    /// Durable and published.
    Committed,
    /// Already the accepted assignment; nothing was written.
    Replayed,
}

/// A replacement may be on disk without being durable, so neither acceptance
/// nor [`FirewallAssignments::current`] is authoritative until reopened.
#[derive(Clone, Copy, Debug, thiserror::Error)]
#[error("the firewall assignment store is unavailable until reopened")]
pub struct Unavailable;

#[derive(Debug, thiserror::Error)]
pub enum AcceptError {
    #[error("assignment is for node {incoming}, not this node {expected}")]
    WrongNode { expected: NodeId, incoming: NodeId },
    /// Permanent for this record: a node that keeps its disk under a new
    /// `NodeId` recovers only by deleting the record file, which the caller owns.
    #[error("accepted assignments are bound to node {bound}, not {expected}")]
    BoundToOtherNode { bound: NodeId, expected: NodeId },
    #[error(transparent)]
    InvalidRevision(#[from] DecodeError),
    #[error("firewall assignment record would exceed {MAX_RECORD_BYTES} bytes")]
    TooLarge,
    #[error("assignment generation {incoming} is older than accepted generation {accepted}")]
    Stale { accepted: u64, incoming: u64 },
    #[error("generation {generation} was already accepted with a different revision")]
    Conflict { generation: u64 },
    /// The record wasn't replaced; the accepted assignment is unchanged.
    #[error("failed to write the firewall assignment record: {0}")]
    Write(Status),
    /// The record was replaced but not made durable; the store is now
    /// [`Unavailable`].
    #[error("the firewall assignment record may not be durable: {0}")]
    Unsynced(Status),
    #[error(transparent)]
    Unavailable(#[from] Unavailable),
}

#[derive(Debug, thiserror::Error)]
pub enum OpenError {
    #[error("read the firewall assignment record: {0}")]
    Read(#[source] std::io::Error),
    #[error("open the firewall assignment record: {0}")]
    Open(Status),
    #[error("sync the firewall assignment record's directory: {0}")]
    Sync(#[source] std::io::Error),
    #[error("firewall assignment record exceeds {MAX_RECORD_BYTES} bytes")]
    TooLarge,
    #[error("decode the firewall assignment record: {0}")]
    Decode(#[from] serde_json::Error),
    #[error("unsupported firewall assignment record format {0}")]
    Format(u32),
    #[error("the accepted firewall assignment does not decode: {0}")]
    Revision(#[from] DecodeError),
}

pub struct FirewallAssignments {
    path: PathBuf,
    /// Spans compare, durable replace and publication, of every file.
    writer: Mutex<()>,
    current: ArcSwapOption<DesiredAssignment>,
    /// For the current generation only.
    fallback: ArcSwapOption<Fallback>,
    refusal: ArcSwapOption<Refusal>,
    unavailable: AtomicBool,
    #[cfg(test)]
    write: fn(&Path, &[u8]) -> Result<(), AtomicWriteError>,
    /// File writes and removals left before every later one fails unrun, as
    /// if node-manager stopped there.
    #[cfg(test)]
    pub(crate) crash_after: AtomicUsize,
}

impl FirewallAssignments {
    /// Loads the record at `path`; a missing file is no accepted assignment.
    /// Any other unreadable record, such as a newer format or `schema_version`
    /// after a rollback, fails and is left in place.
    ///
    /// Open one store per file, only while holding node-manager's service
    /// mutex, which keeps a second process from writing; the store's own mutex
    /// serializes acceptance within the process.
    pub fn open(path: &Path) -> Result<Self, OpenError> {
        let current = load(path)?;
        let (fallback, refusal) = load_sidecars(path, current.as_deref());
        Ok(Self {
            path: path.to_owned(),
            writer: Mutex::new(()),
            current: ArcSwapOption::new(current),
            fallback: ArcSwapOption::new(fallback),
            refusal: ArcSwapOption::new(refusal),
            unavailable: AtomicBool::new(false),
            #[cfg(test)]
            write: write_record,
            #[cfg(test)]
            crash_after: AtomicUsize::new(usize::MAX),
        })
    }

    /// A store for a record [`open`](Self::open) refused: [`Unavailable`]
    /// until a [`reopen`](Self::reopen) succeeds.
    pub fn unavailable(path: &Path) -> Self {
        Self {
            path: path.to_owned(),
            writer: Mutex::new(()),
            current: ArcSwapOption::empty(),
            fallback: ArcSwapOption::empty(),
            refusal: ArcSwapOption::empty(),
            unavailable: AtomicBool::new(true),
            #[cfg(test)]
            write: write_record,
            #[cfg(test)]
            crash_after: AtomicUsize::new(usize::MAX),
        }
    }

    /// Loads the record again as [`open`](Self::open) does, which ends
    /// [`Unavailable`]: the read makes what it reads durable first. A refusal
    /// only in memory, newer than the file's, is kept.
    pub fn reopen(&self) -> Result<(), OpenError> {
        // A writer that panicked published nothing, so the record decides.
        let _writer = self
            .writer
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let current = load(&self.path)?;
        let (fallback, refusal) = load_sidecars(&self.path, current.as_deref());
        let kept = self.refusal.load_full();
        let refusal = match (refusal, kept) {
            (Some(read), Some(kept)) if kept.generation > read.generation => Some(kept),
            (None, kept) => kept,
            (read, _) => read,
        };
        self.current.store(current);
        self.fallback.store(fallback);
        self.refusal.store(refusal);
        self.unavailable.store(false, Ordering::Release);
        Ok(())
    }

    /// The current generation's fallback while its first pass hasn't decided.
    pub fn fallback(&self) -> Option<Arc<Fallback>> {
        self.fallback.load_full()
    }

    /// The newest generation refused here, until one as new is kept.
    pub fn refusal(&self) -> Option<Arc<Refusal>> {
        self.refusal.load_full()
    }

    /// The accepted assignment, or `None` before the first one.
    pub fn current(&self) -> Result<Option<Arc<DesiredAssignment>>, Unavailable> {
        if self.unavailable.load(Ordering::Acquire) {
            return Err(Unavailable);
        }
        Ok(self.current.load_full())
    }

    /// Durably accepts `incoming` for `expected_node`, which the trusted local
    /// caller supplies. Blocks on file I/O: async callers run it through
    /// `NodeManagerService::off_runtime`, whose task node-manager drains before
    /// releasing its service mutex, so a write can't outlive ownership.
    pub fn accept(
        &self,
        expected_node: NodeId,
        incoming: IncomingAssignment<'_>,
    ) -> Result<Acceptance, AcceptError> {
        self.accept_with_limit(expected_node, incoming, MAX_RECORD_BYTES)
    }

    fn accept_with_limit(
        &self,
        expected_node: NodeId,
        incoming: IncomingAssignment<'_>,
        max_record_bytes: u64,
    ) -> Result<Acceptance, AcceptError> {
        if incoming.node_id != expected_node {
            return Err(AcceptError::WrongNode {
                expected: expected_node,
                incoming: incoming.node_id,
            });
        }
        let assignment = DesiredAssignment {
            node_id: expected_node,
            generation: incoming.generation,
            revision_id: incoming.revision_id,
            revision: decode_revision(incoming.document)?,
        };

        let _writer = self.writer.lock().map_err(|_| Unavailable)?;
        // A refused generation still names one revision.
        if let Some(refused) = self.refusal()
            && refused.generation == assignment.generation
            && refused.revision_id != assignment.revision_id
        {
            return Err(AcceptError::Conflict {
                generation: assignment.generation,
            });
        }
        let saved = self.current()?;
        if let Some(saved) = &saved {
            if saved.node_id != expected_node {
                return Err(AcceptError::BoundToOtherNode {
                    bound: saved.node_id,
                    expected: expected_node,
                });
            }
            if assignment.generation < saved.generation {
                return Err(AcceptError::Stale {
                    accepted: saved.generation,
                    incoming: assignment.generation,
                });
            }
            if assignment.generation == saved.generation {
                return if **saved == assignment {
                    Ok(Acceptance::Replayed)
                } else {
                    Err(AcceptError::Conflict {
                        generation: assignment.generation,
                    })
                };
            }
        }
        let bytes = encode_record(&assignment);
        if bytes.len() as u64 > max_record_bytes {
            return Err(AcceptError::TooLarge);
        }
        // An undecided generation is no fallback: a refusal goes back past it.
        let previous = match self.fallback() {
            Some(undecided)
                if saved.as_ref().map(|s| s.generation) == Some(undecided.generation) =>
            {
                undecided.previous.clone()
            }
            _ => saved,
        };
        let fallback = Fallback {
            generation: assignment.generation,
            previous,
        };
        self.durable(FileOp::Write(
            &sibling(&self.path, FALLBACK),
            &encode_fallback(&fallback),
        ))
        .map_err(|error| AcceptError::Write(error.into_status()))?;
        let written = self.durable(FileOp::Write(&self.path, &bytes));
        if !matches!(written, Err(AtomicWriteError::NotReplaced(_))) {
            self.fallback.store(Some(Arc::new(fallback)));
        }
        written.map_err(|error| match error {
            AtomicWriteError::NotReplaced(status) => AcceptError::Write(status),
            AtomicWriteError::NotSynced(status) => {
                self.unavailable.store(true, Ordering::Release);
                AcceptError::Unsynced(status)
            }
        })?;
        self.publish(assignment);
        Ok(Acceptance::Committed)
    }

    /// The first pass kept `generation`: drops its fallback, and any refusal
    /// no newer. A removal that fails is logged; a restart then decides again,
    /// or reads the refusal again.
    pub fn keep(&self, generation: u64) {
        let _writer = self
            .writer
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if self.refusal().is_some_and(|r| r.generation <= generation) {
            self.refusal.store(None);
            // First, so the fallback a failed removal leaves has a restart decide again.
            if !self.remove_logged(REFUSED) {
                return;
            }
        }
        if self.fallback().is_some_and(|f| f.generation == generation) {
            self.remove_logged(FALLBACK);
            self.fallback.store(None);
        }
    }

    /// Takes the record back from `generation`, whose first install nft
    /// refused with `error`, to its fallback, unless it is no longer the
    /// undecided record. The refusal is published first and stays even if a
    /// write fails; the fallback stays until the record is back, so a restart
    /// decides again.
    pub fn revert(&self, generation: u64, error: String) -> Result<Reverted, AcceptError> {
        let _writer = self.writer.lock().map_err(|_| Unavailable)?;
        let (Some(current), Some(fallback)) = (self.current()?, self.fallback()) else {
            return Ok(Reverted::Moved);
        };
        if (current.generation, fallback.generation) != (generation, generation) {
            return Ok(Reverted::Moved);
        }
        let refusal = Refusal {
            node_id: current.node_id,
            generation,
            revision_id: current.revision_id,
            error,
        };
        let bytes = encode_refusal(&refusal);
        self.refusal.store(Some(Arc::new(refusal)));
        let refused = self.durable(FileOp::Write(&sibling(&self.path, REFUSED), &bytes));
        refused.map_err(|error| AcceptError::Write(error.into_status()))?;
        let previous = fallback.previous.clone();
        let restored = match &previous {
            Some(previous) => self.durable(FileOp::Write(&self.path, &encode_record(previous))),
            None => self.durable(FileOp::Remove(&self.path)),
        };
        restored.map_err(|error| match error {
            AtomicWriteError::NotReplaced(status) => AcceptError::Write(status),
            AtomicWriteError::NotSynced(status) => {
                self.unavailable.store(true, Ordering::Release);
                AcceptError::Unsynced(status)
            }
        })?;
        self.current.store(previous.clone());
        self.fallback.store(None);
        // Stale now that the record is back.
        self.remove_logged(FALLBACK);
        Ok(Reverted::To(previous))
    }

    /// Remembers a delivery's generation that its trial refused, if newer
    /// than the record; a failed write is returned, but it is still remembered.
    pub fn refuse(&self, refusal: Refusal) -> Result<(), AcceptError> {
        let _writer = self.writer.lock().map_err(|_| Unavailable)?;
        let current = self.current()?;
        if current.is_some_and(|current| current.generation >= refusal.generation)
            || self.refusal().as_deref() == Some(&refusal)
        {
            return Ok(());
        }
        let bytes = encode_refusal(&refusal);
        self.refusal.store(Some(Arc::new(refusal)));
        self.durable(FileOp::Write(&sibling(&self.path, REFUSED), &bytes))
            .map_err(|error| AcceptError::Write(error.into_status()))
    }

    fn remove_logged(&self, suffix: &str) -> bool {
        let path = sibling(&self.path, suffix);
        let Err(error) = self.durable(FileOp::Remove(&path)) else {
            return true;
        };
        let error = error.into_status();
        tracing::warn!(path = %path.display(), %error, "firewall assignment file not removed");
        false
    }

    /// Runs one write or removal, durably.
    fn durable(&self, op: FileOp<'_>) -> Result<(), AtomicWriteError> {
        #[cfg(test)]
        if self
            .crash_after
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .is_err()
        {
            return Err(AtomicWriteError::NotReplaced(Status::unavailable(
                "injected crash",
            )));
        }
        match op {
            #[cfg(test)]
            FileOp::Write(path, bytes) if path == self.path => (self.write)(path, bytes),
            FileOp::Write(path, bytes) => write_record(path, bytes),
            FileOp::Remove(path) => remove_durable(path),
        }
    }

    /// Moves the published assignment only to a higher generation, so an older
    /// one can never replace a newer one.
    fn publish(&self, assignment: DesiredAssignment) {
        let assignment = Arc::new(assignment);
        self.current.rcu(|current| match current {
            Some(current) if current.generation >= assignment.generation => {
                Some(Arc::clone(current))
            }
            _ => Some(Arc::clone(&assignment)),
        });
    }
}

enum FileOp<'a> {
    Write(&'a Path, &'a [u8]),
    Remove(&'a Path),
}

const FALLBACK: &str = "fallback";
const REFUSED: &str = "refused";

/// `firewall-assignment.json`'s `firewall-assignment.<suffix>.json`.
fn sibling(path: &Path, suffix: &str) -> PathBuf {
    path.with_extension(format!("{suffix}.json"))
}

fn load(path: &Path) -> Result<Option<Arc<DesiredAssignment>>, OpenError> {
    read_record(path)?.map(decode_record).transpose()
}

fn decode_record(record: Record) -> Result<Arc<DesiredAssignment>, OpenError> {
    Ok(Arc::new(DesiredAssignment {
        node_id: NodeId::from_uuid(record.node_id),
        generation: record.generation,
        revision_id: record.revision_id,
        revision: decode_revision(&record.revision)?,
    }))
}

/// The record's fallback, if for its generation, and a refusal for its node.
fn load_sidecars(
    path: &Path,
    current: Option<&DesiredAssignment>,
) -> (Option<Arc<Fallback>>, Option<Arc<Refusal>>) {
    let fallback = read_sidecar(&sibling(path, FALLBACK), |bytes| {
        let file: FallbackFile = serde_json::from_slice(bytes)?;
        let previous = file.previous.map(decode_record).transpose()?;
        Ok((
            file.format_version,
            Fallback {
                generation: file.generation,
                previous,
            },
        ))
    });
    let fallback = fallback.and_then(|f| {
        let current = current?;
        if f.generation == current.generation {
            return Some(f);
        }
        // A newer generation's whose record never landed, which carried an
        // undecided record's own fallback forward.
        let carried = f.generation > current.generation && f.previous.as_deref() != Some(current);
        carried.then_some(Fallback {
            generation: current.generation,
            previous: f.previous,
        })
    });
    let refusal = read_sidecar(&sibling(path, REFUSED), |bytes| {
        let file: RefusalFile = serde_json::from_slice(bytes)?;
        Ok((
            file.format_version,
            Refusal {
                node_id: NodeId::from_uuid(file.node_id),
                generation: file.generation,
                revision_id: file.revision_id,
                error: file.error,
            },
        ))
    });
    // One no newer than the record holds only while the record is undecided.
    let refusal = refusal.filter(|r| {
        current.is_none_or(|c| {
            let undecided = fallback
                .as_ref()
                .is_some_and(|f| f.generation == c.generation);
            c.node_id == r.node_id && (r.generation > c.generation || undecided)
        })
    });
    (fallback.map(Arc::new), refusal.map(Arc::new))
}

fn read_sidecar<T>(
    path: &Path,
    decode: impl FnOnce(&[u8]) -> Result<(u32, T), OpenError>,
) -> Option<T> {
    let read = match read_bounded_record(path, 2 * MAX_RECORD_BYTES) {
        Ok(None) => return None,
        Ok(Some(bytes)) => decode(&bytes).and_then(|(version, read)| match version {
            SIDECAR_FORMAT_VERSION => Ok(read),
            other => Err(OpenError::Format(other)),
        }),
        Err(error) => Err(error),
    };
    read.inspect_err(|error| {
        tracing::warn!(path = %path.display(), %error, "firewall assignment file unreadable; ignored");
    })
    .ok()
}

fn record(assignment: &DesiredAssignment) -> Record {
    Record {
        format_version: RECORD_FORMAT_VERSION,
        node_id: assignment.node_id.as_uuid(),
        generation: assignment.generation,
        revision_id: assignment.revision_id,
        revision: encode_revision(&assignment.revision),
    }
}

fn encode_record(assignment: &DesiredAssignment) -> Vec<u8> {
    to_json(&record(assignment))
}

fn encode_fallback(fallback: &Fallback) -> Vec<u8> {
    to_json(&FallbackFile {
        format_version: SIDECAR_FORMAT_VERSION,
        generation: fallback.generation,
        previous: fallback.previous.as_deref().map(record),
    })
}

fn encode_refusal(refusal: &Refusal) -> Vec<u8> {
    to_json(&RefusalFile {
        format_version: SIDECAR_FORMAT_VERSION,
        node_id: refusal.node_id.as_uuid(),
        generation: refusal.generation,
        revision_id: refusal.revision_id,
        error: refusal.error.clone(),
    })
}

fn to_json(value: &impl serde::Serialize) -> Vec<u8> {
    match serde_json::to_vec(value) {
        Ok(bytes) => bytes,
        // Integers, UUIDs and strings always serialize.
        Err(error) => unreachable!("firewall assignment file serialization failed: {error}"),
    }
}

/// Absence is checked by name, then the record is opened beneath its pinned
/// parent without following links, as the write publishes it. The parent is
/// synced first: a rename whose directory sync failed, or never ran, is only
/// trusted once it is durable.
fn read_record(path: &Path) -> Result<Option<Record>, OpenError> {
    let Some(bytes) = read_bounded_record(path, MAX_RECORD_BYTES)? else {
        return Ok(None);
    };
    let Format { format_version } = serde_json::from_slice(&bytes)?;
    if format_version != RECORD_FORMAT_VERSION {
        return Err(OpenError::Format(format_version));
    }
    Ok(Some(serde_json::from_slice(&bytes)?))
}

fn read_bounded_record(path: &Path, max_bytes: u64) -> Result<Option<Vec<u8>>, OpenError> {
    match std::fs::symlink_metadata(path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(source) => return Err(OpenError::Read(source)),
        Ok(_) => {}
    }
    artifact_fs::read_bounded(path, max_bytes, true)
        .map(Some)
        .map_err(|error| match error {
            BoundedReadError::Open(status) => OpenError::Open(status),
            BoundedReadError::Sync(source) => OpenError::Sync(source),
            BoundedReadError::Read(source) => OpenError::Read(source),
            BoundedReadError::TooLarge => OpenError::TooLarge,
        })
}

/// Unlink beneath the pinned parent, then the parent's `sync_all`; an absent
/// file is removed.
fn remove_durable(path: &Path) -> Result<(), AtomicWriteError> {
    use nix::unistd::{UnlinkatFlags, unlinkat};
    let (parent, name) = artifact_fs::parent(path).map_err(AtomicWriteError::NotReplaced)?;
    match unlinkat(&parent, name, UnlinkatFlags::NoRemoveDir) {
        Ok(()) | Err(nix::errno::Errno::ENOENT) => {}
        Err(errno) => {
            return Err(AtomicWriteError::NotReplaced(Status::unavailable(format!(
                "remove {}: {errno}",
                path.display()
            ))));
        }
    }
    parent.sync_all().map_err(|error| {
        AtomicWriteError::NotSynced(Status::unavailable(format!(
            "sync {}'s directory: {error}",
            path.display()
        )))
    })
}

/// Temp file, `sync_all`, rename, parent `sync_all`.
fn write_record(path: &Path, bytes: &[u8]) -> Result<(), AtomicWriteError> {
    artifact_fs::write_durable_atomic(path, |file| {
        (&*file).write_all(bytes).map_err(|error| {
            Status::unavailable(format!("write firewall assignment record: {error}"))
        })
    })
    .map(drop)
}
