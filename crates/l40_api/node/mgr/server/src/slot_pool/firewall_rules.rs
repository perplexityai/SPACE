//! Installs the accepted assignment as the owned firewall table in one
//! existing slot's sandbox namespace, and reports what a fresh readback showed. A
//! local operation: nothing here schedules, retries or admits traffic.

use std::fs::File;
use std::io;
use std::os::unix::fs::MetadataExt as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use pplx_space_accounts::NodeId;
use pplx_space_firewall_rules_model::FirewallRuleRevision;
use uuid::Uuid;

use super::db::query_record_by_slot;
use super::reset::{RulesNotStarted, SlotGuard};
use super::{NetworkPool, SlotHealth, SlotRecord, SlotState, SlotStoreError};
use crate::firewall::assignment::{DesiredAssignment, FirewallAssignments, Unavailable};
use crate::firewall::rules::install::{InstallOutcome, create_with, install_with};
use crate::firewall::rules::trial::{Trial, trial_with};
use crate::firewall::rules::verify::{Read, Verification, read_with, verify_with};
use crate::firewall::rules::{Nft, nft, render};
use crate::net::SlotInfo;

pub mod observe;
#[cfg(test)]
pub(crate) mod tests;

/// Longest install error a report carries, so 16,384 slots stay well inside
/// a 4 MiB message; the report store keeps no more.
pub const MAX_INSTALL_ERROR_BYTES: usize = 128;

#[derive(Clone, Debug)]
pub struct SlotFirewallRequest {
    pub node_id: NodeId,
    pub generation: u64,
    pub slot_id: u32,
    /// When set, a slot or namespace that isn't this target is `Changed`.
    pub expected: Option<SlotTarget>,
    /// Reads the table first, and submits only if that isn't a match: a
    /// create where it found none, otherwise a replace.
    pub skip_matching: bool,
}

/// The occupant of a slot, as discovered or as an attempt reached it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SlotTarget {
    pub slot_generation: u64,
    pub sandbox_id: Option<String>,
    /// Unset until an attempt pinned it.
    pub namespace: Option<NamespaceIdentity>,
}

impl SlotTarget {
    fn of(info: &SlotInfo) -> Self {
        Self {
            slot_generation: info.generation,
            sandbox_id: (!info.sandbox_id.is_empty()).then(|| info.sandbox_id.clone()),
            namespace: None,
        }
    }

    /// The same occupant, whatever namespace either pinned.
    pub(crate) fn same_occupant(&self, other: &SlotTarget) -> bool {
        (self.slot_generation, &self.sandbox_id) == (other.slot_generation, &other.sandbox_id)
    }
}

#[derive(Debug)]
pub enum SlotFirewallReport {
    /// Nothing was submitted to nft.
    NotRun(NotRun),
    Attempted(Box<SlotFirewallAttempt>),
}

#[derive(Debug, thiserror::Error)]
pub enum NotRun {
    #[error(transparent)]
    Assignment(#[from] NotRunnable),
    #[error(transparent)]
    Store(#[from] SlotStoreError),
    #[error("the network slot does not exist")]
    NoSlot,
    #[error("the network slot is {state}/{health}, not a healthy ready or a leased slot")]
    Ineligible {
        state: SlotState,
        health: SlotHealth,
    },
    /// The holder may be an older generation's apply, so retry until this
    /// request applies or a newer generation supersedes it.
    #[error("the network slot is owned by other work")]
    Busy,
    #[error("the network slot changed before it was owned")]
    Changed,
    #[error("cannot pin the sandbox network namespace: {0}")]
    Namespace(#[source] io::Error),
    #[error("node-manager is shutting down")]
    ShuttingDown,
}

#[derive(Clone, Copy, Debug, thiserror::Error)]
pub enum NotRunnable {
    #[error(transparent)]
    Unavailable(#[from] Unavailable),
    #[error("no firewall assignment is accepted")]
    NoAssignment,
    #[error("the accepted firewall assignment is for node {accepted}")]
    WrongNode { accepted: NodeId },
    #[error("firewall assignment generation {accepted} is accepted instead")]
    NotCurrent { accepted: u64 },
}

/// Why a readback no longer describes what is current.
#[derive(Debug)]
pub enum Stale {
    Assignment(NotRunnable),
    Slot,
    SlotStore(SlotStoreError),
    /// What the slot's namespace entry names now.
    Namespace(io::Result<NamespaceIdentity>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct NamespaceIdentity {
    pub device: u64,
    pub inode: u64,
}

/// One submission to one pinned namespace and what it then listed, labelled
/// with the assignment and slot it was made for.
#[derive(Debug)]
pub struct SlotFirewallAttempt {
    /// Taken as the attempt starts, under the slot's ownership, so a later
    /// attempt on the slot has a higher one.
    pub sequence: u64,
    pub node_id: NodeId,
    pub assignment_generation: u64,
    pub revision_id: Uuid,
    pub slot_id: u32,
    pub slot_generation: u64,
    pub sandbox_id: Option<String>,
    pub namespace: NamespaceIdentity,
    /// Diagnostic only; `readback` is the evidence. Unset when the table
    /// already matched, so nothing was submitted.
    pub submitted: Option<InstallOutcome>,
    pub readback: Verification,
    pub current: Result<(), Stale>,
}

impl SlotFirewallAttempt {
    /// The pinned namespace listed exactly this revision, and the assignment,
    /// slot and namespace entry were still the attempted ones as of the final
    /// check. It admits no traffic; a later reader revalidates.
    pub fn verified(&self) -> bool {
        self.readback == Verification::Match && self.current.is_ok()
    }

    /// nft's error, cut to [`MAX_INSTALL_ERROR_BYTES`], when the submission
    /// failed or never reported and the readback then didn't match.
    pub fn refused(&self) -> Option<String> {
        let mut error = match &self.submitted {
            Some(InstallOutcome::Rejected { stderr }) => stderr.clone(),
            Some(InstallOutcome::Unknown { error }) => error.to_string(),
            Some(InstallOutcome::Committed) | None => return None,
        };
        if self.readback == Verification::Match {
            return None;
        }
        cut_install_error(&mut error);
        Some(error)
    }
}

/// Cuts nft's `error` to [`MAX_INSTALL_ERROR_BYTES`] on a character boundary.
pub(crate) fn cut_install_error(error: &mut String) {
    error.truncate(error.floor_char_boundary(MAX_INSTALL_ERROR_BYTES));
}

/// What the operation reaches beyond the pool and nft; tests substitute it.
pub(crate) trait SlotHost: Send + Sync + 'static {
    fn namespace_path(&self, slot: &SlotInfo) -> PathBuf;
    /// Test seam between the lookup and taking ownership.
    fn looked_up(&self) {}
    /// Test seam between an observation's last read and its final checks.
    fn observed(&self) {}
    /// Test seam after an apply releases its slot, before its caller hears.
    fn applied(&self) {}
    /// A new network namespace no sandbox can name, gone once the file drops.
    fn scratch_namespace(&self) -> io::Result<File> {
        std::thread::spawn(|| {
            nix::sched::unshare(nix::sched::CloneFlags::CLONE_NEWNET).map_err(io::Error::from)?;
            // /proc/self follows the thread-group leader, not this thread.
            File::open("/proc/thread-self/ns/net")
        })
        .join()
        .map_err(|_| io::Error::other("the namespace thread panicked"))?
    }
}

struct Live;

/// The host a production binding applies through.
pub(crate) fn live_host() -> Arc<dyn SlotHost> {
    Arc::new(Live)
}

impl SlotHost for Live {
    fn namespace_path(&self, slot: &SlotInfo) -> PathBuf {
        slot.ns_path().into()
    }
}

/// What a pool slot's create, reset or revalidation installs before the slot
/// counts as Ready.
pub(crate) struct ReadyRules {
    pub assignments: Arc<FirewallAssignments>,
    pub host: Arc<dyn SlotHost>,
    pub nft: Arc<Nft<'static>>,
    /// Told of each attempt before its slot can be persisted Ready.
    pub attempted: Box<dyn Fn(&SlotFirewallAttempt) + Send + Sync>,
}

/// Exclusive ownership of a slot at the lifecycle it was read at.
struct OwnedSlot {
    record: SlotRecord,
    _guard: SlotGuard,
}

impl NetworkPool {
    /// Installs `request`'s generation, if it is still the accepted one, in
    /// the slot's sandbox namespace and reads it back. A busy, transitional or
    /// changed slot is left alone. `Err` means the job panicked; nft may have
    /// run. While its job runs, a dynamic create skips a Ready slot it holds,
    /// and fails if every free slot is held. A caller should apply to Ready
    /// slots one at a time.
    pub async fn apply_firewall_rules(
        self: &Arc<Self>,
        assignments: &Arc<FirewallAssignments>,
        request: SlotFirewallRequest,
    ) -> Result<SlotFirewallReport, tokio::task::JoinError> {
        self.apply_firewall_rules_with(assignments, request, Arc::new(Live), Arc::new(nft))
            .await
    }

    pub(crate) async fn apply_firewall_rules_with(
        self: &Arc<Self>,
        assignments: &Arc<FirewallAssignments>,
        request: SlotFirewallRequest,
        host: Arc<dyn SlotHost>,
        nft: Arc<Nft<'static>>,
    ) -> Result<SlotFirewallReport, tokio::task::JoinError> {
        let (pool, assignments) = (self.clone(), assignments.clone());
        // Ownership is taken and released inside the tracked job, so a busy
        // pool.db cannot block the runtime and dropping this future cannot
        // release the slot while nft can still run.
        self.task_tracker
            .spawn_blocking(move || {
                let report = apply_blocking(&pool, &assignments, request, &*host, &*nft);
                host.applied();
                report
            })
            .await
    }

    /// Installs the accepted assignment in a slot about to go Ready, and
    /// reads it back; the accepted generation, if any. A failed install is
    /// only reported: the slot still goes Ready, and its launch checks it
    /// again. `Err` is a namespace that couldn't be pinned, so nft never ran
    /// and the slot isn't Ready until a retry. A revalidation names the idle
    /// `validated` generation it read, so a slot leased since is left alone,
    /// and its Ready write is fenced.
    pub(super) fn install_ready_rules(
        &self,
        slot_id: u32,
        validated: Option<u64>,
    ) -> Result<Option<u64>, RulesNotStarted> {
        let Some(rules) = self.ready_rules.get() else {
            return Ok(None);
        };
        // With none accepted, a later acceptance's pass covers the slot.
        let Some(desired) = rules.assignments.current().ok().flatten() else {
            return Ok(None);
        };
        let installed = Ok(Some(desired.generation));
        // Reported as tried so a store fault isn't charged to the slot; its
        // Ready write meets the same store.
        let Ok(Some(record)) = self.record(slot_id) else {
            return installed;
        };
        let expected = validated.map(|slot_generation| SlotTarget {
            slot_generation,
            sandbox_id: None,
            namespace: None,
        });
        let target = Target {
            record: &record,
            expected: expected.as_ref(),
            // An existing slot may already match. A created or scrubbed one
            // is replaced: `lock_ready`'s turn for a newer acceptance finds
            // the table its last turn built.
            skip_matching: validated.is_some(),
        };
        let (host, nft) = (&*rules.host, &*rules.nft);
        match attempt(self, &rules.assignments, &desired, target, host, nft) {
            SlotFirewallReport::Attempted(attempt) => (rules.attempted)(&attempt),
            SlotFirewallReport::NotRun(NotRun::Namespace(error)) => {
                return Err(RulesNotStarted(error));
            }
            SlotFirewallReport::NotRun(_) => {}
        }
        installed
    }

    /// The generation [`Self::install_ready_rules`] would install now.
    pub(super) fn ready_rules_wanted(&self) -> Option<u64> {
        let rules = self.ready_rules.get()?;
        let accepted = rules.assignments.current().ok().flatten()?;
        Some(accepted.generation)
    }

    /// Every slot an apply would take now, at the incarnation read. The pool
    /// lock is released on return, before any namespace or nft work.
    pub fn firewall_targets(&self) -> Result<Vec<(u32, SlotTarget)>, SlotStoreError> {
        let records = self.all_records()?;
        let eligible = records
            .iter()
            .filter(|record| eligible(record.state, record.health, &record.info.sandbox_id));
        Ok(eligible
            .map(|record| (record.info.slot, SlotTarget::of(&record.info)))
            .collect())
    }

    /// Tries `revision`, not yet accepted, in the first idle Ready slot it can
    /// own, as a trial; `None` if there is no idle Ready slot, and `Untested`
    /// if it can own and pin none. The slot is released on return, and its
    /// next apply reads it back first.
    pub(crate) fn prove_on_idle_slot(
        self: &Arc<Self>,
        revision: &FirewallRuleRevision,
        host: &dyn SlotHost,
        nft: &Nft<'_>,
    ) -> Result<Option<Trial>, SlotStoreError> {
        let idle: Vec<_> = self
            .all_records()?
            .into_iter()
            .filter(|record| {
                record.state == SlotState::Ready
                    && eligible(record.state, record.health, &record.info.sandbox_id)
            })
            .collect();
        if idle.is_empty() {
            return Ok(None);
        }
        for record in idle {
            let Ok(owned) = self.own(record) else {
                continue;
            };
            let path = host.namespace_path(&owned.record.info);
            let Ok((netns, _)) = pin(&path) else {
                continue;
            };
            return Ok(Some(trial_with(revision, &netns, nft)));
        }
        Ok(Some(Trial::Untested(
            "no idle slot could be owned and pinned".into(),
        )))
    }

    fn lookup_eligible(&self, slot_id: u32) -> Result<SlotRecord, NotRun> {
        let record = self.record(slot_id)?.ok_or(NotRun::NoSlot)?;
        if !eligible(record.state, record.health, &record.info.sandbox_id) {
            return Err(NotRun::Ineligible {
                state: record.state,
                health: record.health,
            });
        }
        Ok(record)
    }

    /// Takes the guard without waiting, then waits for the DB lock.
    fn own(self: &Arc<Self>, record: SlotRecord) -> Result<OwnedSlot, NotRun> {
        let guard = SlotGuard::try_acquire(self, record.info.slot).ok_or(NotRun::Busy)?;
        match self.record(record.info.slot)? {
            Some(now) if same_lifecycle(&now, &record) => Ok(OwnedSlot {
                record,
                _guard: guard,
            }),
            _ => Err(NotRun::Changed),
        }
    }

    fn record(&self, slot_id: u32) -> Result<Option<SlotRecord>, SlotStoreError> {
        let conn = self.db.lock().map_err(|_| SlotStoreError::LockPoisoned)?;
        Ok(query_record_by_slot(&conn, slot_id)?)
    }
}

/// A healthy ready slot no sandbox holds, or a leased one a sandbox does at
/// any health, since it still carries guest traffic.
fn eligible(state: SlotState, health: SlotHealth, sandbox_id: &str) -> bool {
    matches!(
        (state, health, sandbox_id.is_empty()),
        (SlotState::Ready, SlotHealth::Healthy, true) | (SlotState::Leased, _, false)
    )
}

/// The accepted assignment, if it is the one `node` asked for at `generation`.
pub(crate) fn runnable(
    current: Result<Option<Arc<DesiredAssignment>>, Unavailable>,
    node: NodeId,
    generation: u64,
) -> Result<Arc<DesiredAssignment>, NotRunnable> {
    let accepted = current?.ok_or(NotRunnable::NoAssignment)?;
    if accepted.node_id != node {
        return Err(NotRunnable::WrongNode {
            accepted: accepted.node_id,
        });
    }
    if accepted.generation != generation {
        return Err(NotRunnable::NotCurrent {
            accepted: accepted.generation,
        });
    }
    Ok(accepted)
}

/// `pid` and health change during a lease without changing its lifecycle.
fn same_lifecycle(now: &SlotRecord, owned: &SlotRecord) -> bool {
    fn key(record: &SlotRecord) -> (u32, u64, SlotState, &str) {
        let info = &record.info;
        (info.slot, info.generation, record.state, &info.sandbox_id)
    }
    key(now) == key(owned)
}

fn apply_blocking(
    pool: &Arc<NetworkPool>,
    assignments: &FirewallAssignments,
    request: SlotFirewallRequest,
    host: &dyn SlotHost,
    nft: &Nft<'_>,
) -> SlotFirewallReport {
    // As reset does, refuse new slot work once node-manager shuts down.
    if pool.shutdown_token.is_cancelled() {
        return SlotFirewallReport::NotRun(NotRun::ShuttingDown);
    }
    let owned = pool.lookup_eligible(request.slot_id).and_then(|record| {
        host.looked_up();
        pool.own(record)
    });
    let owned = match owned {
        Ok(owned) => owned,
        Err(not_run) => return SlotFirewallReport::NotRun(not_run),
    };
    // Taken under ownership, so an invocation queued behind a newer one
    // cannot reinstall an older revision. Before the target checks, so
    // superseded work reads not current rather than changed.
    let desired = match runnable(assignments.current(), request.node_id, request.generation) {
        Ok(desired) => desired,
        Err(not_runnable) => return SlotFirewallReport::NotRun(not_runnable.into()),
    };
    let target = Target {
        record: &owned.record,
        expected: request.expected.as_ref(),
        skip_matching: request.skip_matching,
    };
    attempt(pool, assignments, &desired, target, host, nft)
}

/// The slot an attempt writes, at the lifecycle its owner read.
struct Target<'a> {
    record: &'a SlotRecord,
    expected: Option<&'a SlotTarget>,
    skip_matching: bool,
}

/// Installs `desired` in the namespace of a slot its caller owns, and reads
/// it back.
fn attempt(
    pool: &NetworkPool,
    assignments: &FirewallAssignments,
    desired: &DesiredAssignment,
    target: Target<'_>,
    host: &dyn SlotHost,
    nft: &Nft<'_>,
) -> SlotFirewallReport {
    let sequence = pool
        .firewall_attempts
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let info = &target.record.info;
    let owner = SlotTarget::of(info);
    // Both checked under ownership, before nft runs.
    let expected = target.expected;
    if expected.is_some_and(|target| !target.same_occupant(&owner)) {
        return SlotFirewallReport::NotRun(NotRun::Changed);
    }
    let path = host.namespace_path(info);
    let (netns, namespace) = match pin(&path) {
        Ok(pinned) => pinned,
        Err(error) => return SlotFirewallReport::NotRun(NotRun::Namespace(error)),
    };
    if expected.is_some_and(|target| target.namespace.is_some_and(|pinned| pinned != namespace)) {
        return SlotFirewallReport::NotRun(NotRun::Changed);
    }
    let before = target
        .skip_matching
        .then(|| read_with(&desired.revision, &netns, nft));
    let construction = || render(&desired.revision);
    let submitted = match before {
        Some(Read {
            verification: Verification::Match,
            ..
        }) => None,
        // Builds the table without the replace's delete, which waits for the
        // kernel to free the old table. One made meanwhile refuses the whole
        // batch, so the readback decides, and a mismatch is remembered with
        // nft's refusal.
        Some(Read { absent: true, .. }) => Some(create_with(&construction(), &netns, nft)),
        _ => Some(install_with(&construction(), &netns, nft)),
    };
    let readback = match submitted {
        None => Verification::Match,
        Some(_) => verify_with(&desired.revision, &netns, nft),
    };
    let current = still_current(pool, assignments, desired, target.record, &path, namespace);
    SlotFirewallReport::Attempted(Box::new(SlotFirewallAttempt {
        sequence,
        node_id: desired.node_id,
        assignment_generation: desired.generation,
        revision_id: desired.revision_id,
        slot_id: info.slot,
        slot_generation: owner.slot_generation,
        sandbox_id: owner.sandbox_id,
        namespace,
        submitted,
        readback,
        current,
    }))
}

fn pin(path: &Path) -> io::Result<(File, NamespaceIdentity)> {
    let netns = File::open(path)?;
    // A deleted namespace's entry is unmounted before it is unlinked; opened
    // in between it is a plain file, so the namespace is as good as gone.
    if nix::sys::statfs::fstatfs(&netns)?.filesystem_type() != nix::sys::statfs::NSFS_MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!("{} is not a mounted namespace", path.display()),
        ));
    }
    let namespace = identity(netns.metadata())?;
    Ok((netns, namespace))
}

fn identity(metadata: io::Result<std::fs::Metadata>) -> io::Result<NamespaceIdentity> {
    metadata.map(|metadata| NamespaceIdentity {
        device: metadata.dev(),
        inode: metadata.ino(),
    })
}

/// Within one store a generation names one revision, so the generation is
/// enough to tell the assignment apart. It is read last, since the slot read
/// can wait on pool.db.
fn still_current(
    pool: &NetworkPool,
    assignments: &FirewallAssignments,
    desired: &DesiredAssignment,
    owned: &SlotRecord,
    path: &Path,
    namespace: NamespaceIdentity,
) -> Result<(), Stale> {
    match pool.record(owned.info.slot) {
        Ok(Some(now)) if same_lifecycle(&now, owned) => {}
        Ok(_) => return Err(Stale::Slot),
        Err(error) => return Err(Stale::SlotStore(error)),
    }
    unchanged(path, namespace).map_err(Stale::Namespace)?;
    runnable(assignments.current(), desired.node_id, desired.generation)
        .map_err(Stale::Assignment)?;
    Ok(())
}

/// What `path` names now, unless it is still `namespace`.
fn unchanged(
    path: &Path,
    namespace: NamespaceIdentity,
) -> Result<(), io::Result<NamespaceIdentity>> {
    match identity(std::fs::metadata(path)) {
        Ok(now) if now == namespace => Ok(()),
        now => Err(now),
    }
}
