//! The long part of a step, which runs with no lock, and the gate that bounds
//! the helpers on one machine.

use std::collections::BTreeMap;
use std::fs;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};

use uuid::Uuid;

use crate::ports::{
    BuildOutcome, BuildRequest, ClearRequest, Helper, RegisterOutcome, Registry, RegistryOutcome,
    RegistryRequest, UploadOutcome, UploadRequest, Uploader,
};

/// Bounds how many helpers run at a time. Make one and hand it to the merge
/// of each volume.
#[derive(Debug)]
pub struct HelperGate {
    limit: usize,
    running: AtomicUsize,
}

impl HelperGate {
    pub fn new(limit: NonZeroUsize) -> Arc<Self> {
        Arc::new(Self {
            limit: limit.get(),
            running: AtomicUsize::new(0),
        })
    }

    pub(crate) fn try_enter(self: &Arc<Self>) -> Option<GatePermit> {
        self.running
            .try_update(Ordering::AcqRel, Ordering::Acquire, |running| {
                (running < self.limit).then_some(running + 1)
            })
            .ok()
            .map(|_| GatePermit(Arc::clone(self)))
    }
}

impl Default for HelperGate {
    /// A gate for one helper.
    fn default() -> Self {
        Self {
            limit: 1,
            running: AtomicUsize::new(0),
        }
    }
}

#[derive(Debug)]
pub(crate) struct GatePermit(Arc<HelperGate>);

impl Drop for GatePermit {
    fn drop(&mut self) {
        self.0.running.fetch_sub(1, Ordering::AcqRel);
    }
}

/// The directories with a build act of this process that was neither run to
/// its end nor dropped, so whose helper can still write there. It is for the
/// whole process, as a directory can be opened again while such an act lives.
static BUILDS: Mutex<BTreeMap<PathBuf, Weak<()>>> = Mutex::new(BTreeMap::new());

/// Held by a build act until its helper is over.
#[derive(Debug)]
pub(crate) struct BuildClaim {
    _alive: Arc<()>,
}

fn builds() -> MutexGuard<'static, BTreeMap<PathBuf, Weak<()>>> {
    // Every change of the map is one call, so it is whole after a panic.
    BUILDS.lock().unwrap_or_else(PoisonError::into_inner)
}

/// One name for a directory, however its path is spelled.
fn directory_key(directory: &Path) -> PathBuf {
    fs::canonicalize(directory).unwrap_or_else(|_| directory.to_owned())
}

pub(crate) fn is_building(directory: &Path) -> bool {
    // Before the lock, as the file system can be slow.
    let key = directory_key(directory);
    builds()
        .get(&key)
        .is_some_and(|alive| alive.strong_count() > 0)
}

/// `None` while another build act of the directory lives.
pub(crate) fn claim_build(directory: &Path) -> Option<BuildClaim> {
    let key = directory_key(directory);
    let mut builds = builds();
    builds.retain(|_, alive| alive.strong_count() > 0);
    if builds.contains_key(&key) {
        return None;
    }
    let alive = Arc::new(());
    builds.insert(key, Arc::downgrade(&alive));
    Some(BuildClaim { _alive: alive })
}

/// Held by an act and by its result. When the last holder goes, the act is no
/// longer in flight and its place at the gate is free.
#[derive(Debug)]
pub(crate) struct Ticket {
    pub(crate) _permit: Option<GatePermit>,
    /// The ids of the list that a build with a least gain was planned on.
    pub(crate) gain_list: Option<Vec<Uuid>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ActKind {
    /// Long: the helper reads the run and writes the merged file.
    Build(BuildRequest),
    /// A call to the control plane.
    Register(RegistryCall),
    /// Long: the merged file goes to the store.
    Upload(UploadRequest),
    /// A call to the control plane, for a dropped job.
    Clear(ClearCall),
}

/// The owned form of [`RegistryRequest`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegistryCall {
    pub volume: Uuid,
    pub attachment: Uuid,
    pub fence: u64,
    pub run: Vec<Uuid>,
    pub merged: Uuid,
    pub size: u64,
    pub sha256: String,
}

impl RegistryCall {
    fn request(&self) -> RegistryRequest<'_> {
        RegistryRequest {
            volume: self.volume,
            fence: self.fence,
            run: &self.run,
            merged: self.merged,
            size: self.size,
            attachment: self.attachment,
            sha256: &self.sha256,
        }
    }
}

/// The owned form of [`ClearRequest`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClearCall {
    pub volume: Uuid,
    pub fence: u64,
    pub run: Vec<Uuid>,
    pub merged: Uuid,
}

impl ClearCall {
    fn request(&self) -> ClearRequest<'_> {
        ClearRequest {
            volume: self.volume,
            fence: self.fence,
            run: &self.run,
            merged: self.merged,
        }
    }
}

/// The next thing to do, as [`crate::VolumeMerge::decide`] gave it. Run it
/// with no lock held, then give the result to
/// [`crate::VolumeMerge::commit`].
#[derive(Debug)]
pub struct Act {
    pub(crate) kind: ActKind,
    pub(crate) ticket: Arc<Ticket>,
    /// Set for a build.
    pub(crate) claim: Option<BuildClaim>,
}

impl Act {
    pub fn kind(&self) -> &ActKind {
        &self.kind
    }

    pub async fn run<H, R, U>(self, helper: &H, registry: &R, uploader: &U) -> Done
    where
        H: Helper,
        R: Registry,
        U: Uploader,
    {
        let outcome = match &self.kind {
            ActKind::Build(request) => Outcome::Build(helper.build(request).await),
            ActKind::Register(call) => Outcome::Register(registry.register(call.request()).await),
            ActKind::Upload(request) => Outcome::Upload(uploader.upload(request).await),
            ActKind::Clear(call) => Outcome::Clear(registry.clear(call.request()).await),
        };
        // The helper is over. A cancelled or panicked run frees the claim by
        // dropping the act.
        drop(self.claim);
        Done {
            outcome,
            ticket: self.ticket,
        }
    }
}

#[derive(Debug)]
pub(crate) enum Outcome {
    Build(BuildOutcome),
    Register(RegisterOutcome),
    Upload(UploadOutcome),
    Clear(RegistryOutcome),
}

/// The result of an [`Act`].
#[derive(Debug)]
pub struct Done {
    pub(crate) outcome: Outcome,
    pub(crate) ticket: Arc<Ticket>,
}
