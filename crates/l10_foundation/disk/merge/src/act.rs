//! The long part of a step, which runs with no lock, and the gate that bounds
//! the helpers on one machine.

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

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
    pub fence: u64,
    pub run: Vec<Uuid>,
    pub merged: Uuid,
    pub size: u64,
}

impl RegistryCall {
    fn request(&self) -> RegistryRequest<'_> {
        RegistryRequest {
            volume: self.volume,
            fence: self.fence,
            run: &self.run,
            merged: self.merged,
            size: self.size,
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
