//! The steps of one volume's merge. Every method here is short and is meant to
//! run under the caller's lock for the volume. The long work is in [`Act`].

use std::io;
use std::num::NonZeroU32;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Weak};

use tokio::sync::watch;
use uuid::Uuid;

use crate::act::{Act, ActKind, ClearCall, Done, HelperGate, Outcome, RegistryCall, Ticket};
use crate::job::{self, Built, Job, Stage, State, merged_file_name};
use crate::pick::{Layer, PickError, Settings, pick_run};
use crate::ports::{
    BuildOutcome, BuildRequest, LayerIds, RegistryOutcome, SourceLayer, UploadOutcome,
    UploadRequest,
};

/// One layer of the caller's list, which is oldest first. The last one is the
/// newest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListLayer {
    pub id: Uuid,
    /// Bytes of the layer's file.
    pub size: u64,
    /// A checkpoint names this layer.
    pub holds_point: bool,
    /// Plain name of the file in the volume's directory, if there is one.
    pub file: Option<String>,
    /// Key of the layer in the store, if there is one.
    pub key: Option<String>,
}

impl From<&ListLayer> for Layer {
    fn from(layer: &ListLayer) -> Self {
        Self {
            id: layer.id,
            size: layer.size,
            holds_point: layer.holds_point,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Config {
    /// What steers the pick of a run.
    pub pick: Settings,
    /// A job is dropped when one of its steps failed this many times. The
    /// clear of a dropped job has no limit.
    pub max_tries: NonZeroU32,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            pick: Settings::default(),
            max_tries: NonZeroU32::MIN.saturating_add(4),
        }
    }
}

/// A stored merged layer, to take the place of its run at a seal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Offer {
    /// The layers that the merged layer replaces, oldest first.
    pub run: Vec<Uuid>,
    pub merged: Uuid,
    pub size: u64,
    /// Plain name of the merged file in the volume's directory.
    pub file: String,
    /// SHA-256 of the whole merged file as 64 lower-case hex characters, as
    /// the helper gave it. This crate checks its form, not its value.
    pub digest: String,
    pub key: String,
}

/// What a caller that waits for a merged layer needs to know.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    /// No job, or a dropped one, which will not give a layer.
    NoJob,
    Working(Step),
    /// The merged layer is stored: [`VolumeMerge::ready_merge`] gives it.
    Ready,
}

/// The step that a job which is not ready yet is at.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Step {
    Planned,
    Built,
    Registered,
}

/// The answer of [`VolumeMerge::decide`].
#[derive(Debug)]
pub enum Decision {
    /// Run this with no lock held, then commit its result.
    Act(Act),
    /// There is no job, and the list has no run to merge.
    NoRun,
    /// The job waits for a helper of another volume to end.
    GateFull,
    /// The job's act is still in flight.
    InFlight,
    /// The merged layer is stored and waits for a seal.
    Ready,
    /// This call ended a dropped job. The next one may plan a new job.
    Dropped,
}

fn status_of(job: Option<&Job>) -> Status {
    match job.map(Job::stage) {
        None | Some(Stage::Dropping) => Status::NoJob,
        Some(Stage::Planned) => Status::Working(Step::Planned),
        Some(Stage::Built) => Status::Working(Step::Built),
        Some(Stage::Registered) => Status::Working(Step::Registered),
        Some(Stage::Stored | Stage::Offered) => Status::Ready,
    }
}

/// What [`VolumeMerge::commit`] did with a result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Committed {
    /// The job went one step on.
    Advanced,
    /// The step failed and will be tried again.
    Retry { tries: u32, reason: String },
    /// The job is dropped, for this reason. It may still need a clear.
    Dropped { reason: String },
    /// The result was thrown away: its job was dropped meanwhile, it is of
    /// an act of another object (an older one of this directory, or another
    /// volume's), or it does not fit the stage of the job. When this ends a
    /// dropped job of this object, its merged file is removed. A merged file
    /// of an older object's job is not removed by it.
    Discarded,
    /// The clear of a dropped job is over. `refused` holds the reason if the
    /// control plane said no.
    Cleared { refused: Option<String> },
}

/// What [`VolumeMerge::take_up`] found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TakeUp {
    NoJob,
    /// The job goes on from this stage. An offered job whose run is still in
    /// the list is stored again.
    Goes(Stage),
    /// The offered layer is in the list: the job is over.
    Adopted(Uuid),
    /// The run is no longer whole in the list, or the job was being dropped.
    Dropped,
}

/// What [`discard`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Discarded {
    NoJob,
    /// The file could not be read as a job and is gone. A merged file or a row
    /// of that job stays.
    Removed,
    /// The job is now dropped: take it up and run its steps.
    Dropping,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Pick(#[from] PickError),
    #[error("the volume already has a merge job")]
    JobExists,
    #[error("the job file is broken: {reason}")]
    BrokenJob { reason: String },
    #[error("the job file has version {version}, which is not known")]
    UnknownVersion { version: u64 },
    #[error("the job file is of another volume, {found}")]
    OtherVolume { found: Uuid },
    #[error("a cut while the merged layer is offered")]
    CutWhileOffered,
    #[error("a drop while the merged layer is offered")]
    DropWhileOffered,
    #[error("layer {merged} is not the offered one")]
    NotOffered { merged: Uuid },
    #[error("the list holds neither the offered layer {merged} nor its whole run")]
    OfferLost { merged: Uuid },
    #[error("the list holds layer {merged}, which was never offered")]
    MergedNotOffered { merged: Uuid },
    #[error("{what}")]
    Io {
        what: &'static str,
        #[source]
        source: io::Error,
    },
}

/// Drops the job of `directory` on the caller's word, after a take-up failed.
/// Do not call it while a [`VolumeMerge`] is open for the directory.
///
/// It does not ask whose job it is: the job of another volume is dropped too.
/// The volume that the [`Error::OtherVolume`] of a take-up names must take the
/// job up to end it.
pub fn discard(directory: &Path) -> Result<Discarded, Error> {
    match job::read(directory) {
        Ok(None) => Ok(Discarded::NoJob),
        Ok(Some(mut found)) => {
            found.state = State::Dropping;
            job::write(directory, &found)?;
            Ok(Discarded::Dropping)
        }
        Err(Error::BrokenJob { .. } | Error::UnknownVersion { .. }) => {
            job::remove(directory)?;
            Ok(Discarded::Removed)
        }
        Err(error) => Err(error),
    }
}

/// The position of `run` in `list`, if it is there as neighbors in order.
fn position_of(list: &[ListLayer], run: &[Uuid]) -> Option<usize> {
    let first = list
        .iter()
        .position(|layer| Some(&layer.id) == run.first())?;
    let found = list.get(first..first.checked_add(run.len())?)?;
    found.iter().map(|layer| &layer.id).eq(run).then_some(first)
}

fn holds(list: &[ListLayer], id: Uuid) -> bool {
    list.iter().any(|layer| layer.id == id)
}

/// The merge of one volume. It has at most one job, and at most one act of
/// that job is in flight.
///
/// Hold at most one per directory at a time. A second
/// [`VolumeMerge::take_up`] in one process makes a new object, which discards
/// the result of an act of the first.
pub struct VolumeMerge {
    volume: Uuid,
    directory: PathBuf,
    config: Config,
    gate: Arc<HelperGate>,
    ids: Arc<dyn LayerIds>,
    /// What the job file holds.
    job: Option<Job>,
    in_flight: Weak<Ticket>,
    status: watch::Sender<Status>,
}

impl VolumeMerge {
    /// Opens the merge of a volume at the start of the process, with the list
    /// as the caller's record has it. Call it before any change of the list.
    pub fn take_up(
        volume: Uuid,
        directory: PathBuf,
        config: Config,
        gate: Arc<HelperGate>,
        ids: Arc<dyn LayerIds>,
        list: &[ListLayer],
    ) -> Result<(Self, TakeUp, Status), Error> {
        config.pick.check()?;
        let job = job::read(&directory)?;
        if let Some(found) = &job
            && found.volume != volume
        {
            return Err(Error::OtherVolume {
                found: found.volume,
            });
        }
        let status = watch::Sender::new(status_of(job.as_ref()));
        let mut merge = Self {
            volume,
            directory,
            config,
            gate,
            ids,
            job,
            in_flight: Weak::new(),
            status,
        };
        let found = merge.reconcile(list)?;
        let status = merge.status();
        Ok((merge, found, status))
    }

    fn reconcile(&mut self, list: &[ListLayer]) -> Result<TakeUp, Error> {
        let Some(mut job) = self.job.clone() else {
            return Ok(TakeUp::NoJob);
        };
        let merged = job.merged;
        if holds(list, merged) {
            // The file is a layer now, whatever the job says: keep it.
            self.forget()?;
            return Ok(TakeUp::Adopted(merged));
        }
        let whole = position_of(list, &job.run).is_some();
        match job.state.clone() {
            State::Offered { built, key } => {
                if !whole {
                    return Err(Error::OfferLost { merged });
                }
                job.state = State::Stored { built, key };
                self.store(job)?;
                Ok(TakeUp::Goes(Stage::Stored))
            }
            State::Dropping => {
                self.settle()?;
                Ok(TakeUp::Dropped)
            }
            _ if !whole => {
                self.drop_job()?;
                Ok(TakeUp::Dropped)
            }
            _ => Ok(TakeUp::Goes(job.stage())),
        }
    }

    /// Where the job stands and the id of its merged layer.
    pub fn job(&self) -> Option<(Stage, Uuid)> {
        self.job.as_ref().map(|job| (job.stage(), job.merged))
    }

    pub fn status(&self) -> Status {
        status_of(self.job.as_ref())
    }

    /// A handle that wakes its waiter when the status changes. Waiting on it
    /// takes no lock of this crate. It ends with an error when this object is
    /// dropped.
    pub fn watch_status(&self) -> watch::Receiver<Status> {
        self.status.subscribe()
    }

    /// The layers whose local files a sweep must keep: the run and the merged
    /// layer, while a job is alive. A dropped job pins nothing, also while its
    /// build still runs; that build then fails or its result is thrown away.
    pub fn pinned_layers(&self) -> Vec<Uuid> {
        match &self.job {
            Some(job) if job.state != State::Dropping => {
                job.run.iter().copied().chain([job.merged]).collect()
            }
            _ => Vec::new(),
        }
    }

    /// The next act to run, or why there is none now. With no job it picks a
    /// run from `list` and writes a new job.
    pub fn decide(&mut self, list: &[ListLayer], fence: u64) -> Result<Decision, Error> {
        if self.busy() {
            return Ok(Decision::InFlight);
        }
        if self.job.is_none() && !self.plan(list)? {
            return Ok(Decision::NoRun);
        }
        let Some(mut job) = self.job.clone() else {
            return Ok(Decision::NoRun);
        };
        if matches!(
            job.state,
            State::Planned | State::Built { .. } | State::Registered { .. } | State::Stored { .. }
        ) {
            if holds(list, job.merged) {
                return Err(Error::MergedNotOffered { merged: job.merged });
            }
            if position_of(list, &job.run).is_none() {
                self.drop_job()?;
                let Some(dropped) = self.job.clone() else {
                    return Ok(Decision::Dropped);
                };
                job = dropped;
            }
        }
        let mut permit = None;
        let kind = match &job.state {
            State::Planned => {
                // A run that is not whole was dropped above.
                let Some(first) = position_of(list, &job.run) else {
                    return Ok(Decision::Dropped);
                };
                permit = self.gate.try_enter();
                if permit.is_none() {
                    return Ok(Decision::GateFull);
                }
                ActKind::Build(self.build_request(&job, list, first))
            }
            State::Built { built } => {
                let call = self.registry_call(&job, fence, built.size);
                job.register_asked = true;
                self.store(job)?;
                ActKind::Register(call)
            }
            State::Registered { built } => ActKind::Upload(UploadRequest {
                volume: self.volume,
                merged: job.merged,
                path: self.directory.join(merged_file_name(job.merged)),
                size: built.size,
                digest: built.digest.clone(),
            }),
            State::Stored { .. } | State::Offered { .. } => return Ok(Decision::Ready),
            State::Dropping if job.register_asked => ActKind::Clear(self.clear_call(&job, fence)),
            State::Dropping => {
                self.settle()?;
                return Ok(Decision::Dropped);
            }
        };
        let ticket = Arc::new(Ticket { _permit: permit });
        self.in_flight = Arc::downgrade(&ticket);
        Ok(Decision::Act(Act { kind, ticket }))
    }

    /// Puts the result of an act into the job. A result for a job that was
    /// dropped meanwhile is thrown away.
    pub fn commit(&mut self, done: Done) -> Result<(Committed, Status), Error> {
        let committed = self.apply(done)?;
        Ok((committed, self.status()))
    }

    fn apply(&mut self, done: Done) -> Result<Committed, Error> {
        let current = std::ptr::eq(self.in_flight.as_ptr(), Arc::as_ptr(&done.ticket));
        let Some(mut job) = self.job.clone().filter(|_| current) else {
            return Ok(Committed::Discarded);
        };
        let Done { outcome, ticket } = done;
        // The act is over, whatever becomes of its result.
        self.in_flight = Weak::new();
        drop(ticket);

        if let Outcome::Clear(answer) = outcome {
            return self.commit_clear(job, answer);
        }
        if job.state == State::Dropping {
            if matches!(outcome, Outcome::Register(RegistryOutcome::Refused { .. })) {
                job.register_asked = false;
                self.store(job)?;
            }
            self.settle()?;
            return Ok(Committed::Discarded);
        }
        let next = match (job.state.clone(), outcome) {
            (State::Planned, Outcome::Build(BuildOutcome::Built { size, digest }))
                if job::is_digest(&digest) =>
            {
                State::Built {
                    built: Built { size, digest },
                }
            }
            (State::Planned, Outcome::Build(BuildOutcome::Built { .. })) => {
                let reason = "the digest is not 64 lower-case hex characters".to_owned();
                return self.count_try(job, reason);
            }
            (State::Planned, Outcome::Build(BuildOutcome::Mismatch)) => {
                self.drop_job()?;
                return Ok(Committed::Dropped {
                    reason: "the merged file differs from the run".to_owned(),
                });
            }
            (State::Planned, Outcome::Build(BuildOutcome::Failed { reason }))
            | (State::Built { .. }, Outcome::Register(RegistryOutcome::Unreachable { reason }))
            | (State::Registered { .. }, Outcome::Upload(UploadOutcome::Unreachable { reason })) => {
                return self.count_try(job, reason);
            }
            (State::Built { built }, Outcome::Register(RegistryOutcome::Done)) => {
                State::Registered { built }
            }
            (State::Built { .. }, Outcome::Register(RegistryOutcome::Refused { reason })) => {
                // There is no row, so the job goes with no clear.
                job.register_asked = false;
                self.give_up(job)?;
                return Ok(Committed::Dropped { reason });
            }
            (State::Registered { .. }, Outcome::Upload(UploadOutcome::Differs { reason })) => {
                self.drop_job()?;
                return Ok(Committed::Dropped { reason });
            }
            (State::Registered { built }, Outcome::Upload(UploadOutcome::Stored { key })) => {
                State::Stored { built, key }
            }
            _ => return Ok(Committed::Discarded),
        };
        job.state = next;
        job.tries = 0;
        self.store(job)?;
        Ok(Committed::Advanced)
    }

    /// The stored merged layer, for a seal to put in its run's place. It gives
    /// nothing until the layer is stored, and the same offer until it is
    /// answered. The caller calls exactly one of [`Self::adopted`],
    /// [`Self::refused`] or [`Self::not_taken`] for each offer before any
    /// other change of the list.
    pub fn ready_merge(&mut self) -> Result<Option<Offer>, Error> {
        let Some(mut job) = self.job.clone() else {
            return Ok(None);
        };
        let (State::Stored { built, key } | State::Offered { built, key }) = job.state.clone()
        else {
            return Ok(None);
        };
        let offer = Offer {
            run: job.run.clone(),
            merged: job.merged,
            size: built.size,
            file: merged_file_name(job.merged),
            digest: built.digest.clone(),
            key: key.clone(),
        };
        // Written before the caller hears of it: after a stop, only the list
        // can say whether the adopt happened.
        job.state = State::Offered { built, key };
        self.store(job)?;
        Ok(Some(offer))
    }

    /// The offered layer is in the list. The job ends and its file stays.
    pub fn adopted(&mut self, merged: Uuid) -> Result<Status, Error> {
        self.offered(merged)?;
        self.forget()?;
        Ok(self.status())
    }

    /// The caller no longer holds the volume. The job and the merged file go,
    /// and the control plane is not called.
    pub fn refused(&mut self, merged: Uuid) -> Result<Status, Error> {
        let mut job = self.offered(merged)?;
        job.state = State::Dropping;
        job.register_asked = false;
        self.store(job)?;
        self.settle()?;
        Ok(self.status())
    }

    /// The seal did not take the offer, because it failed or was not asked
    /// after all, and the caller still holds the volume. The layer is stored
    /// again.
    pub fn not_taken(&mut self, merged: Uuid) -> Result<Status, Error> {
        let mut job = self.offered(merged)?;
        let State::Offered { built, key } = job.state else {
            return Err(Error::NotOffered { merged });
        };
        job.state = State::Stored { built, key };
        self.store(job)?;
        Ok(self.status())
    }

    /// Tells the job that these layers left the list. A cut that takes a layer
    /// of the run drops the job.
    pub fn list_cut(&mut self, removed: &[Uuid]) -> Result<Status, Error> {
        match &self.job {
            Some(job) if matches!(job.state, State::Offered { .. }) => Err(Error::CutWhileOffered),
            Some(job) if job.run.iter().any(|id| removed.contains(id)) => self.drop_job(),
            _ => Ok(self.status()),
        }
    }

    /// Drops the job, at a detach or when the volume failed. If a row may
    /// exist, the steps must go on until its clear is done.
    pub fn drop_job(&mut self) -> Result<Status, Error> {
        let Some(job) = self.job.clone() else {
            return Ok(Status::NoJob);
        };
        if matches!(job.state, State::Offered { .. }) {
            return Err(Error::DropWhileOffered);
        }
        if job.state == State::Dropping {
            self.settle()?;
        } else {
            self.give_up(job)?;
        }
        Ok(self.status())
    }

    /// Writes the job as dropped, in one write with what the caller changed in
    /// it, so that no stop leaves a part of that. Then ends it if it can.
    fn give_up(&mut self, mut job: Job) -> Result<(), Error> {
        job.state = State::Dropping;
        job.tries = 0;
        self.store(job)?;
        self.settle()
    }

    fn busy(&self) -> bool {
        self.in_flight.strong_count() > 0
    }

    fn plan(&mut self, list: &[ListLayer]) -> Result<bool, Error> {
        let layers: Vec<Layer> = list.iter().map(Layer::from).collect();
        let Some(run) = pick_run(&layers, &self.config.pick)? else {
            return Ok(false);
        };
        if job::exists(&self.directory)? {
            return Err(Error::JobExists);
        }
        self.store(Job::planned(self.volume, run.ids, self.ids.new_layer_id()))?;
        Ok(true)
    }

    fn build_request(&self, job: &Job, list: &[ListLayer], first: usize) -> BuildRequest {
        BuildRequest {
            directory: self.directory.clone(),
            run: list
                .iter()
                .skip(first)
                .take(job.run.len())
                .map(|layer| SourceLayer {
                    id: layer.id,
                    size: layer.size,
                    file: layer.file.clone(),
                    key: layer.key.clone(),
                })
                .collect(),
            merged: job.merged,
            file: merged_file_name(job.merged),
            under: first
                .checked_sub(1)
                .and_then(|under| list.get(under))
                .map(|layer| layer.id),
        }
    }

    fn registry_call(&self, job: &Job, fence: u64, size: u64) -> RegistryCall {
        RegistryCall {
            volume: self.volume,
            fence,
            run: job.run.clone(),
            merged: job.merged,
            size,
        }
    }

    fn clear_call(&self, job: &Job, fence: u64) -> ClearCall {
        ClearCall {
            volume: self.volume,
            fence,
            run: job.run.clone(),
            merged: job.merged,
        }
    }

    fn commit_clear(&mut self, mut job: Job, answer: RegistryOutcome) -> Result<Committed, Error> {
        let refused = match answer {
            RegistryOutcome::Done => None,
            // A no will not turn into a yes: the row is not ours to remove.
            RegistryOutcome::Refused { reason } => Some(reason),
            RegistryOutcome::Unreachable { reason } => {
                job.tries = job.tries.saturating_add(1);
                let tries = job.tries;
                self.store(job)?;
                return Ok(Committed::Retry { tries, reason });
            }
        };
        job.register_asked = false;
        self.store(job)?;
        self.settle()?;
        Ok(Committed::Cleared { refused })
    }

    fn count_try(&mut self, mut job: Job, reason: String) -> Result<Committed, Error> {
        job.tries = job.tries.saturating_add(1);
        let tries = job.tries;
        if tries < self.config.max_tries.get() {
            self.store(job)?;
            return Ok(Committed::Retry { tries, reason });
        }
        self.give_up(job)?;
        Ok(Committed::Dropped { reason })
    }

    fn offered(&self, merged: Uuid) -> Result<Job, Error> {
        self.job
            .clone()
            .filter(|job| job.merged == merged && matches!(job.state, State::Offered { .. }))
            .ok_or(Error::NotOffered { merged })
    }

    fn store(&mut self, job: Job) -> Result<(), Error> {
        job::write(&self.directory, &job)?;
        self.job = Some(job);
        self.publish();
        Ok(())
    }

    fn forget(&mut self) -> Result<(), Error> {
        job::remove(&self.directory)?;
        self.job = None;
        self.publish();
        Ok(())
    }

    fn publish(&self) {
        let now = self.status();
        self.status
            .send_if_modified(|status| std::mem::replace(status, now) != now);
    }

    /// Ends a dropped job once nothing is left to do: no act in flight, which
    /// could still write the merged file, and no row to clear.
    fn settle(&mut self) -> Result<(), Error> {
        let merged = match &self.job {
            Some(job) if job.state == State::Dropping && !job.register_asked && !self.busy() => {
                job.merged
            }
            _ => return Ok(()),
        };
        job::remove_merged(&self.directory, merged)?;
        self.forget()
    }
}

#[cfg(test)]
mod tests;
