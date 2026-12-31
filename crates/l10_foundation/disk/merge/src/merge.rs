//! The steps of one volume's merge. Every method here is short and is meant to
//! run under the caller's lock for the volume. The long work is in [`Act`].

use std::io;
use std::num::NonZeroU32;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Weak};

use pplx_space_disk_engine::lsmt_file::MAX_STAND_INS;
use tokio::sync::watch;
use uuid::Uuid;

use crate::act::{
    Act, ActKind, ClearCall, Done, HelperGate, Outcome, RegistryCall, Ticket, claim_build,
    is_building,
};
use crate::helper::is_plain_name;
use crate::job::{
    self, Built, JOB_FILE, JOB_TEMPORARY_FILE, Job, Stage, State, merged_file_name,
    merged_temporary_name,
};
use crate::pick::{Layer, PickError, Settings, pick_run_where};
use crate::ports::{
    BuildOutcome, BuildRequest, LayerIds, LeastGain, RegisterOutcome, RegistryOutcome, SourceLayer,
    UploadOutcome, UploadRequest,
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
    /// Mappings in the layer's index, as the caller read them.
    pub mappings: u64,
    /// SHA-256 of the whole layer file as the store's row has it, 64
    /// lower-case hex characters. `None` when it is not known, never an empty
    /// string; such a layer is never merged, even with a file on the node.
    pub digest: Option<String>,
    /// Plain name of the file in the volume's directory, if there is one.
    pub file: Option<String>,
    /// Key of the layer in the store, if there is one.
    pub key: Option<String>,
    /// The other ids that this layer answers to, as its file names them. Empty
    /// for a layer that no merge made. A caller that adopts a merged layer
    /// records here the `stands_for` of its build request: the newest id of
    /// the run, then the ids that that layer answered to.
    pub stands_for: Vec<Uuid>,
}

impl From<&ListLayer> for Layer {
    fn from(layer: &ListLayer) -> Self {
        Self {
            id: layer.id,
            size: layer.size,
            holds_point: layer.holds_point,
            mappings: layer.mappings,
            unproven: layer.digest.is_none(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Config {
    /// What steers the pick of a run.
    pub pick: Settings,
    /// A job is dropped when one of its steps had this many tries and none
    /// succeeded. A try counts from the moment its act is handed out. The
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
    /// The new version of the volume's list of layers, from the answer to the
    /// register. The caller's record needs it to adopt the layer.
    pub list_version: u64,
}

/// What a caller that waits for a merged layer needs to know.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    /// No job, a dropped or a held one, or the volume moved: no layer will
    /// come.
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
    /// There is no job and no run to merge, and the run that the pick would
    /// take holds these layers, whose digest is not known.
    Unproven { layers: Vec<Uuid> },
    /// The run of this list gained too little, so it is not planned again.
    HeldBack,
    /// The volume moved to another holder; see [`VolumeMerge::moved`].
    Moved,
    /// The job waits for a helper of another volume to end.
    GateFull,
    /// The job's act is still in flight, or a build act of this directory,
    /// which an earlier object handed out, is not over.
    InFlight,
    /// The merged layer is stored and waits for a seal.
    Ready,
    /// The store refused the merged file for good. Nothing runs until the job
    /// is dropped, by the caller or because the list loses its run.
    Held,
    /// This call ended a dropped job. The next one may plan a new job.
    Dropped,
    /// The list names the merged layer of a job that offered it: an offer
    /// given back had landed. The job is over and its file stays.
    Adopted(Uuid),
}

fn status_of(job: Option<&Job>) -> Status {
    match job.map(Job::stage) {
        None | Some(Stage::Held | Stage::Dropping) => Status::NoJob,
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
    /// The store refused the merged file, for this reason: the job is held.
    Held { reason: String },
    /// The result was thrown away: its job was dropped meanwhile, it is of
    /// an act of another object (an older one of this directory, or another
    /// volume's), or it does not fit the stage of the job. When this ends a
    /// dropped job of this object, its merged file is removed, unless the job
    /// was offered: then the file stays. A merged file of an older object's job
    /// is not removed by it.
    Discarded,
    /// A register answered another list version than the job holds. The
    /// answer is refused: the saved number stays, and so does the job. The try
    /// counts, so a register that goes on like this drops the job. With no
    /// number saved there is nothing to compare: that a repeat gets the same
    /// number is the control plane's contract.
    OtherListVersion { saved: u64, answered: u64 },
    /// The clear of a dropped job is over. `refused` holds the reason if the
    /// control plane said no.
    Cleared { refused: Option<String> },
    /// The merged layer would gain less than was asked. The job is over, and
    /// [`VolumeMerge::decide`] plans none while the list stays as it is.
    HeldBack { mappings: u64 },
    /// The volume moved: the result was thrown away and no file was changed.
    Moved,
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
    /// The caller said that the volume moved: nothing was reconciled and no
    /// file was changed.
    Moved,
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
    #[error("layer {id} has a digest that is not 64 lower-case hex characters")]
    SourceDigestForm { id: Uuid },
    #[error("layer {id} has a file name that is not plain or that the merge job writes or removes")]
    SourceNameTaken { id: Uuid },
    #[error("layer {id} has neither a file nor a key")]
    LayerNowhere { id: Uuid },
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
    #[error("a drop after the volume moved")]
    DropAfterMove,
    #[error("a not_taken after the volume moved")]
    NotTakenAfterMove,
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
///
/// A job file that cannot be read is removed, and no merged file is. For a
/// file of an older version the job file is the only file removed.
///
/// With `moved`, which says that the caller's record marks the volume as moved,
/// it is refused with [`Error::DropAfterMove`] and no file changes.
pub fn discard(directory: &Path, moved: bool) -> Result<Discarded, Error> {
    if moved {
        return Err(Error::DropAfterMove);
    }
    match job::read(directory) {
        Ok(None) => Ok(Discarded::NoJob),
        Ok(Some(mut found)) => {
            // The count is of the clears from here on.
            if found.state != State::Dropping {
                found.tries = 0;
            }
            found.state = State::Dropping;
            job::write(directory, &found)?;
            Ok(Discarded::Dropping)
        }
        Err(Error::UnknownVersion { version }) if version < job::VERSION => {
            job::remove_job_file_only(directory)?;
            Ok(Discarded::Removed)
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

/// Refuses a list with a layer whose bytes cannot be named, or with a digest
/// or mappings that no record can have.
fn check_sources(list: &[ListLayer]) -> Result<(), Error> {
    let mut mappings = 0_u64;
    for layer in list {
        mappings = mappings
            .checked_add(layer.mappings)
            .ok_or(PickError::MappingsOverflow)?;
        if layer.digest.as_deref().is_some_and(|d| !job::is_digest(d)) {
            return Err(Error::SourceDigestForm { id: layer.id });
        }
        if layer.file.is_none() && layer.key.is_none() {
            return Err(Error::LayerNowhere { id: layer.id });
        }
    }
    Ok(())
}

/// Refuses a list with a source file whose name is not plain, so that it could
/// spell another one, or is a name that the job writes or removes: the job file's, its temporary one's and, for a job with the merged
/// layer `merged`, the two of that layer. It looks at every layer, as such a
/// file is lost whether or not its layer is in the run.
fn check_names(list: &[ListLayer], merged: Option<Uuid>) -> Result<(), Error> {
    let mut taken = vec![JOB_FILE.to_owned(), JOB_TEMPORARY_FILE.to_owned()];
    if let Some(merged) = merged {
        let file = merged_file_name(merged);
        taken.push(merged_temporary_name(&file));
        taken.push(file);
    }
    let found = list.iter().find(|layer| {
        // The merged layer itself, once adopted, has its own name.
        Some(layer.id) != merged
            && layer
                .file
                .as_ref()
                .is_some_and(|f| !is_plain_name(f) || taken.contains(f))
    });
    match found {
        Some(layer) => Err(Error::SourceNameTaken { id: layer.id }),
        None => Ok(()),
    }
}

/// Whether the layers of `run` are neighbors in `list` and each can be merged.
fn can_merge(list: &[ListLayer], run: &[Uuid]) -> bool {
    position_of(list, run).is_some_and(|first| {
        list.iter()
            .skip(first)
            .take(run.len())
            .all(|layer| !layer.holds_point && !Layer::from(layer).unproven)
    })
}

/// Whether the store's key has the form that the caller's record takes.
fn is_key(key: &str) -> bool {
    (1..=1024).contains(&key.len()) && !key.chars().any(char::is_control)
}

fn holds(list: &[ListLayer], id: Uuid) -> bool {
    list.iter().any(|layer| layer.id == id)
}

/// The merge of one volume. It has at most one job, and at most one act of
/// that job is in flight.
///
/// Hold at most one per directory at a time. A second
/// [`VolumeMerge::take_up`] in one process makes a new object, which discards
/// the result of an act of the first. While a build act of the first is
/// neither over nor dropped, the new one hands out no act and removes no
/// merged file. A register or an upload of the first does not hold the
/// directory, so the new one can hand out the same call while it runs.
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
    /// The ids of the list whose run gained too little. In memory only.
    held_back: Option<Vec<Uuid>>,
    /// Set by [`Self::moved`] or [`Self::take_up`]. In memory only.
    moved: bool,
}

impl VolumeMerge {
    /// Opens the merge of a volume at the start of the process, with the list
    /// as the caller's record has it. Call it before any change of the list.
    ///
    /// With `moved`, which says that the record marks the volume as moved,
    /// nothing is reconciled, no file is changed, and the object is as after
    /// [`Self::moved`].
    pub fn take_up(
        volume: Uuid,
        directory: PathBuf,
        config: Config,
        gate: Arc<HelperGate>,
        ids: Arc<dyn LayerIds>,
        list: &[ListLayer],
        moved: bool,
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
        let status = watch::Sender::new(if moved {
            Status::NoJob
        } else {
            status_of(job.as_ref())
        });
        let mut merge = Self {
            volume,
            directory,
            config,
            gate,
            ids,
            job,
            in_flight: Weak::new(),
            status,
            held_back: None,
            moved,
        };
        let found = if moved {
            TakeUp::Moved
        } else {
            if let Some(job) = &merge.job {
                check_names(list, Some(job.merged))?;
            }
            merge.reconcile(list)?
        };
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
                let stage = job.stage();
                self.store(job)?;
                Ok(TakeUp::Goes(stage))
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
        if self.moved {
            return Status::NoJob;
        }
        status_of(self.job.as_ref())
    }

    /// A handle that wakes its waiter when the status changes. Waiting on it
    /// takes no lock of this crate. It ends with an error when this object is
    /// dropped.
    pub fn watch_status(&self) -> watch::Receiver<Status> {
        self.status.subscribe()
    }

    /// The merged layer of the job, if a register was sent for it, so that
    /// the control plane may hold a row of it.
    pub fn row_may_be(&self) -> Option<Uuid> {
        self.job
            .as_ref()
            .filter(|job| job.register_asked)
            .map(|job| job.merged)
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

    /// The store answered that the volume moved to another holder. That answer
    /// is final. The list of the volume may name the merged file, so from here
    /// no call of this object removes or rewrites a file, and the status is
    /// [`Status::NoJob`]. There is no new job, no act and no offer, and the
    /// result of an act in flight is thrown away. [`Self::adopted`] of the
    /// offered layer is answered. [`Self::refused`], [`Self::drop_job`] and a
    /// cut of the run are refused with [`Error::DropAfterMove`], and
    /// [`Self::not_taken`] with [`Error::NotTakenAfterMove`].
    ///
    /// An act that was handed out still runs: the mark does not reach its
    /// helper.
    ///
    /// At a seal that the store answers with "moved", call this and not
    /// [`Self::refused`], which before this call ends the job and removes its
    /// job file.
    ///
    /// This is kept in memory only: after a start of the process the caller
    /// passes it to [`Self::take_up`] and [`discard`] for a volume that its
    /// record marks.
    pub fn moved(&mut self) {
        self.moved = true;
        self.publish();
    }

    /// The next act to run, or why there is none now. With no job it picks a
    /// run from `list` and writes a new job. It writes the try into the job
    /// before it hands out a build, a register or an upload, so an act that
    /// is never committed counts too.
    ///
    /// After a [`Committed::HeldBack`] it plans no job while `list` has the
    /// same ids in the same order. That memory does not outlive the process:
    /// after a restart the run is planned once more, and a plan copies no
    /// bytes.
    pub fn decide(&mut self, list: &[ListLayer], fence: u64) -> Result<Decision, Error> {
        if self.moved {
            return Ok(Decision::Moved);
        }
        if self.busy() {
            return Ok(Decision::InFlight);
        }
        // Before any write of the job.
        check_names(list, self.job.as_ref().map(|job| job.merged))?;
        // An offer given back can have landed: the file is a layer then, so
        // no drop of its job may remove it.
        if let Some(job) = &self.job
            && job.state == State::Dropping
            && holds(list, job.merged)
        {
            self.forget()?;
            return Ok(Decision::Dropped);
        }
        if self.job.is_none()
            && let Some(why_not) = self.plan(list)?
        {
            return Ok(why_not);
        }
        let Some(mut job) = self.job.clone() else {
            return Ok(Decision::NoRun);
        };
        if matches!(
            job.state,
            State::Planned
                | State::Built { .. }
                | State::Registered { .. }
                | State::Stored { .. }
                | State::Held { .. }
        ) {
            if holds(list, job.merged) {
                // Only a stored job can have offered it. The file is a layer
                // now, as at a take-up.
                if job.offered {
                    self.forget()?;
                    return Ok(Decision::Adopted(job.merged));
                }
                return Err(Error::MergedNotOffered { merged: job.merged });
            }
            // A planned job has no merged file yet, so its sources must still
            // be proven and no checkpoint may have come to name one.
            let gone = if job.state == State::Planned {
                check_sources(list)?;
                !can_merge(list, &job.run)
            } else {
                position_of(list, &job.run).is_none()
            };
            if gone {
                self.drop_job()?;
                let Some(dropped) = self.job.clone() else {
                    return Ok(Decision::Dropped);
                };
                job = dropped;
            }
        }
        // A try that never answered was the last one the step had.
        if matches!(
            job.state,
            State::Planned | State::Built { .. } | State::Registered { .. }
        ) && job.tries >= self.config.max_tries.get()
        {
            self.give_up(job)?;
            let Some(dropped) = self.job.clone() else {
                return Ok(Decision::Dropped);
            };
            job = dropped;
        }
        let mut permit = None;
        let mut claim = None;
        let mut gain_list = None;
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
                // An object of this directory can have handed one out since
                // the look above.
                claim = claim_build(&self.directory);
                if claim.is_none() {
                    return Ok(Decision::InFlight);
                }
                let request = self.build_request(&job, list, first);
                gain_list = request
                    .least_gain
                    .map(|_| list.iter().map(|layer| layer.id).collect());
                self.start_try(job)?;
                ActKind::Build(request)
            }
            State::Built { built } => {
                let call = self.registry_call(&job, fence, built.size);
                job.register_asked = true;
                self.start_try(job)?;
                ActKind::Register(call)
            }
            State::Registered { built } => {
                let request = UploadRequest {
                    volume: self.volume,
                    merged: job.merged,
                    path: self.directory.join(merged_file_name(job.merged)),
                    size: built.size,
                    digest: built.digest.clone(),
                };
                self.start_try(job)?;
                ActKind::Upload(request)
            }
            State::Stored { .. } | State::Offered { .. } => return Ok(Decision::Ready),
            State::Held { .. } => return Ok(Decision::Held),
            State::Dropping if job.register_asked => ActKind::Clear(self.clear_call(&job, fence)),
            State::Dropping => {
                self.settle()?;
                return Ok(Decision::Dropped);
            }
        };
        let ticket = Arc::new(Ticket {
            _permit: permit,
            gain_list,
        });
        self.in_flight = Arc::downgrade(&ticket);
        Ok(Decision::Act(Act {
            kind,
            ticket,
            claim,
        }))
    }

    /// Puts the result of an act into the job. A result for a job that was
    /// dropped meanwhile is thrown away.
    pub fn commit(&mut self, done: Done) -> Result<(Committed, Status), Error> {
        let committed = self.apply(done)?;
        Ok((committed, self.status()))
    }

    fn apply(&mut self, done: Done) -> Result<Committed, Error> {
        if self.moved {
            // `done` is dropped here, and with it the act's place at the gate.
            self.in_flight = Weak::new();
            return Ok(Committed::Moved);
        }
        let current = std::ptr::eq(self.in_flight.as_ptr(), Arc::as_ptr(&done.ticket));
        let Some(mut job) = self.job.clone().filter(|_| current) else {
            return Ok(Committed::Discarded);
        };
        let Done { outcome, ticket } = done;
        let gain_list = ticket.gain_list.clone();
        // The act is over, whatever becomes of its result.
        self.in_flight = Weak::new();
        drop(ticket);

        if let Outcome::Clear(answer) = outcome {
            return self.commit_clear(job, answer);
        }
        if job.state == State::Dropping {
            if matches!(outcome, Outcome::Register(RegisterOutcome::Refused { .. })) {
                job.register_asked = false;
                self.store(job)?;
            }
            self.settle()?;
            return Ok(Committed::Discarded);
        }
        if let Outcome::Register(RegisterOutcome::Done {
            list_version: Some(answered),
        }) = outcome
            && let Some(saved) = job.list_version
            && saved != answered
        {
            return Ok(Committed::OtherListVersion { saved, answered });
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
                return self.failed_try(job, reason);
            }
            (State::Planned, Outcome::Build(BuildOutcome::Mismatch)) => {
                self.drop_job()?;
                return Ok(Committed::Dropped {
                    reason: "the merged file differs from the run".to_owned(),
                });
            }
            (State::Planned, Outcome::Build(BuildOutcome::LowGain { mappings })) => {
                let Some(list) = gain_list else {
                    let reason = "a low gain, and no least gain was asked".to_owned();
                    return self.failed_try(job, reason);
                };
                self.held_back = Some(list);
                self.drop_job()?;
                return Ok(Committed::HeldBack { mappings });
            }
            (
                State::Planned,
                Outcome::Build(
                    BuildOutcome::Failed { reason }
                    | BuildOutcome::NoRoom { reason }
                    | BuildOutcome::OutOfMemory { reason }
                    | BuildOutcome::Unmergeable { reason },
                ),
            )
            | (State::Built { .. }, Outcome::Register(RegisterOutcome::Unreachable { reason }))
            | (State::Registered { .. }, Outcome::Upload(UploadOutcome::Unreachable { reason })) => {
                return self.failed_try(job, reason);
            }
            (State::Built { built }, Outcome::Register(RegisterOutcome::Done { list_version })) => {
                let Some(version) = list_version else {
                    let reason = "the answer has no list version".to_owned();
                    return self.failed_try(job, reason);
                };
                job.list_version = Some(version);
                State::Registered { built }
            }
            (State::Built { .. }, Outcome::Register(RegisterOutcome::Refused { reason })) => {
                // There is no row, so the job goes with no clear.
                job.register_asked = false;
                self.give_up(job)?;
                return Ok(Committed::Dropped { reason });
            }
            (State::Registered { .. }, Outcome::Upload(UploadOutcome::Differs { reason })) => {
                self.drop_job()?;
                return Ok(Committed::Dropped { reason });
            }
            (State::Registered { built }, Outcome::Upload(UploadOutcome::Refused { reason })) => {
                job.state = State::Held { built };
                job.tries = 0;
                self.store(job)?;
                return Ok(Committed::Held { reason });
            }
            (State::Registered { built }, Outcome::Upload(UploadOutcome::Stored { key }))
                if is_key(&key) =>
            {
                State::Stored { built, key }
            }
            (State::Registered { .. }, Outcome::Upload(UploadOutcome::Stored { .. })) => {
                let reason =
                    "the key is not 1 to 1,024 bytes without a control character".to_owned();
                return self.failed_try(job, reason);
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
        let Some(mut job) = self.job.clone().filter(|_| !self.moved) else {
            return Ok(None);
        };
        let (State::Stored { built, key } | State::Offered { built, key }) = job.state.clone()
        else {
            return Ok(None);
        };
        // A stored job without one is not read from its file.
        let Some(list_version) = job.list_version else {
            return Ok(None);
        };
        let offer = Offer {
            run: job.run.clone(),
            merged: job.merged,
            size: built.size,
            file: merged_file_name(job.merged),
            digest: built.digest.clone(),
            key: key.clone(),
            list_version,
        };
        // Written before the caller hears of it: after a stop, only the list
        // can say whether the adopt happened.
        job.state = State::Offered { built, key };
        job.offered = true;
        self.store(job)?;
        Ok(Some(offer))
    }

    /// The offered layer is in the list. The job ends and its file stays.
    ///
    /// After [`Self::moved`] it answers for the offered layer of the job and
    /// writes nothing, so the job file stays and a repeat is answered again.
    /// A repeat of a call made before the move finds no job, as without a
    /// move, and is the error [`Error::NotOffered`].
    pub fn adopted(&mut self, merged: Uuid) -> Result<Status, Error> {
        self.offered(merged)?;
        if !self.moved {
            self.forget()?;
        }
        Ok(self.status())
    }

    /// The caller no longer holds the volume. The job goes, and the control
    /// plane is not called. The merged file stays: a seal may have taken the
    /// offer.
    ///
    /// After [`Self::moved`] it is refused with [`Error::DropAfterMove`].
    pub fn refused(&mut self, merged: Uuid) -> Result<Status, Error> {
        if self.moved {
            return Err(Error::DropAfterMove);
        }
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
    ///
    /// After [`Self::moved`] it is refused with [`Error::NotTakenAfterMove`].
    pub fn not_taken(&mut self, merged: Uuid) -> Result<Status, Error> {
        if self.moved {
            return Err(Error::NotTakenAfterMove);
        }
        let mut job = self.offered(merged)?;
        let State::Offered { built, key } = job.state else {
            return Err(Error::NotOffered { merged });
        };
        job.state = State::Stored { built, key };
        self.store(job)?;
        Ok(self.status())
    }

    /// Tells the job that these layers left the list. A cut that takes a layer
    /// of the run drops the job, so after [`Self::moved`] such a cut is
    /// refused as [`Self::drop_job`] is.
    pub fn list_cut(&mut self, removed: &[Uuid]) -> Result<Status, Error> {
        match &self.job {
            Some(job) if !self.moved && matches!(job.state, State::Offered { .. }) => {
                Err(Error::CutWhileOffered)
            }
            Some(job) if job.run.iter().any(|id| removed.contains(id)) => self.drop_job(),
            _ => Ok(self.status()),
        }
    }

    /// Drops the job, at a detach or when the volume failed. If a row may
    /// exist, the steps must go on until its clear is done.
    ///
    /// After [`Self::moved`] it is refused with [`Error::DropAfterMove`], and
    /// no file and no job changes.
    pub fn drop_job(&mut self) -> Result<Status, Error> {
        if self.moved {
            return Err(Error::DropAfterMove);
        }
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
        self.in_flight.strong_count() > 0 || is_building(&self.directory)
    }

    /// Writes a new job for the run of `list`, or says why there is none.
    fn plan(&mut self, list: &[ListLayer]) -> Result<Option<Decision>, Error> {
        if let Some(held) = &self.held_back {
            let same = held.iter().eq(list.iter().map(|layer| &layer.id));
            if same && list.len() <= self.config.pick.start_above {
                return Ok(Some(Decision::HeldBack));
            }
            self.held_back = None;
        }
        check_sources(list)?;
        let mut layers: Vec<Layer> = list.iter().map(Layer::from).collect();
        // The merged layer answers to the newest layer of its run and to every
        // id of that one.
        let room = |newest: usize| {
            list.get(newest)
                .is_some_and(|layer| layer.stands_for.len() < MAX_STAND_INS)
        };
        let Some(run) = pick_run_where(&layers, &self.config.pick, room)? else {
            // Would the pick find a run if every layer had its proof?
            let unproven: Vec<Uuid> = layers
                .iter()
                .filter(|layer| layer.unproven)
                .map(|layer| layer.id)
                .collect();
            for layer in &mut layers {
                layer.unproven = false;
            }
            let stopped: Vec<Uuid> = pick_run_where(&layers, &self.config.pick, room)?
                .map(|run| run.ids)
                .unwrap_or_default()
                .into_iter()
                .filter(|id| unproven.contains(id))
                .collect();
            return Ok(Some(if stopped.is_empty() {
                Decision::NoRun
            } else {
                Decision::Unproven { layers: stopped }
            }));
        };
        if job::exists(&self.directory)? {
            return Err(Error::JobExists);
        }
        let merged = self.ids.new_layer_id();
        check_names(list, Some(merged))?;
        self.store(Job::planned(self.volume, run.ids, merged))?;
        Ok(None)
    }

    /// What a merged layer of this run must gain: nothing is asked of a list
    /// that is merged for its count.
    fn least_gain(&self, list: &[ListLayer], first: usize, count: usize) -> Option<LeastGain> {
        let start = self.config.pick.mappings?;
        (list.len() <= self.config.pick.start_above).then(|| LeastGain {
            // Fits: `check_sources` passed the whole list.
            run_mappings: list
                .iter()
                .skip(first)
                .take(count)
                .map(|layer| layer.mappings)
                .sum(),
            per_cent: start.least_gain_per_cent,
        })
    }

    fn build_request(&self, job: &Job, list: &[ListLayer], first: usize) -> BuildRequest {
        let under = first.checked_sub(1).and_then(|under| list.get(under));
        let newest = list.iter().skip(first).take(job.run.len()).next_back();
        BuildRequest {
            directory: self.directory.clone(),
            run: list
                .iter()
                .skip(first)
                .take(job.run.len())
                .map(|layer| SourceLayer {
                    id: layer.id,
                    size: layer.size,
                    mappings: Some(layer.mappings),
                    digest: layer.digest.clone(),
                    file: layer.file.clone(),
                    key: layer.key.clone(),
                })
                .collect(),
            merged: job.merged,
            file: merged_file_name(job.merged),
            under: under.map(|layer| layer.id),
            under_stands_for: under.map_or_else(Vec::new, |layer| layer.stands_for.clone()),
            // The merged layer answers for the newest layer of the run, and for
            // every id that that layer answered to.
            stands_for: newest.map_or_else(Vec::new, |layer| {
                std::iter::once(layer.id)
                    .chain(layer.stands_for.iter().copied())
                    .collect()
            }),
            least_gain: self.least_gain(list, first, job.run.len()),
            name_by_piece_list: false,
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

    /// Writes that a clear which was handed out had no answer in time, and
    /// gives how many have failed. `None` if no clear is owed.
    pub fn clear_unanswered(&mut self) -> Result<Option<u32>, Error> {
        let owed = |job: &Job| job.state == State::Dropping && job.register_asked;
        let Some(mut job) = self.job.clone().filter(|job| !self.moved && owed(job)) else {
            return Ok(None);
        };
        job.tries = job.tries.saturating_add(1);
        let tries = job.tries;
        self.store(job)?;
        Ok(Some(tries))
    }

    /// Writes that a try of the job's step starts.
    fn start_try(&mut self, mut job: Job) -> Result<(), Error> {
        job.tries = job.tries.saturating_add(1);
        self.store(job)
    }

    /// The try that [`Self::start_try`] wrote did not succeed.
    fn failed_try(&mut self, job: Job, reason: String) -> Result<Committed, Error> {
        let tries = job.tries;
        if tries < self.config.max_tries.get() {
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
    /// could still write the merged file, and no row to clear. The merged file
    /// of a job that was ever offered stays: a list may name it.
    fn settle(&mut self) -> Result<(), Error> {
        let (merged, offered) = match &self.job {
            Some(job) if job.state == State::Dropping && !job.register_asked && !self.busy() => {
                (job.merged, job.offered)
            }
            _ => return Ok(()),
        };
        job::remove_merged(&self.directory, merged, offered)?;
        self.forget()
    }
}

#[cfg(test)]
mod tests;
