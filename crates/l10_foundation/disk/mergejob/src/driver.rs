//! The one task: it asks each volume's merge for its next act, runs the acts
//! side by side and puts their results back.

use std::cmp::Reverse;
use std::collections::{HashMap, HashSet, VecDeque};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use pplx_space_disk_merge::{
    Act, ActKind, BuildOutcome, BuildRequest, ClearRequest, Committed, Config, Decision, Done,
    Helper, HelperGate, LayerIds, ListLayer, Offer, RegisterOutcome, Registry, RegistryOutcome,
    RegistryRequest, Stage, TakeUp, UploadOutcome, UploadRequest, Uploader, VolumeMerge,
};
use tokio::sync::{Notify, watch};
use tokio::task::{AbortHandle, Id, JoinError, JoinSet};
use tokio::time::Instant;
use uuid::Uuid;

use crate::alarm::{Alarm, Reason};

/// The wait after a failure; it doubles up to [`MAX_WAIT`] where it repeats.
pub const FIRST_WAIT: Duration = Duration::from_secs(60);
/// The longest wait of a retry, and the time between two sends of an alarm.
pub const MAX_WAIT: Duration = Duration::from_secs(15 * 60);
/// The time a build or an upload has.
pub const ACT_LIMIT: Duration = Duration::from_secs(60 * 60);
/// The time a register or a clear has.
pub const CALL_LIMIT: Duration = Duration::from_secs(60);
/// The most jobs of one volume in an hour that a save ends and that are not
/// counted as drops. It bounds the builds of a volume that saves all the time.
const SAVED_OVER_PER_HOUR: usize = 6;
const HOUR: Duration = Duration::from_secs(60 * 60);

/// What the caller serves of one volume now.
#[derive(Debug, Clone, Copy)]
pub struct Served<'a> {
    pub directory: &'a Path,
    /// The layers, oldest first, as the caller's record has them.
    pub list: &'a [ListLayer],
    /// Passed through to the register and the clear.
    pub fence: u64,
    /// The id of the attachment of this serving, passed to the register.
    pub attachment: Uuid,
    /// The record marks the volume as moved to another holder.
    pub moved: bool,
    /// A number that grows each time the volume is served anew. The driver
    /// then gives up what it held of the volume and takes it up again.
    ///
    /// The caller keeps the number of each serving it started and passes it
    /// with every call about that serving, so that a late call of an earlier
    /// one does not act on a later one.
    pub epoch: u64,
    /// One flag for each serving, not set while it lasts. The caller sets it
    /// when the serving ends, before it starts the next one, and under the
    /// lock of `with_served`. The driver only reads it, so that it can refuse
    /// a call of an ended serving before it has looked at the next one.
    pub ended: &'a Arc<AtomicBool>,
}

pub trait ServedLists: Send + Sync + 'static {
    /// The volumes that are served now.
    fn volumes(&self) -> Vec<Uuid>;

    /// Calls `f` once with what is served of `volume`, under the lock that
    /// guards its list. Does not call it for a volume that is not served.
    fn with_served(&self, volume: Uuid, f: &mut dyn FnMut(Served<'_>));

    /// Changes whenever a volume or anything [`Served`] of one changes, and
    /// only then: a save that wrote nothing adds no layer and sends nothing.
    /// The driver ends when the sender is dropped.
    fn changes(&self) -> watch::Receiver<u64>;
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("volume {volume} is not taken up")]
    NotTakenUp { volume: Uuid },
    #[error("volume {volume} is at serving {held}, the call was for {given}")]
    OtherEpoch { volume: Uuid, held: u64, given: u64 },
    #[error("the serving {given} of volume {volume} has ended")]
    ServingEnded { volume: Uuid, given: u64 },
    #[error(transparent)]
    Merge(#[from] pplx_space_disk_merge::Error),
}

/// What [`Driver::detach`] found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Detach {
    /// A job is left. Keep serving the volume and ask again.
    NotYet,
    /// No job is left to drive, and this driver knows of no row of the volume
    /// that may be left. The serving may end.
    Done,
    /// No job is left to drive, but the control plane refused to clear a row
    /// of this volume, in this serving or an earlier one of this process, so
    /// that row may be left. The serving may end, and as a rule asking again
    /// gives the same answer. Do not take the row as removed: note the volume
    /// and have the row removed by other means.
    DoneClearRefused,
    /// No job is left to drive, but a register was sent for a row of this
    /// volume, and this driver heard neither that the row was cleared nor
    /// that the record took its layer, as after a move. The serving may end.
    /// Do not take the row as removed: note the volume and have the row
    /// checked by other means.
    DoneClearUnknown,
}

/// What this process knows of a row that may be left.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Row {
    /// A register or a clear was sent and the row is not known to be gone.
    /// With `once`, one register is all that was ever sent for it.
    Open { once: bool },
    /// The control plane refused to clear it.
    Refused,
}

/// The rows that may be left, by volume and then by merged layer. It outlives
/// servings, moves and a volume that leaves the list. It is of one driver, so
/// a process runs one driver.
#[derive(Default)]
struct Rows(Mutex<HashMap<Uuid, HashMap<Uuid, Row>>>);

impl Rows {
    fn lock(&self) -> MutexGuard<'_, HashMap<Uuid, HashMap<Uuid, Row>>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// A call of the row is about to be sent. `register` says which.
    fn sent(&self, volume: Uuid, merged: Uuid, register: bool) {
        let mut rows = self.lock();
        let of_volume = rows.entry(volume).or_default();
        of_volume
            .entry(merged)
            .and_modify(|row| {
                if *row == (Row::Open { once: true }) {
                    *row = Row::Open { once: false };
                }
            })
            .or_insert(Row::Open { once: register });
    }

    /// A job that was taken up says that a register was sent for its row, by
    /// a driver that may have heard no answer.
    fn found(&self, volume: Uuid, merged: Uuid) {
        let mut rows = self.lock();
        let of_volume = rows.entry(volume).or_default();
        of_volume.entry(merged).or_insert(Row::Open { once: false });
    }

    fn refused(&self, volume: Uuid, merged: Uuid) {
        let mut rows = self.lock();
        rows.entry(volume).or_default().insert(merged, Row::Refused);
    }

    /// The row is gone: cleared, or its layer is in the record.
    fn gone(&self, volume: Uuid, merged: Uuid) {
        self.take(volume, merged, |_| true);
    }

    /// The control plane refused a register. If it was the only one, there is
    /// no row. An earlier one with no answer may still have made it.
    fn not_made(&self, volume: Uuid, merged: Uuid) {
        self.take(volume, merged, |row| row == Row::Open { once: true });
    }

    /// A row whose layer the record holds was taken.
    fn listed(&self, volume: Uuid, list: &[ListLayer]) {
        let mut rows = self.lock();
        let Some(of_volume) = rows.get_mut(&volume) else {
            return;
        };
        of_volume.retain(|merged, _| list.iter().all(|layer| layer.id != *merged));
        if of_volume.is_empty() {
            rows.remove(&volume);
        }
    }

    fn take(&self, volume: Uuid, merged: Uuid, if_row: impl FnOnce(Row) -> bool) {
        let mut rows = self.lock();
        let Some(of_volume) = rows.get_mut(&volume) else {
            return;
        };
        if of_volume.get(&merged).copied().is_some_and(if_row) {
            of_volume.remove(&merged);
        }
        if of_volume.is_empty() {
            rows.remove(&volume);
        }
    }

    /// What a detach with no job left answers.
    fn answer(&self, volume: Uuid) -> Detach {
        match self.lock().get(&volume) {
            None => Detach::Done,
            Some(rows) if rows.values().any(|row| *row == Row::Refused) => Detach::DoneClearRefused,
            Some(_) => Detach::DoneClearUnknown,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Build,
    Register,
    Upload,
    Clear,
}

impl Kind {
    fn of(act: &Act) -> Self {
        match act.kind() {
            ActKind::Build(_) => Self::Build,
            ActKind::Register(_) => Self::Register,
            ActKind::Upload(_) => Self::Upload,
            ActKind::Clear(_) => Self::Clear,
        }
    }

    fn limit(self) -> Duration {
        match self {
            Self::Build | Self::Upload => ACT_LIMIT,
            Self::Register | Self::Clear => CALL_LIMIT,
        }
    }

    /// The reason of a failure that no answer explains.
    fn reason(self) -> Reason {
        match self {
            Self::Build => Reason::Helper,
            Self::Register | Self::Upload => Reason::Store,
            Self::Clear => Reason::ClearWaits,
        }
    }
}

/// Why `decide` had nothing to run at the last look.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Blocked {
    No,
    NoRun,
    Unproven,
    HeldBack,
    Gate,
    Offer,
    Held,
}

struct Flight {
    task: Id,
    handle: AbortHandle,
}

/// The task of a volume's last act. A stopped act runs on until its task has
/// really ended, so this outlives its flight and even its serving.
struct Running {
    task: AbortHandle,
    /// When the act's time is over.
    until: Instant,
    /// Spawned by an earlier call of `run`, which no join tells this one of.
    orphan: bool,
}

impl Running {
    fn goes_on(&self) -> bool {
        !self.task.is_finished()
    }
}

struct Volume {
    epoch: u64,
    ended: Arc<AtomicBool>,
    merge: Option<VolumeMerge>,
    moved: bool,
    /// The caller is detaching the serving, or said that it no longer holds
    /// the volume: no new job is planned.
    closed: bool,
    /// The job being dropped ends because a save added a layer above its run.
    saved_over: bool,
    /// When to ask next. Nothing: at the next change or call.
    due: Option<Instant>,
    blocked: Blocked,
    /// Since when its build waits for the helper gate.
    waits_since: Option<Instant>,
    flight: Option<Flight>,
    take_up_failures: u32,
    alarm: Alarm,
}

impl Volume {
    fn new(served: Served<'_>, now: Instant) -> Self {
        Self {
            epoch: served.epoch,
            ended: Arc::clone(served.ended),
            merge: None,
            moved: false,
            closed: false,
            saved_over: false,
            due: Some(now),
            blocked: Blocked::No,
            waits_since: None,
            flight: None,
            take_up_failures: 0,
            alarm: Alarm::default(),
        }
    }

    /// Whether the serving that this holds is over.
    fn has_ended(&self) -> bool {
        self.ended.load(Ordering::Acquire)
    }

    fn stop_act(&mut self) {
        if let Some(flight) = self.flight.take() {
            flight.handle.abort();
        }
    }

    fn mark_moved(&mut self) {
        if let Some(merge) = &mut self.merge {
            merge.moved();
        }
        self.moved = true;
        self.alarm = Alarm::default();
        self.stop_act();
    }

    fn after(&mut self, wait: Duration) {
        self.due = Some(Instant::now() + wait);
    }

    fn job(&self) -> Option<(Stage, Uuid)> {
        self.merge.as_ref().and_then(VolumeMerge::job)
    }

    /// Whether the job that was `before` was dropped since.
    fn dropped_since(&self, before: Option<(Stage, Uuid)>) -> bool {
        let Some((stage, merged)) = before else {
            return false;
        };
        stage != Stage::Dropping
            && self
                .job()
                .is_none_or(|now| now == (Stage::Dropping, merged))
    }
}

/// The wait after the `n`th failure or drop in a row.
fn backoff(n: u32) -> Duration {
    match n.checked_sub(1) {
        None => Duration::ZERO,
        Some(doublings) => FIRST_WAIT
            .saturating_mul(1 << doublings.min(10))
            .min(MAX_WAIT),
    }
}

fn reason_of(error: &pplx_space_disk_merge::Error) -> Reason {
    match error {
        pplx_space_disk_merge::Error::SourceDigestForm { .. } => Reason::NoDigest,
        _ => Reason::Store,
    }
}

/// Why `decide` dropped a job that held `pinned`: nothing if the caller's list
/// no longer holds its run, which is no failure of the merge. `planned` says
/// that nothing was built yet, when a checkpoint in the run drops the job.
fn why_dropped(
    pinned: &[Uuid],
    merged: Uuid,
    list: &[ListLayer],
    known: Option<Reason>,
    planned: bool,
) -> Option<Reason> {
    let mut unproven = false;
    let mut named = false;
    for id in pinned.iter().filter(|id| **id != merged) {
        let layer = list.iter().find(|layer| layer.id == *id)?;
        unproven |= layer.digest.is_none();
        named |= planned && layer.holds_point;
    }
    Some(if unproven {
        Reason::NoDigest
    } else if named {
        Reason::Points
    } else {
        known.unwrap_or(Reason::Stops)
    })
}

/// The ports of one act, which keeps the reason of the answer if it failed.
struct Watched<H, R, U> {
    helper: Arc<H>,
    registry: Arc<R>,
    uploader: Arc<U>,
    failure: Mutex<Option<Reason>>,
    rows: Arc<Rows>,
}

impl<H, R, U> Watched<H, R, U> {
    fn saw(&self, reason: Reason) {
        *self.failure.lock().unwrap_or_else(PoisonError::into_inner) = Some(reason);
    }
}

impl<H: Helper, R: Send + Sync, U: Send + Sync> Helper for Watched<H, R, U> {
    async fn build(&self, request: &BuildRequest) -> BuildOutcome {
        let outcome = self.helper.build(request).await;
        match &outcome {
            BuildOutcome::Mismatch => self.saw(Reason::Mismatch),
            BuildOutcome::Failed { .. } => self.saw(Reason::Helper),
            BuildOutcome::Built { .. } | BuildOutcome::LowGain { .. } => {}
        }
        outcome
    }
}

impl<H: Send + Sync, R: Registry, U: Send + Sync> Registry for Watched<H, R, U> {
    async fn register(&self, request: RegistryRequest<'_>) -> RegisterOutcome {
        let (volume, merged) = (request.volume, request.merged);
        let outcome = self.registry.register(request).await;
        if matches!(outcome, RegisterOutcome::Refused { .. }) {
            self.rows.not_made(volume, merged);
        }
        match &outcome {
            RegisterOutcome::Refused { .. } => self.saw(Reason::Points),
            RegisterOutcome::Unreachable { .. } => self.saw(Reason::Store),
            RegisterOutcome::Done => {}
        }
        outcome
    }

    async fn clear(&self, request: ClearRequest<'_>) -> RegistryOutcome {
        let (volume, merged) = (request.volume, request.merged);
        let outcome = self.registry.clear(request).await;
        match &outcome {
            RegistryOutcome::Unreachable { .. } => self.saw(Reason::ClearWaits),
            // Noted here, as soon as it is heard: the serving may have ended
            // or the volume moved, and then the merge gets no result.
            RegistryOutcome::Refused { reason } => {
                tracing::warn!(%volume, %merged, why = reason, "the clear of a dropped merge job was refused");
                self.rows.refused(volume, merged);
            }
            RegistryOutcome::Done => self.rows.gone(volume, merged),
        }
        outcome
    }
}

impl<H: Send + Sync, R: Send + Sync, U: Uploader> Uploader for Watched<H, R, U> {
    async fn upload(&self, request: &UploadRequest) -> UploadOutcome {
        let outcome = self.uploader.upload(request).await;
        match &outcome {
            UploadOutcome::Differs { .. } => self.saw(Reason::Mismatch),
            UploadOutcome::Refused { .. } => self.saw(Reason::UploadRefused),
            UploadOutcome::Unreachable { .. } => self.saw(Reason::Store),
            UploadOutcome::Stored { .. } => {}
        }
        outcome
    }
}

/// How one act ended. `done` is nothing when it ran past its limit.
struct Ended {
    volume: Uuid,
    kind: Kind,
    done: Option<Done>,
    failure: Option<Reason>,
}

/// See `README.md`.
pub struct Driver<L, H, R, U> {
    lists: Arc<L>,
    helper: Arc<H>,
    registry: Arc<R>,
    uploader: Arc<U>,
    ids: Arc<dyn LayerIds>,
    gate: Arc<HelperGate>,
    config: Config,
    volumes: Mutex<HashMap<Uuid, Volume>>,
    /// When each job of the last hour that a save ended, and that was not
    /// counted, was dropped. It is not part of `Volume`, so a new serving gets
    /// no new allowance. Taken after `volumes`, never before it.
    saves: Mutex<VecDeque<(Instant, Uuid)>>,
    /// Read and written under the lock of `volumes`.
    planning_off: AtomicBool,
    /// Taken after `volumes`, never before it.
    rows: Arc<Rows>,
    /// The serving of a volume that `moved` named before the driver looked at
    /// it. Taken after `volumes`, never before it.
    moved_early: Mutex<HashMap<Uuid, u64>>,
    /// Nothing starts for a volume while its task here goes on. Taken after
    /// `volumes`, never before it.
    running: Mutex<HashMap<Uuid, Running>>,
    /// Where the acts run, if a test sets it.
    #[cfg(test)]
    pub(crate) acts_on: Mutex<Option<tokio::runtime::Handle>>,
    /// Wakes the task after a call of the caller.
    called: Notify,
}

impl<L, H, R, U> Driver<L, H, R, U>
where
    L: ServedLists,
    H: Helper + 'static,
    R: Registry + 'static,
    U: Uploader + 'static,
{
    pub fn new(
        lists: Arc<L>,
        helper: Arc<H>,
        registry: Arc<R>,
        uploader: Arc<U>,
        ids: Arc<dyn LayerIds>,
        gate: Arc<HelperGate>,
        config: Config,
    ) -> Self {
        Self {
            lists,
            helper,
            registry,
            uploader,
            ids,
            gate,
            config,
            volumes: Mutex::default(),
            saves: Mutex::default(),
            planning_off: AtomicBool::new(false),
            rows: Arc::default(),
            moved_early: Mutex::default(),
            running: Mutex::default(),
            #[cfg(test)]
            acts_on: Mutex::default(),
            called: Notify::new(),
        }
    }

    /// Runs until the sender of [`ServedLists::changes`] is dropped. Dropping
    /// this future drops the acts in flight.
    pub async fn run(&self) {
        let mut changes = self.lists.changes();
        let mut acts = JoinSet::new();
        // The acts of an earlier call of this method were stopped and may
        // still go on.
        for volume in self.state().values_mut() {
            volume.flight = None;
        }
        for running in self.running().values_mut() {
            running.orphan = true;
        }
        // The new receiver counts the present value as seen, so a change that
        // came between two calls of this method shows nowhere else.
        self.rouse();
        loop {
            // A change that came while another wake was taken, or during a
            // pass, is not seen yet: marking it seen must not lose it.
            let missed = changes.borrow_and_update().has_changed();
            if missed {
                self.rouse();
            }
            // One time for the whole pass: what falls due while it runs is
            // later than this, so `wake` keeps it.
            let now = Instant::now();
            self.pass(&mut acts, now);
            let wake = self.wake(now);
            tokio::select! {
                Some(ended) = acts.join_next_with_id() => self.finished(ended),
                changed = changes.changed() => {
                    if changed.is_err() {
                        return;
                    }
                    self.rouse();
                }
                () = self.called.notified() => {}
                () = tokio::time::sleep_until(wake.unwrap_or_else(Instant::now)),
                    if wake.is_some() => {}
            }
        }
    }

    /// Stops or resumes the planning of new jobs, for all volumes. Open jobs
    /// go on either way. Once this returns with `false`, no new job is
    /// written. Kept in memory: a caller that wants it off after a start of the
    /// process calls this before `run`.
    pub fn set_planning(&self, on: bool) {
        let mut state = self.state();
        self.planning_off.store(!on, Ordering::Relaxed);
        if on {
            // A volume with a job keeps the wait of its retry.
            for volume in state.values_mut() {
                if volume.job().is_none() && volume.due.is_none() {
                    volume.due = Some(Instant::now());
                }
            }
            self.called.notify_one();
        }
    }

    /// Why the merge of `volume` is stuck, if its alarm held at the last look.
    pub fn stuck(&self, volume: Uuid) -> Option<Reason> {
        self.state().get(&volume).and_then(|v| v.alarm.stuck())
    }

    /// The merged layer that a seal of `volume` may put in its run's place.
    /// Nothing until the driver has taken up the serving `epoch`, and nothing
    /// once it has ended. `list` is the list that the seal is made on, and the
    /// caller holds its lock. A list that the run does not end gets nothing.
    pub fn ready_merge(
        &self,
        volume: Uuid,
        epoch: u64,
        list: &[ListLayer],
    ) -> Result<Option<Offer>, Error> {
        let mut state = self.state();
        let found = state
            .get_mut(&volume)
            .filter(|v| v.epoch == epoch && !v.has_ended());
        match found.and_then(|v| v.merge.as_mut()) {
            Some(merge) => Ok(merge.ready_merge(list)?),
            None => Ok(None),
        }
    }

    /// The record took the offered layer. The merge has ended.
    ///
    /// This call and those below take the serving `epoch` of the volume, as
    /// `ready_merge` does, and are refused for another one than the driver
    /// holds and for one that has ended.
    pub fn adopted(&self, volume: Uuid, epoch: u64, merged: Uuid) -> Result<(), Error> {
        self.answer(volume, epoch, |alarm, _, merge| {
            merge.adopted(merged)?;
            alarm.merged();
            Ok(true)
        })?;
        self.rows.gone(volume, merged);
        Ok(())
    }

    /// The caller no longer holds the volume. No new job is planned for the
    /// serving `epoch`.
    pub fn refused(&self, volume: Uuid, epoch: u64, merged: Uuid) -> Result<(), Error> {
        self.answer(volume, epoch, |_, closed, merge| {
            merge.refused(merged)?;
            *closed = true;
            Ok(true)
        })
    }

    pub fn not_taken(&self, volume: Uuid, epoch: u64, merged: Uuid) -> Result<(), Error> {
        self.answer(volume, epoch, |_, _, merge| {
            merge.not_taken(merged).map(|_| true)
        })
    }

    /// The layers `removed` left the list of `volume`.
    pub fn list_cut(&self, volume: Uuid, epoch: u64, removed: &[Uuid]) -> Result<(), Error> {
        self.answer(volume, epoch, |_, _, merge| {
            merge.list_cut(removed).map(|_| true)
        })
    }

    pub fn drop_job(&self, volume: Uuid, epoch: u64) -> Result<(), Error> {
        self.answer(volume, epoch, |_, _, merge| merge.drop_job().map(|_| true))
    }

    /// Drops the job ahead of a detach and plans no new one for this serving.
    /// Until no job is left to drive the answer is [`Detach::NotYet`]: the
    /// caller keeps serving the volume and asks again. Then it is one of the
    /// other three; see [`Detach`] for what to do.
    /// A volume that moved has nothing to wait for. An act of it that still
    /// runs can still write the merged file. An offer must be answered first.
    pub fn detach(&self, volume: Uuid, epoch: u64) -> Result<Detach, Error> {
        let mut found = Detach::NotYet;
        self.answer(volume, epoch, |_, closed, merge| {
            let before = merge.job();
            let done = match merge.drop_job() {
                Ok(_) => merge.job().is_none(),
                Err(pplx_space_disk_merge::Error::DropAfterMove) => true,
                Err(error) => return Err(error),
            };
            *closed = true;
            if done {
                found = self.rows.answer(volume);
            }
            // Asking again must not cut short the wait of a retry.
            Ok(merge.job() != before)
        })?;
        Ok(found)
    }

    /// The store answered that `volume` moved. That is final for the serving
    /// `epoch`. A serving that the driver has not looked at yet is kept in
    /// mind until it does; one before the serving it holds is refused.
    pub fn moved(&self, volume: Uuid, epoch: u64) -> Result<(), Error> {
        let mut state = self.state();
        match state.get_mut(&volume) {
            Some(found) if found.epoch == epoch && found.has_ended() => {
                return Err(Error::ServingEnded {
                    volume,
                    given: epoch,
                });
            }
            Some(found) if found.epoch == epoch => found.mark_moved(),
            Some(found) if found.epoch > epoch => {
                return Err(Error::OtherEpoch {
                    volume,
                    held: found.epoch,
                    given: epoch,
                });
            }
            _ => {
                let mut early = self.early();
                let told = early.entry(volume).or_insert(epoch);
                *told = epoch.max(*told);
            }
        }
        self.called.notify_one();
        Ok(())
    }

    /// Passes `call` on to the merge of the serving `epoch`. It answers
    /// whether the volume is to be asked at once.
    fn answer(
        &self,
        volume: Uuid,
        epoch: u64,
        call: impl FnOnce(
            &mut Alarm,
            &mut bool,
            &mut VolumeMerge,
        ) -> Result<bool, pplx_space_disk_merge::Error>,
    ) -> Result<(), Error> {
        let mut state = self.state();
        let Some(found) = state.get_mut(&volume) else {
            return Err(Error::NotTakenUp { volume });
        };
        if found.epoch != epoch {
            return Err(Error::OtherEpoch {
                volume,
                held: found.epoch,
                given: epoch,
            });
        }
        if found.has_ended() {
            return Err(Error::ServingEnded {
                volume,
                given: epoch,
            });
        }
        let Volume {
            merge: Some(merge),
            alarm,
            due,
            closed,
            ..
        } = found
        else {
            return Err(Error::NotTakenUp { volume });
        };
        if call(alarm, closed, merge)? {
            *due = Some(Instant::now());
            self.called.notify_one();
        }
        Ok(())
    }

    fn state(&self) -> MutexGuard<'_, HashMap<Uuid, Volume>> {
        self.volumes.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Notes a job that a save ended. False past the most for one hour: it is
    /// then counted as any drop.
    fn free_save(&self, volume: Uuid, now: Instant) -> bool {
        let mut saves = self.saves.lock().unwrap_or_else(PoisonError::into_inner);
        while saves.front().is_some_and(|(at, _)| now - *at >= HOUR) {
            saves.pop_front();
        }
        let free = saves.iter().filter(|(_, id)| *id == volume).count() < SAVED_OVER_PER_HOUR;
        if free {
            saves.push_back((now, volume));
        }
        free
    }

    fn early(&self) -> MutexGuard<'_, HashMap<Uuid, u64>> {
        self.moved_early
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn running(&self) -> MutexGuard<'_, HashMap<Uuid, Running>> {
        self.running.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Looks at every served volume, the fullest list first.
    fn pass(&self, acts: &mut JoinSet<Ended>, now: Instant) {
        // Only a note that was there before the list of volumes was asked
        // for can be of a volume that has left. One that names a later
        // serving since is not that note.
        let noted = self.early().clone();
        let served = self.lists.volumes();
        let listed: HashSet<Uuid> = served.iter().copied().collect();
        self.early()
            .retain(|id, told| listed.contains(id) || noted.get(id) != Some(told));
        self.state().retain(|id, volume| {
            let keep = listed.contains(id);
            if !keep {
                volume.stop_act();
            }
            keep
        });
        self.running().retain(|_, running| running.goes_on());
        // The fullest list first, but one that has waited for the helper gate
        // as long as a build may take goes ahead, the longest wait first.
        // Without that, two builds that never end would take turns for good.
        let mut order = Vec::with_capacity(served.len());
        for volume in served {
            self.lists.with_served(volume, &mut |found| {
                let turn = self
                    .state()
                    .get(&volume)
                    .and_then(|v| v.waits_since)
                    .filter(|since| now.saturating_duration_since(*since) >= ACT_LIMIT)
                    .unwrap_or(now);
                order.push((turn, Reverse(found.list.len()), volume));
            });
        }
        order.sort_unstable();
        for (_, _, volume) in order {
            self.lists
                .with_served(volume, &mut |served| self.look(volume, served, now, acts));
        }
    }

    fn look(&self, id: Uuid, served: Served<'_>, now: Instant, acts: &mut JoinSet<Ended>) {
        let mut state = self.state();
        self.rows.listed(id, served.list);
        let volume = state.entry(id).or_insert_with(|| Volume::new(served, now));
        if volume.epoch != served.epoch {
            volume.stop_act();
            *volume = Volume::new(served, now);
        }
        let told = {
            let mut early = self.early();
            let reached = early.get(&id).is_some_and(|&told| told <= served.epoch);
            reached.then(|| early.remove(&id)).flatten()
        };
        // An ended serving that is still listed is driven no more. With nothing
        // due and no alarm it gives the timer nothing to wake for.
        if volume.has_ended() {
            volume.stop_act();
            volume.due = None;
            volume.alarm = Alarm::default();
            return;
        }
        if (served.moved || told == Some(served.epoch)) && !volume.moved {
            volume.mark_moved();
        }
        // An offer given back can land after its job was dropped. The merge
        // then forgets the job, which is no end it tells of.
        if !volume.moved
            && let Some((Stage::Dropping, merged)) = volume.job()
            && served.list.iter().any(|layer| layer.id == merged)
        {
            volume.alarm.merged();
            volume.due = Some(now);
        }
        let (busy, late) = self.running().get(&id).map_or((false, false), |running| {
            let busy = running.goes_on();
            (
                busy,
                busy && volume.flight.is_none() && running.until <= now,
            )
        });
        if !busy && volume.flight.is_none() && volume.due.is_some_and(|due| due <= now) {
            if volume.merge.is_none() {
                self.take_up(id, served, volume);
            }
            if volume.merge.is_some() {
                self.decide(id, served, volume, acts);
            }
        }
        if !volume.moved {
            let layers = served.list.len();
            let reason = match volume.blocked {
                _ if late => Reason::OldAct,
                Blocked::NoRun if layers >= self.config.pick.size_rule_off_from => Reason::Points,
                Blocked::Unproven => Reason::NoDigest,
                Blocked::Held => Reason::UploadRefused,
                blocked => volume.alarm.known().unwrap_or(match blocked {
                    Blocked::Offer => Reason::Store,
                    Blocked::Gate => Reason::Helper,
                    _ => Reason::Stops,
                }),
            };
            let start_above = self.config.pick.start_above;
            volume
                .alarm
                .check(id, layers, start_above, reason, late, now);
        }
    }

    fn take_up(&self, id: Uuid, served: Served<'_>, volume: &mut Volume) {
        let taken = VolumeMerge::take_up(
            id,
            served.directory.to_owned(),
            self.config,
            Arc::clone(&self.gate),
            Arc::clone(&self.ids),
            served.list,
            served.moved || volume.moved,
        );
        match taken {
            Ok((merge, found, _)) => {
                // Noted before any call: a detach may come first, and after a
                // move none follows.
                if let Some(merged) = merge.row_may_be()
                    && served.list.iter().all(|layer| layer.id != merged)
                {
                    self.rows.found(id, merged);
                }
                if matches!(found, TakeUp::Adopted(_)) {
                    volume.alarm.merged();
                }
                volume.moved |= served.moved;
                volume.merge = Some(merge);
                volume.take_up_failures = 0;
            }
            Err(error) => {
                tracing::warn!(volume = %id, %error, "a volume's merge was not taken up");
                volume.alarm.failed(reason_of(&error));
                volume.take_up_failures = volume.take_up_failures.saturating_add(1);
                volume.after(backoff(volume.take_up_failures));
            }
        }
    }

    fn decide(&self, id: Uuid, served: Served<'_>, volume: &mut Volume, acts: &mut JoinSet<Ended>) {
        let before = volume.job();
        let Some(merge) = &mut volume.merge else {
            return;
        };
        let planning_off = self.planning_off.load(Ordering::Relaxed);
        if (volume.closed || planning_off) && before.is_none() {
            volume.blocked = Blocked::No;
            volume.due = None;
            return;
        }
        let pinned = merge.pinned_layers();
        let decision = merge.decide(served.list, served.fence, served.attachment);
        // Nothing if no job was dropped, or if its run left the list.
        let reason = before
            .filter(|_| volume.dropped_since(before))
            .and_then(|(stage, merged)| {
                why_dropped(
                    &pinned,
                    merged,
                    served.list,
                    volume.alarm.known(),
                    stage == Stage::Planned,
                )
            });
        // The run is whole, and a save added a layer above it. That is no
        // failure of the merge: it is not counted, and nothing waits for it.
        let saved_over = reason.is_some()
            && served
                .list
                .last()
                .is_some_and(|top| !pinned.contains(&top.id));
        if saved_over && self.free_save(id, Instant::now()) {
            volume.saved_over = true;
        } else if let Some(reason) = reason {
            let reason = if saved_over { Reason::Saves } else { reason };
            volume.alarm.dropped(reason);
        }
        volume.blocked = Blocked::No;
        let waited = volume.waits_since.take();
        let (blocked, wait) = match decision {
            Ok(Decision::Act(act)) => {
                self.start(id, act, volume, acts);
                return;
            }
            // The same list gives the same answer: wait for a change.
            Ok(Decision::NoRun) => (Blocked::NoRun, None),
            Ok(Decision::Unproven { .. }) => (Blocked::Unproven, None),
            Ok(Decision::HeldBack) => (Blocked::HeldBack, None),
            Ok(Decision::Ready) => (Blocked::Offer, None),
            Ok(Decision::Held) => (Blocked::Held, None),
            Ok(Decision::Moved) => (Blocked::No, None),
            // An offer given back had landed, as a take-up can find.
            Ok(Decision::Adopted(_)) => {
                volume.alarm.merged();
                (Blocked::No, Some(Duration::ZERO))
            }
            Ok(Decision::GateFull) => (Blocked::Gate, Some(FIRST_WAIT)),
            // An act that was stopped has not let go yet.
            Ok(Decision::InFlight) => (Blocked::No, Some(FIRST_WAIT)),
            Ok(Decision::Dropped) if std::mem::take(&mut volume.saved_over) => {
                (Blocked::No, Some(Duration::ZERO))
            }
            Ok(Decision::Dropped) => (Blocked::No, Some(backoff(volume.alarm.drops()))),
            Err(error) => {
                tracing::warn!(volume = %id, %error, "a volume's merge could not decide");
                volume.alarm.failed(reason_of(&error));
                (Blocked::No, Some(FIRST_WAIT))
            }
        };
        if blocked == Blocked::Gate {
            volume.waits_since = waited.or_else(|| Some(Instant::now()));
        }
        volume.blocked = blocked;
        volume.due = wait.map(|wait| Instant::now() + wait);
        if wait == Some(Duration::ZERO) {
            // Due now: take one more pass.
            self.called.notify_one();
        }
    }

    fn start(&self, id: Uuid, act: Act, volume: &mut Volume, acts: &mut JoinSet<Ended>) {
        let kind = Kind::of(&act);
        // Noted here, under the lock of the volumes, and not by the task of
        // the act: a detach must not miss a call that is about to go out.
        match act.kind() {
            ActKind::Register(call) => self.rows.sent(id, call.merged, true),
            ActKind::Clear(call) => self.rows.sent(id, call.merged, false),
            ActKind::Build(_) | ActKind::Upload(_) => {}
        }
        let ports = Watched {
            helper: Arc::clone(&self.helper),
            registry: Arc::clone(&self.registry),
            uploader: Arc::clone(&self.uploader),
            failure: Mutex::default(),
            rows: Arc::clone(&self.rows),
        };
        let until = Instant::now() + kind.limit();
        let ended = Arc::clone(&volume.ended);
        let act = async move {
            // The task can first run after its serving ended. The act is then
            // dropped unrun, and its result is not put back: the flag stays set.
            let done = if ended.load(Ordering::Acquire) {
                None
            } else {
                tokio::time::timeout(kind.limit(), act.run(&ports, &ports, &ports))
                    .await
                    .ok()
            };
            let failure = *ports.failure.lock().unwrap_or_else(PoisonError::into_inner);
            Ended {
                volume: id,
                kind,
                done,
                failure,
            }
        };
        let handle = self.spawn(acts, act);
        let running = Running {
            task: handle.clone(),
            until,
            orphan: false,
        };
        self.running().insert(id, running);
        volume.flight = Some(Flight {
            task: handle.id(),
            handle,
        });
    }

    fn spawn(
        &self,
        acts: &mut JoinSet<Ended>,
        act: impl Future<Output = Ended> + Send + 'static,
    ) -> AbortHandle {
        #[cfg(test)]
        if let Some(runtime) = &*self.acts_on.lock().unwrap() {
            return acts.spawn_on(act, runtime);
        }
        acts.spawn(act)
    }

    fn finished(&self, ended: Result<(Id, Ended), JoinError>) {
        let mut state = self.state();
        match ended {
            Ok((task, ended)) => {
                drop(state);
                self.put_back(task, ended);
                state = self.state();
            }
            // A panic of an act. A stopped act has no flight left.
            Err(error) => {
                for (id, volume) in state.iter_mut() {
                    if volume.flight.as_ref().is_some_and(|f| f.task == error.id()) {
                        tracing::error!(volume = %id, %error, "an act of a merge ended badly");
                        volume.flight = None;
                        volume.alarm.failed(Reason::Helper);
                        volume.after(FIRST_WAIT);
                    }
                }
            }
        }
        // A place at the gate may be free.
        for volume in state.values_mut() {
            if volume.blocked == Blocked::Gate {
                volume.due = Some(Instant::now());
            }
        }
    }

    /// Writes the result of an act into its job, if its serving still lasts.
    ///
    /// The check and the write are under the lock that guards the volume's
    /// list, taken before the driver's own as in `pass`, so the serving
    /// cannot end between the two.
    fn put_back(&self, task: Id, ended: Ended) {
        let id = ended.volume;
        let is_of_the_act =
            |volume: &&mut Volume| volume.flight.as_ref().is_some_and(|f| f.task == task);
        let mut ended = Some(ended);
        self.lists.with_served(id, &mut |served| {
            let mut state = self.state();
            // A clear can be refused because its layer has landed.
            self.rows.listed(id, served.list);
            if let Some(volume) = state.get_mut(&id).filter(is_of_the_act)
                && volume.epoch == served.epoch
                && !volume.has_ended()
                && let Some(ended) = ended.take()
            {
                volume.flight = None;
                // The record can name a move before any pass has seen it.
                if served.moved && !volume.moved {
                    volume.mark_moved();
                }
                Self::commit(ended, volume);
            }
        });
        // Not written: the volume left or its serving is over. The next
        // serving reads the job as it is.
        if let Some(volume) = self.state().get_mut(&id).filter(is_of_the_act) {
            volume.flight = None;
        }
    }

    fn commit(ended: Ended, volume: &mut Volume) {
        let Ended {
            volume: id,
            kind,
            done,
            failure,
        } = ended;
        let reason = failure.unwrap_or(kind.reason());
        let before = volume.job();
        let (Some(merge), Some(done)) = (&mut volume.merge, done) else {
            tracing::warn!(volume = %id, act = ?kind, "an act of a merge ran past its limit");
            volume.alarm.failed(reason);
            // A build, a register and an upload counted their try when they
            // were handed out. A clear counts its try by its outcome.
            let mut wait = FIRST_WAIT;
            if kind == Kind::Clear
                && let Some(merge) = &mut volume.merge
            {
                match merge.clear_unanswered() {
                    Ok(Some(tries)) => wait = backoff(tries),
                    Ok(None) => {}
                    Err(error) => {
                        tracing::warn!(volume = %id, %error, "a try of a clear was not counted");
                    }
                }
            }
            volume.after(wait);
            return;
        };
        let committed = merge.commit(done);
        if volume.dropped_since(before) && !matches!(committed, Ok((Committed::HeldBack { .. }, _)))
        {
            volume.alarm.dropped(reason);
        }
        let wait = match committed {
            Ok((Committed::Advanced, _)) => {
                volume.alarm.advanced();
                Duration::ZERO
            }
            Ok((Committed::Retry { tries, reason: why }, _)) => {
                tracing::warn!(volume = %id, act = ?kind, tries, why, "a step of a merge failed");
                volume.alarm.failed(reason);
                if kind == Kind::Clear {
                    backoff(tries)
                } else {
                    FIRST_WAIT
                }
            }
            Ok((Committed::Held { reason: why }, _)) => {
                tracing::error!(volume = %id, why, "the store refused a merged file; the job is held");
                volume.alarm.failed(reason);
                Duration::ZERO
            }
            Ok((Committed::Dropped { reason: why }, _)) => {
                tracing::warn!(volume = %id, act = ?kind, why, "a merge job was dropped");
                // A clear that is owed runs at once.
                if volume.job().is_some() {
                    Duration::ZERO
                } else {
                    backoff(volume.alarm.drops())
                }
            }
            Ok((Committed::Cleared { .. }, _)) if std::mem::take(&mut volume.saved_over) => {
                Duration::ZERO
            }
            Ok((Committed::Cleared { .. }, _)) => backoff(volume.alarm.drops()),
            Ok((Committed::HeldBack { .. } | Committed::Discarded | Committed::Moved, _)) => {
                Duration::ZERO
            }
            Err(error) => {
                tracing::warn!(volume = %id, %error, "a result of a merge was not kept");
                volume.alarm.failed(reason_of(&error));
                FIRST_WAIT
            }
        };
        volume.after(wait);
    }

    /// Asks again the volumes that had nothing to run.
    fn rouse(&self) {
        for volume in self.state().values_mut() {
            if volume.blocked != Blocked::No {
                volume.due = Some(Instant::now());
            }
        }
    }

    /// When to look again if nothing else happens: at the next retry, the next
    /// send of an alarm or the time limit of a dropped act that goes on, and
    /// each second while an act of an earlier call of `run` goes on; neither of
    /// those two for a serving that has ended. With none of these, the task
    /// only waits to be woken.
    fn wake(&self, now: Instant) -> Option<Instant> {
        let state = self.state();
        let running = self.running();
        state
            .iter()
            .flat_map(|(id, volume)| {
                let retry = volume.due.filter(|_| volume.flight.is_none());
                // A stopped act that goes on: say so when its time is over.
                let held = running
                    .get(id)
                    .filter(|r| {
                        // No join tells of the end of an orphan, so its entry
                        // is looked at until a pass has cleared it.
                        (r.orphan || r.goes_on()) && volume.flight.is_none() && !volume.has_ended()
                    })
                    .map(|r| {
                        if r.orphan {
                            now + Duration::from_secs(1)
                        } else {
                            r.until
                        }
                    });
                [retry, held, volume.alarm.again()]
            })
            .flatten()
            .filter(|at| *at > now)
            .min()
    }
}
