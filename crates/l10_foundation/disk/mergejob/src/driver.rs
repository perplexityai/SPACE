//! The one task: it asks each volume's merge for its next act, runs the acts
//! side by side and puts their results back.

use std::cmp::Reverse;
use std::collections::HashMap;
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

/// What the caller serves of one volume now.
#[derive(Debug, Clone, Copy)]
pub struct Served<'a> {
    pub directory: &'a Path,
    /// The layers, oldest first, as the caller's record has them.
    pub list: &'a [ListLayer],
    /// Passed through to the register and the clear.
    pub fence: u64,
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
    /// No job is left to drive, and the driver holds no refused clear of this
    /// serving. The serving may end.
    Done,
    /// No job is left to drive, but the control plane refused a clear of this
    /// serving, so a prepared row may be left that the driver does not ask to
    /// remove again. The serving may end, and asking again changes nothing. Do
    /// not take the row as removed: note the volume and have the row removed
    /// by other means.
    DoneClearRefused,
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

/// What a serving holds for [`Driver::detach`].
#[derive(Default)]
struct Detaching {
    /// The caller is detaching the serving: no new job is planned.
    asked: bool,
    /// The control plane refused a clear. No later clear takes this back.
    clear_refused: bool,
}

struct Volume {
    epoch: u64,
    ended: Arc<AtomicBool>,
    merge: Option<VolumeMerge>,
    moved: bool,
    detaching: Detaching,
    /// When to ask next. Nothing: at the next change or call.
    due: Option<Instant>,
    blocked: Blocked,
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
            detaching: Detaching::default(),
            due: Some(now),
            blocked: Blocked::No,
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
/// no longer holds its run, which is no failure of the merge.
fn why_dropped(
    pinned: &[Uuid],
    merged: Uuid,
    list: &[ListLayer],
    known: Option<Reason>,
) -> Option<Reason> {
    let mut unproven = false;
    for id in pinned.iter().filter(|id| **id != merged) {
        let layer = list.iter().find(|layer| layer.id == *id)?;
        unproven |= layer.digest.is_none();
    }
    Some(if unproven {
        Reason::NoDigest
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
    /// Why the control plane refused the act's clear.
    refused: Mutex<Option<String>>,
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
        let outcome = self.registry.register(request).await;
        match &outcome {
            RegisterOutcome::Refused { .. } => self.saw(Reason::Points),
            RegisterOutcome::Unreachable { .. } | RegisterOutcome::Done { list_version: None } => {
                self.saw(Reason::Store)
            }
            RegisterOutcome::Done { .. } => {}
        }
        outcome
    }

    async fn clear(&self, request: ClearRequest<'_>) -> RegistryOutcome {
        let outcome = self.registry.clear(request).await;
        match &outcome {
            RegistryOutcome::Unreachable { .. } => self.saw(Reason::ClearWaits),
            RegistryOutcome::Refused { reason } => {
                *self.refused.lock().unwrap_or_else(PoisonError::into_inner) = Some(reason.clone());
            }
            RegistryOutcome::Done => {}
        }
        outcome
    }
}

impl<H: Send + Sync, R: Send + Sync, U: Uploader> Uploader for Watched<H, R, U> {
    async fn upload(&self, request: &UploadRequest) -> UploadOutcome {
        let outcome = self.uploader.upload(request).await;
        match &outcome {
            UploadOutcome::Differs { .. } => self.saw(Reason::Mismatch),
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
    refused: Option<String>,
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

    /// Why the merge of `volume` is stuck, if its alarm held at the last look.
    pub fn stuck(&self, volume: Uuid) -> Option<Reason> {
        self.state().get(&volume).and_then(|v| v.alarm.stuck())
    }

    /// The merged layer that a seal of `volume` may put in its run's place.
    /// Nothing until the driver has taken up the serving `epoch`, and nothing
    /// once it has ended.
    pub fn ready_merge(&self, volume: Uuid, epoch: u64) -> Result<Option<Offer>, Error> {
        let mut state = self.state();
        let found = state
            .get_mut(&volume)
            .filter(|v| v.epoch == epoch && !v.has_ended());
        match found.and_then(|v| v.merge.as_mut()) {
            Some(merge) => Ok(merge.ready_merge()?),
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
            Ok(())
        })
    }

    pub fn refused(&self, volume: Uuid, epoch: u64, merged: Uuid) -> Result<(), Error> {
        self.answer(volume, epoch, |_, _, merge| merge.refused(merged).map(drop))
    }

    pub fn not_taken(&self, volume: Uuid, epoch: u64, merged: Uuid) -> Result<(), Error> {
        self.answer(volume, epoch, |_, _, merge| {
            merge.not_taken(merged).map(drop)
        })
    }

    /// The layers `removed` left the list of `volume`.
    pub fn list_cut(&self, volume: Uuid, epoch: u64, removed: &[Uuid]) -> Result<(), Error> {
        self.answer(volume, epoch, |_, _, merge| {
            merge.list_cut(removed).map(drop)
        })
    }

    pub fn drop_job(&self, volume: Uuid, epoch: u64) -> Result<(), Error> {
        self.answer(volume, epoch, |_, _, merge| merge.drop_job().map(drop))
    }

    /// Drops the job ahead of a detach and plans no new one for this serving.
    /// Until no job is left to drive the answer is [`Detach::NotYet`]: the
    /// caller keeps serving the volume and asks again. Then it is
    /// [`Detach::Done`], or [`Detach::DoneClearRefused`] if the control plane
    /// refused a clear of this serving, now or earlier; see [`Detach`] for
    /// what to do. The refusal is held in memory for the serving only, so a
    /// serving after it, or a new process, does not tell it.
    /// A volume that moved has nothing to wait for. An act of it that still
    /// runs can still write the merged file, and a refusal that comes after
    /// the move is not counted. An offer must be answered first.
    pub fn detach(&self, volume: Uuid, epoch: u64) -> Result<Detach, Error> {
        let mut found = Detach::NotYet;
        self.answer(volume, epoch, |_, detaching, merge| {
            let done = match merge.drop_job() {
                Ok(_) => merge.job().is_none(),
                Err(pplx_space_disk_merge::Error::DropAfterMove) => true,
                Err(error) => return Err(error),
            };
            detaching.asked = true;
            if done {
                found = if detaching.clear_refused {
                    Detach::DoneClearRefused
                } else {
                    Detach::Done
                };
            }
            Ok(())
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

    fn answer(
        &self,
        volume: Uuid,
        epoch: u64,
        call: impl FnOnce(
            &mut Alarm,
            &mut Detaching,
            &mut VolumeMerge,
        ) -> Result<(), pplx_space_disk_merge::Error>,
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
            detaching,
            ..
        } = found
        else {
            return Err(Error::NotTakenUp { volume });
        };
        call(alarm, detaching, merge)?;
        *due = Some(Instant::now());
        self.called.notify_one();
        Ok(())
    }

    fn state(&self) -> MutexGuard<'_, HashMap<Uuid, Volume>> {
        self.volumes.lock().unwrap_or_else(PoisonError::into_inner)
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
        // for can be of a volume that has left.
        let noted: Vec<Uuid> = self.early().keys().copied().collect();
        let served = self.lists.volumes();
        self.early()
            .retain(|id, _| served.contains(id) || !noted.contains(id));
        self.state().retain(|id, volume| {
            let keep = served.contains(id);
            if !keep {
                volume.stop_act();
            }
            keep
        });
        self.running().retain(|_, running| running.goes_on());
        let mut order: Vec<(usize, Uuid)> = Vec::with_capacity(served.len());
        for volume in served {
            self.lists
                .with_served(volume, &mut |found| order.push((found.list.len(), volume)));
        }
        order.sort_unstable_by_key(|&(layers, volume)| (Reverse(layers), volume));
        for (_, volume) in order {
            self.lists
                .with_served(volume, &mut |served| self.look(volume, served, now, acts));
        }
    }

    fn look(&self, id: Uuid, served: Served<'_>, now: Instant, acts: &mut JoinSet<Ended>) {
        let mut state = self.state();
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
        if volume.detaching.asked && before.is_none() {
            volume.blocked = Blocked::No;
            volume.due = None;
            return;
        }
        let pinned = merge.pinned_layers();
        let decision = merge.decide(served.list, served.fence);
        if volume.dropped_since(before)
            && let Some((_, merged)) = before
            && let Some(reason) = why_dropped(&pinned, merged, served.list, volume.alarm.known())
        {
            volume.alarm.dropped(reason);
        }
        volume.blocked = Blocked::No;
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
            Ok(Decision::Moved) => (Blocked::No, None),
            // An offer given back had landed, as a take-up can find.
            Ok(Decision::Adopted(_)) => {
                volume.alarm.merged();
                (Blocked::No, Some(Duration::ZERO))
            }
            Ok(Decision::GateFull) => (Blocked::Gate, Some(FIRST_WAIT)),
            // An act that was stopped has not let go yet.
            Ok(Decision::InFlight) => (Blocked::No, Some(FIRST_WAIT)),
            Ok(Decision::Dropped) => (Blocked::No, Some(backoff(volume.alarm.drops()))),
            Err(error) => {
                tracing::warn!(volume = %id, %error, "a volume's merge could not decide");
                volume.alarm.failed(reason_of(&error));
                (Blocked::No, Some(FIRST_WAIT))
            }
        };
        volume.blocked = blocked;
        volume.due = wait.map(|wait| Instant::now() + wait);
        if wait == Some(Duration::ZERO) {
            // Due now: take one more pass.
            self.called.notify_one();
        }
    }

    fn start(&self, id: Uuid, act: Act, volume: &mut Volume, acts: &mut JoinSet<Ended>) {
        let kind = Kind::of(&act);
        let ports = Watched {
            helper: Arc::clone(&self.helper),
            registry: Arc::clone(&self.registry),
            uploader: Arc::clone(&self.uploader),
            failure: Mutex::default(),
            refused: Mutex::default(),
        };
        let until = Instant::now() + kind.limit();
        let act = async move {
            let done = tokio::time::timeout(kind.limit(), act.run(&ports, &ports, &ports))
                .await
                .ok();
            let failure = *ports.failure.lock().unwrap_or_else(PoisonError::into_inner);
            let refused = ports
                .refused
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take();
            Ended {
                volume: id,
                kind,
                done,
                failure,
                refused,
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
            refused,
        } = ended;
        let reason = failure.unwrap_or(kind.reason());
        let before = volume.job();
        // Taken from the control plane's answer and not from what the merge
        // makes of it: the merge can fail to write after it has the answer.
        // An answer that comes after a move changes nothing.
        if let Some(why) = refused
            && !volume.moved
        {
            let merged = before.map(|(_, merged)| merged);
            tracing::warn!(volume = %id, ?merged, why, "the clear of a dropped merge job was refused");
            volume.detaching.clear_refused = true;
        }
        let (Some(merge), Some(done)) = (&mut volume.merge, done) else {
            tracing::warn!(volume = %id, act = ?kind, "an act of a merge ran past its limit");
            volume.alarm.failed(reason);
            volume.after(FIRST_WAIT);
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
            Ok((Committed::Dropped { reason: why }, _)) => {
                tracing::warn!(volume = %id, act = ?kind, why, "a merge job was dropped");
                // A clear that is owed runs at once.
                if volume.job().is_some() {
                    Duration::ZERO
                } else {
                    backoff(volume.alarm.drops())
                }
            }
            Ok((Committed::OtherListVersion { saved, answered }, _)) => {
                tracing::error!(
                    volume = %id,
                    saved,
                    answered,
                    "a register answered another list version and was refused"
                );
                volume.alarm.dropped(Reason::ListVersion);
                backoff(volume.alarm.drops())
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
