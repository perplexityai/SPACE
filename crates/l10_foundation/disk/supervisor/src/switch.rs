//! The switch of the write file of a serving volume: the write file is
//! sealed and becomes a layer while a new one takes over.
//!
//! The steps, each write of the record synced:
//!
//! 1. The record says the ID of the seal, which is the ID of the coming
//!    write file.
//! 2. Request 1: the program holds writes, ends those in flight and syncs the
//!    write file.
//! 3. The record names the coming write file and the lengths of the old one.
//! 4. Request 2: the program seals the old file, syncs it, opens it and
//!    stacks the new one on it. Writes stay held.
//! 5. The record says the old file as a layer and the new write file.
//! 6. Request 3, the go-on: the program lets writes go on. The record then
//!    drops the ID of the seal.
//!
//! Only the go-on lets held writes go on, and no time limit sends one. After
//! request 2 it is sent only when that request was answered and the record
//! says the answer: until then the request is repeated. A supervisor finds in
//! the record what a supervisor before it left and goes on from there, and a
//! person is told while a program holds writes for long.
//!
//! When the host says that the program is gone, a seal that the record does
//! not say as finished is undone instead, see [`SealUndo`](crate::SealUndo).

use std::collections::hash_map::Entry;
use std::future::Future;
use std::sync::{Arc, PoisonError, Weak};
use std::time::Duration;

use pplx_space_disk_record::{
    ComingWrite, FailReason, LocalFile, NewWrite, Phase, Record, RecordDir, RecordError,
    SealedLayer, WriteFile,
};
use pplx_space_metrics_emit::gauge;
use tokio::time::{Instant, sleep};
use uuid::Uuid;

use crate::control::{ControlError, SealGoOn, SealHeld, SealHold, SealRefusal, SealSwitch};
use crate::supervisor::{Inner, Step, VolumeState, blocking};
use crate::sync::ServeId;
use crate::{Error, HostState, Sealed, Supervisor, Why, after, within};

/// The age of the oldest hold of writes in milliseconds, zero with none.
const OLDEST_HOLD: &str = "disk.supervisor.seal.oldest_hold_ms";
/// The pause between two looks at a seal that has not ended.
const TEND_PAUSE: Duration = Duration::from_secs(1);
/// The age of a hold at which a person is told, and how often after that.
const TELL_AFTER: Duration = Duration::from_secs(2);
const TELL_EVERY: Duration = Duration::from_secs(60);

/// The volume of one switch and the serve that it was begun on.
#[derive(Clone, Copy)]
struct Switch<'a> {
    inner: &'a Arc<Inner>,
    volume: Uuid,
    serve: ServeId,
}

impl Supervisor {
    /// Seals the write file of a serving volume: it becomes the last layer,
    /// with no digest yet, and `next` takes the writes. The ID of `next` is
    /// the ID of the seal, so each new attempt takes a new one.
    ///
    /// Writes are held from the first request to the go-on. An error can
    /// leave them held. The supervisor then goes on by itself with what the
    /// record says, and the same call with the same `next` does too.
    pub async fn switch_write_file(&self, volume: Uuid, next: NewWrite) -> Result<Sealed, Error> {
        Self::own(self.clone().switch_now(volume, next)).await
    }

    async fn switch_now(self, volume: Uuid, next: NewWrite) -> Result<Sealed, Error> {
        let inner = &self.inner;
        inner.usable()?;
        inner.started(volume)?;
        let gate = inner.locks.gate(&volume);
        let _held = gate.lock().await;
        let record = inner.read(volume).await?;
        let mut record = record.ok_or(Error::NoRecord { volume })?;
        inner.settle(volume, &mut record).await?;
        if let Phase::Failed(reason) = record.phase {
            return Ok(Sealed::Failed(reason));
        }
        let phase = record.phase;
        let refused = |why| Error::Refused { volume, phase, why };
        if phase != Phase::Serving {
            return Err(refused(Why::Ended));
        }
        let serve = (record.device_id, record.owner_tag);
        let switch = Switch {
            inner,
            volume,
            serve,
        };
        match &record.coming_write {
            Some(coming) if coming.id == next.id => {
                let coming = coming.clone();
                return switch.seal(record, coming).await;
            }
            Some(_) => return Err(refused(Why::SealUnfinished)),
            None => {}
        }
        if let Some(seal) = record.held_seal {
            switch.release(&record, seal).await?;
        }
        // The record says the switch already.
        if record.write.id == next.id {
            let layer = record.layers.last();
            let layer = layer.ok_or_else(|| refused(Why::OtherSpec))?;
            return Ok(Sealed::Layer {
                layer: layer.id,
                length: layer.size,
            });
        }
        switch.hold(record, next).await
    }
}

impl Inner {
    /// Looks after the seal of `volume` until its record says none: tells a
    /// person while it lasts, and goes on with it when no call does. Once for
    /// each volume.
    pub(crate) fn tend(self: &Arc<Self>, volume: Uuid) {
        let mut holds = self.holds.lock().unwrap_or_else(PoisonError::into_inner);
        if let Entry::Vacant(entry) = holds.entry(volume) {
            let since = *entry.insert(Instant::now());
            tokio::spawn(tend(Arc::downgrade(self), volume, since));
        }
    }

    /// Takes `volume` out of the holds, and says the age of the oldest one.
    fn hold_ended(&self, volume: Uuid) {
        let mut holds = self.holds.lock().unwrap_or_else(PoisonError::into_inner);
        holds.remove(&volume);
        oldest(holds.values());
    }

    /// One look at the seal of `volume`. `false` when there is none left.
    async fn look_at_seal(self: &Arc<Self>, volume: Uuid) -> Result<bool, Error> {
        // A call that has the volume goes on with the seal itself.
        let gate = self.locks.owned_gate(volume);
        let Ok(_held) = gate.try_lock() else {
            return Ok(true);
        };
        let Some(mut record) = self.read(volume).await? else {
            return Ok(false);
        };
        self.settle(volume, &mut record).await?;
        let Some(seal) = record.held_seal else {
            return Ok(false);
        };
        // Only the host's word: a program that does not answer may run.
        if matches!(self.state(volume).await, Ok(HostState::Gone)) {
            // A failed or deleted volume keeps its files as they are.
            if !matches!(record.phase, Phase::Failed(_)) && !record.deleted {
                // An undo that could not be done now is tried again.
                return Ok(!self.end_dead_seal(volume, &record, seal).await?);
            }
            return Ok(false);
        }
        let serve = (record.device_id, record.owner_tag);
        let switch = Switch {
            inner: self,
            volume,
            serve,
        };
        match (record.phase, record.coming_write.clone()) {
            (Phase::Serving, Some(coming)) => drop(switch.seal(record, coming).await?),
            (Phase::Serving, None) => switch.release(&record, seal).await?,
            // The program of a volume that failed or is to stop still holds
            // its writes, until it is gone.
            _ => return Ok(true),
        }
        Ok(true)
    }
}

fn oldest<'a>(since: impl Iterator<Item = &'a Instant>) {
    let age = since.map(Instant::elapsed).max().unwrap_or_default();
    gauge(OLDEST_HOLD, age.as_secs_f64() * 1000.0, &[]);
}

async fn tend(inner: Weak<Inner>, volume: Uuid, since: Instant) {
    let mut tell_at = TELL_AFTER;
    loop {
        sleep(TEND_PAUSE).await;
        let Some(inner) = inner.upgrade() else {
            return;
        };
        if inner.usable().is_err() {
            return;
        }
        {
            let holds = inner.holds.lock().unwrap_or_else(PoisonError::into_inner);
            oldest(holds.values());
            // The seal ended; a later one has a task of its own.
            if holds.get(&volume) != Some(&since) {
                return;
            }
        }
        if since.elapsed() >= tell_at {
            tracing::error!(
                %volume,
                "a seal holds the writes of this volume for too long; a person must look"
            );
            tell_at += TELL_EVERY;
        }
        match inner.look_at_seal(volume).await {
            Ok(true) => {}
            Ok(false) => return inner.hold_ended(volume),
            Err(error) => tracing::warn!(%volume, %error, "a seal has not ended"),
        }
    }
}

impl Switch<'_> {
    /// Steps one to three.
    async fn hold(self, record: Record, next: NewWrite) -> Result<Sealed, Error> {
        let Self {
            inner,
            volume,
            serve,
        } = self;
        let (seal, write) = (next.id, record.write.id);
        let identity = record.clone();
        // Before the write: one that is not known to be synced can stand.
        inner.tend(volume);
        let named = next.clone();
        self.write_record(move |dir| dir.open_seal(&identity.identity(), write, &named))
            .await?;
        inner.at(Step::SealOpened).await;
        let limit = inner.config.control_limit;
        let socket = inner.config.socket_of(volume);
        let ask = SealHold { seal, write };
        let asked = inner.control.seal_hold(&socket, ask, limit);
        let held = match self.ask(limit, asked).await {
            Ok(Ok(held)) if (held.seal, held.write) == (seal, write) => held,
            Ok(Ok(_)) => return Err(self.other_answer()),
            Ok(Err(refusal)) => {
                self.release(&record, seal).await?;
                return match refusal {
                    SealRefusal::NotHeld => Ok(Sealed::HoldRanOut),
                    refusal => Err(self.refusal(&record, refusal)),
                };
            }
            // The program may hold the writes all the same, and nothing was
            // asked that changes a file.
            Err(error) => {
                let _ = self.release(&record, seal).await;
                return Err(error);
            }
        };
        inner.at(Step::SealHeld).await;
        // The program synced the write file. A flush that failed there, or
        // before, ends the volume.
        let word = inner.flush_word(volume, serve, limit).await;
        if inner.marked(volume).await? {
            inner.note_flush_failed(volume, serve);
        }
        if inner.flush_failed(volume, serve) {
            return inner.fail(volume, serve).await.map(Sealed::Failed);
        }
        if !matches!(word, Ok(true)) {
            self.release(&record, seal).await?;
            let (phase, why) = (record.phase, Why::FlushNotSaid);
            return Err(Error::Refused { volume, phase, why });
        }
        // Only now: a write that a flush lost must not read as none taken.
        if held.took_write == Some(false) {
            self.release(&record, seal).await?;
            return Ok(Sealed::NothingWritten);
        }
        let coming = coming_write(next, held);
        self.seal(record, coming).await
    }

    /// Steps three to six, from a record that names `coming` or takes it now.
    async fn seal(self, record: Record, coming: ComingWrite) -> Result<Sealed, Error> {
        let Self { inner, volume, .. } = self;
        let (seal, write) = (coming.id, record.write.id);
        // Also when the record names it already: the repeat syncs it, and no
        // byte of the seal is written before that.
        let (identity, named) = (record.clone(), coming.clone());
        let written = self
            .write_record(move |dir| dir.begin_seal(&identity.identity(), write, named))
            .await;
        if let Err(error) = written {
            // A rule refused: the record does not name the coming file, so
            // nothing was asked to seal and writes go on. After another error
            // the file can stand in the record.
            if refused_by_rule(&error) {
                let _ = self.release(&record, seal).await;
            }
            return Err(error);
        }
        inner.at(Step::SealRecorded).await;
        let limit = inner.config.control_limit;
        let socket = inner.config.socket_of(volume);
        let ask = SealSwitch {
            seal,
            write,
            coming: WriteFile {
                id: coming.id,
                parent: Some(write),
                data: coming.data.clone(),
                index: coming.index.clone(),
            },
        };
        let asked = inner.control.seal_switch(&socket, ask, limit);
        let switched = match self.ask(limit, asked).await? {
            Ok(switched) if (switched.seal, switched.coming) == (seal, coming.id) => switched,
            Ok(_) => return Err(self.other_answer()),
            Err(refusal @ (SealRefusal::NotHeld | SealRefusal::Undone)) => {
                let identity = record.clone();
                self.write_record(move |dir| dir.drop_seal(&identity.identity(), write))
                    .await?;
                inner.at(Step::SealDropped).await;
                self.go_on(&record, seal, write).await?;
                return Ok(match refusal {
                    SealRefusal::Undone => Sealed::Undone,
                    _ => Sealed::HoldRanOut,
                });
            }
            Err(SealRefusal::Failed) => return self.fail_seal(&record).await,
            Err(refusal) => return Err(self.refusal(&record, refusal)),
        };
        inner.at(Step::SealSwitched).await;
        // The record names these files from here on, so each must stand.
        let directory = inner.config.directory_of(volume);
        let names = [
            record.write.data.clone(),
            coming.data.clone(),
            coming.index.clone(),
        ];
        let stands = move || {
            let is_file = |name: &String| {
                let found = directory.join(name).symlink_metadata();
                found.is_ok_and(|found| found.is_file())
            };
            names.iter().all(is_file)
        };
        if !blocking(stands).await? {
            return Err(self.other_answer());
        }
        let sealed = SealedLayer {
            id: write,
            size: switched.length,
            local: LocalFile {
                file: record.write.data.clone(),
                digest: None,
            },
            key: None,
        };
        let (identity, next) = (record.clone(), coming.id);
        self.write_record(move |dir| dir.finish_seal(&identity.identity(), write, sealed, next))
            .await?;
        inner.at(Step::SealFinished).await;
        self.go_on(&record, seal, write).await?;
        inner.at(Step::SealWentOn).await;
        Ok(Sealed::Layer {
            layer: write,
            length: switched.length,
        })
    }

    /// The go-on of a seal whose record names no coming write file: nothing
    /// was asked to seal, or the record says how that ended.
    async fn release(self, record: &Record, seal: Uuid) -> Result<(), Error> {
        let write = match record.layers.last() {
            Some(layer) if record.write.id == seal => layer.id,
            _ => record.write.id,
        };
        self.go_on(record, seal, write).await
    }

    /// Tells the program to let writes go on, and takes the ID of the seal
    /// out of the record when it answered.
    async fn go_on(self, record: &Record, seal: Uuid, write: Uuid) -> Result<(), Error> {
        let limit = self.inner.config.control_limit;
        let socket = self.inner.config.socket_of(self.volume);
        // Never from what this call did: the record says it, synced.
        let identity = record.clone();
        self.write_record(move |dir| dir.may_go_on(&identity.identity(), seal))
            .await?;
        let ask = SealGoOn { seal, write };
        let asked = self.inner.control.seal_go_on(&socket, ask, limit);
        match self.ask(limit, asked).await? {
            Ok(going) if going.seal == seal => {}
            _ => return Err(self.other_answer()),
        }
        let identity = record.clone();
        self.write_record(move |dir| dir.close_seal(&identity.identity(), seal))
            .await?;
        self.inner.hold_ended(self.volume);
        Ok(())
    }

    async fn fail_seal(self, record: &Record) -> Result<Sealed, Error> {
        let reason = FailReason::SealFailed;
        let identity = record.clone();
        self.write_record(move |dir| dir.set_phase(&identity.identity(), Phase::Failed(reason)))
            .await?;
        let state = VolumeState::Failed(reason);
        self.inner.note(self.volume, self.serve, state);
        Ok(Sealed::Failed(reason))
    }

    async fn write_record(
        self,
        work: impl FnOnce(&RecordDir) -> Result<(), RecordError> + Send + 'static,
    ) -> Result<(), Error> {
        let writing = self.inner.writing().await?;
        self.inner.change(&writing, self.volume, false, work).await
    }

    /// One request to the program, as a step that writes, within `limit`.
    async fn ask<T>(
        self,
        limit: Duration,
        call: impl Future<Output = Result<T, ControlError>>,
    ) -> Result<T, Error> {
        let volume = self.volume;
        let answer = self.inner.step(within(after(limit), call)).await?;
        let answer = answer.unwrap_or(Err(ControlError::TimedOut));
        answer.map_err(|source| Error::Control { volume, source })
    }

    fn other_answer(self) -> Error {
        Error::Control {
            volume: self.volume,
            source: ControlError::OtherAnswer,
        }
    }

    fn refusal(self, record: &Record, refusal: SealRefusal) -> Error {
        match refusal {
            SealRefusal::OtherFile => Error::Refused {
                volume: self.volume,
                phase: record.phase,
                why: Why::OtherSpec,
            },
            _ => self.other_answer(),
        }
    }
}

/// Whether the record refused the coming file itself.
fn refused_by_rule(error: &Error) -> bool {
    use RecordError::{Invalid, LayersFull, UsedAgain};
    matches!(
        error,
        Error::Record {
            source: LayersFull | UsedAgain | Invalid(_),
            ..
        }
    )
}

fn coming_write(next: NewWrite, held: SealHeld) -> ComingWrite {
    ComingWrite {
        syncing: false,
        id: next.id,
        data: next.data,
        index: next.index,
        old_data_len: held.length,
        old_index_len: held.index_length,
        virtual_size: held.virtual_size,
    }
}
