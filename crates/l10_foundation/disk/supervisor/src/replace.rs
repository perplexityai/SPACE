//! The rest of a volume, the record of its next attach in this boot, and
//! the way back for one whose flush is not known.

use std::time::Duration;

use pplx_space_disk_record::{FailReason, Phase, Record, RecordDir, RecordError, Replace};
use tokio::time::Instant;
use uuid::Uuid;

use crate::control::{ControlError, RestAnswer};
use crate::supervisor::{Inner, NO_ANSWER, Step, blocking, record_error, same_serve};
use crate::{
    DeviceEnd, Endpoint, Error, Supervisor, Synced, VolumeSpec, VolumeState, Why, after, within,
};

/// The time since the host booted, for a recovery's time. 0 when the host
/// does not say: the time is then only a count.
fn since_boot_ms() -> u64 {
    let uptime = std::fs::read_to_string("/proc/uptime").unwrap_or_default();
    let seconds = uptime.split_whitespace().next();
    let seconds = seconds.and_then(|seconds| seconds.parse::<f64>().ok());
    seconds.map_or(0, |seconds| {
        Duration::from_secs_f64(seconds).as_millis() as u64
    })
}

/// How [`Supervisor::rest`] went.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Rested {
    /// The record is at rest: the volume can be served again in this boot.
    AtRest,
    /// The write file holds writes. Nothing changed: seal it and call again.
    HoldsWrites,
    /// No mark was written: the limit passed first, or no program of the
    /// volume answers. A repeat is safe.
    NotInTime,
    /// No mark was written: the program answered, and did not say for this
    /// serve that no flush had failed. A repeat is safe.
    NotKnown,
    /// The volume failed. It gets no mark.
    Failed(FailReason),
}

/// What a volume at rest, or one that holds writes, has.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Counted {
    /// The count of layers in the record.
    pub layers: usize,
    /// Whether the write file took a write; `None` is not known.
    pub took_write: Option<bool>,
    /// The serve counter of the record.
    pub serve_counter: u64,
}

impl Counted {
    /// Whether a file system may be made on the volume: only with no layer
    /// and the program's word that the write file took no write.
    pub fn may_make_file_system(&self) -> bool {
        self.layers == 0 && self.took_write == Some(false)
    }
}

/// How [`Supervisor::rest_and_count`] went.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Count {
    /// The count and the word.
    Said(Counted),
    /// As [`Rested::NotInTime`].
    NotInTime,
    /// As [`Rested::NotKnown`].
    NotKnown,
    /// The volume failed.
    Failed(FailReason),
}

impl Supervisor {
    /// Puts a volume at rest as [`Supervisor::rest`] does, then asks its
    /// program how it is and counts the layers in the record. The volume's
    /// lock is held from the request to rest to the answer.
    ///
    /// This call is for the end of a serving: a stop, a suspend or an
    /// unmount. It is never for a checkpoint of a running sandbox, which is
    /// a seal. After a count that allows a file system, the caller serves
    /// the volume anew before it makes one.
    ///
    /// A program that came to rest takes no write from then on, and the
    /// record is marked at rest: to write again, the volume is stopped and
    /// served with a higher serve counter. A write file that holds writes is
    /// said as `took_write` `Some(true)`, and nothing changes. A program
    /// that is not the one of the record is an error. The call runs to its
    /// end also when its caller goes away, as long as the runtime lives.
    pub async fn rest_and_count(&self, volume: Uuid, limit: Duration) -> Result<Count, Error> {
        let (rested, count) = Self::own(self.clone().rest_now(volume, limit, true)).await?;
        Ok(count.unwrap_or(match rested {
            Rested::NotInTime => Count::NotInTime,
            Rested::Failed(reason) => Count::Failed(reason),
            // The other two come with a count.
            Rested::NotKnown | Rested::AtRest | Rested::HoldsWrites => Count::NotKnown,
        }))
    }

    /// Puts a volume at rest, so that it can be served again in this boot.
    ///
    /// The caller has sealed the write file and unbound the device, and
    /// calls this before it stops the program. The device is synced, the
    /// program is asked to come to rest, and then whether a flush failed.
    /// Only when all of it ended well, and the program said that none had,
    /// the record gets the mark. [`Supervisor::stop`] never writes it. A record
    /// that is failed or at rest answers with no sync; one that still starts
    /// is refused. The call runs to its end also when its caller goes away,
    /// as long as the runtime lives.
    ///
    /// The seal's change is written to the record before this call. A
    /// program that then answers another write file than the record names is
    /// a fault and not a wait: the call is an error,
    /// [`RecordError::NotTheWriteFile`], and nothing is written.
    ///
    /// [`RecordError::NotTheWriteFile`]: pplx_space_disk_record::RecordError::NotTheWriteFile
    ///
    /// After [`Rested::NotInTime`] or an error the program can be at rest
    /// all the same, and the next [`Supervisor::start`] puts it there,
    /// unless a seal came first.
    pub async fn rest(&self, volume: Uuid, limit: Duration) -> Result<Rested, Error> {
        let rest = self.clone().rest_now(volume, limit, false);
        Self::own(rest).await.map(|(rested, _)| rested)
    }

    /// Starts a stopped volume on the same write file, when its last flush
    /// is not known to be good ([`Record::flush_known`]). A good flush and a
    /// clean stop then make it known. `spec` is the one of the record. The
    /// start has a new owner tag; with none to be had the call is
    /// [`Error::Tag`] and nothing is ended. A failed flush of the earlier
    /// serve, also one told later, still fails the volume.
    ///
    /// A record of another spec, a failed one and one whose flush is known
    /// are [`Error::Refused`], and so is a record that is not stopping. A
    /// marked volume is written as failed first and then refused. The old
    /// device is ended before the program starts. A start that fails leaves
    /// the record stopping and not at rest. A record that stays busy at the
    /// move to serving is different: the program is left running and the
    /// record starting, and [`Supervisor::serve`] with the same spec goes on.
    /// On [`Why::NotStopped`] the caller on the node always goes to that
    /// plain serve and never repeats this call. A `spec` without
    /// [`VolumeSpec::file_system_made`] is refused as by a serve.
    /// A record of another boot has no way back.
    ///
    /// [`Record::flush_known`]: pplx_space_disk_record::Record::flush_known
    pub async fn serve_again(&self, spec: VolumeSpec) -> Result<Endpoint, Error> {
        Self::own(self.clone().serve_again_now(spec)).await
    }

    async fn serve_again_now(self, spec: VolumeSpec) -> Result<Endpoint, Error> {
        let (inner, volume) = (&self.inner, spec.id);
        inner.usable()?;
        inner.started(volume)?;
        if !spec.file_system_made {
            return Err(inner.not_made(volume).await);
        }
        let gate = inner.locks.gate(&volume);
        let held = gate.lock().await;
        let record = inner.to_start_again(&spec).await?;
        let serve = (record.device_id, record.owner_tag);
        // Before anything is ended: with no new tag the old serve stays.
        let next = inner.tags.next();
        let owner_tag = next.map_err(|source| Error::Tag { volume, source })?;
        if owner_tag == serve.1 {
            return Err(record_error(volume, RecordError::SameOwnerTag));
        }
        inner.gone(volume).await?;
        let end = inner.end_device(held, volume, serve);
        if end.await? == DeviceEnd::NotInTime {
            let source = NO_ANSWER.into();
            return Err(Error::Device { volume, source });
        }
        inner.at(Step::ServeDeviceEnded).await;
        let held = gate.lock().await;
        // The lock was free: the record and the program are asked again.
        let record = inner.to_start_again(&spec).await?;
        if (record.device_id, record.owner_tag) != serve {
            let (phase, why) = (record.phase, Why::Ended);
            return Err(Error::Refused { volume, phase, why });
        }
        inner.gone(volume).await?;
        let writing = inner.writing().await?;
        let at_ms = since_boot_ms();
        let again = move |dir: &RecordDir| {
            dir.set_file_system_made(&record.identity())?;
            dir.start_again_as(&record.identity(), owner_tag, at_ms)
        };
        let changed = inner.change(&writing, volume, false, again).await;
        drop(writing);
        let record = inner.read(volume).await;
        // Also after a failed change: a record can have the new tag then.
        match &record {
            Ok(Some(now)) if now.owner_tag == owner_tag => {
                inner.note_again(volume, serve, (now.device_id, owner_tag));
            }
            Err(_) => inner.may_be_again(volume, serve, owner_tag),
            _ => {}
        }
        changed?;
        let record = record?.ok_or(Error::NoRecord { volume })?;
        inner.refuse_lost_flush(volume, &record).await?;
        inner.bring_up(held, volume, record).await
    }

    /// The rest, and with `counts` the count after it.
    async fn rest_now(
        self,
        volume: Uuid,
        limit: Duration,
        counts: bool,
    ) -> Result<(Rested, Option<Count>), Error> {
        let inner = &self.inner;
        inner.usable()?;
        let deadline = after(limit);
        let control_limit = inner.config.control_limit;
        let remaining = || {
            deadline.map_or(control_limit, |deadline| {
                let left = deadline.saturating_duration_since(Instant::now());
                left.min(control_limit)
            })
        };
        let gate = inner.locks.gate(&volume);
        let Some(held) = within(deadline, gate.lock()).await else {
            return Ok((Rested::NotInTime, None));
        };
        let serve = match inner.to_rest(volume).await? {
            (record, Some(answer)) => {
                let left = counts.then(&remaining);
                return inner.counted(volume, &record, answer, left).await;
            }
            (record, None) => (record.device_id, record.owner_tag),
        };
        drop(held);
        // With no lock held: a sync that hangs must not hold up a stop.
        let left = deadline.map_or(limit, |deadline| {
            deadline.saturating_duration_since(Instant::now())
        });
        match self.clone().sync_now(volume, left).await? {
            Synced::Done => {}
            Synced::NotInTime => return Ok((Rested::NotInTime, None)),
            // `sync_now` never answers this. The arm is here because the
            // type has it.
            Synced::NotKnown => return Ok((Rested::NotKnown, None)),
            Synced::Failed(reason) => return Ok((Rested::Failed(reason), None)),
        }
        let Some(_held) = within(deadline, gate.lock()).await else {
            return Ok((Rested::NotInTime, None));
        };
        let record = match inner.to_rest(volume).await? {
            (record, Some(answer)) => {
                let left = counts.then(&remaining);
                return inner.counted(volume, &record, answer, left).await;
            }
            // The sync was of an attachment that is not there any more.
            (record, None) if (record.device_id, record.owner_tag) != serve => {
                return Ok((Rested::NotInTime, None));
            }
            (record, None) => record,
        };
        // One step that writes, from the request on: a close waits for the
        // mark of a program that came to rest.
        let writing = inner.writing().await?;
        let left = remaining();
        if left.is_zero() {
            return Ok((Rested::NotInTime, None));
        }
        // The intent is on disk before the program can come to rest: a
        // supervisor that goes away before the mark leaves the next one to
        // ask again.
        let identity = record.clone();
        let intent = move |dir: &RecordDir| dir.set_rest_asked(&identity.identity(), true);
        inner.change(&writing, volume, false, intent).await?;
        inner.at(Step::RestIntended).await;
        let socket = inner.config.socket_of(volume);
        let asked = within(after(left), inner.control.rest(&socket, left)).await;
        let write = match asked {
            None | Some(Err(ControlError::TimedOut)) => return Ok((Rested::NotInTime, None)),
            Some(Err(source)) => return Err(Error::Control { volume, source }),
            Some(Ok(RestAnswer::HoldsWrites)) => {
                // Nothing came to rest, so there is nothing to finish.
                let identity = record.clone();
                let undo = move |dir: &RecordDir| dir.set_rest_asked(&identity.identity(), false);
                inner.change(&writing, volume, false, undo).await?;
                // `counted` takes the gate of a step that writes for itself.
                drop(writing);
                let left = counts.then(&remaining);
                let rested = Rested::HoldsWrites;
                return inner.counted(volume, &record, rested, left).await;
            }
            Some(Ok(RestAnswer::Resting { write })) => write,
        };
        inner.at(Step::RestAsked).await;
        // The mark lets a later serve remove the write file, so it needs
        // the program's word that no flush had failed.
        let word = inner.flush_word(volume, serve, remaining()).await;
        if inner.marked(volume).await? {
            inner.note_flush_failed(volume, serve);
        }
        // A flush can have failed while the program was asked: a volume
        // that lost a flush gets no mark.
        if inner.flush_failed(volume, serve) {
            // `fail` takes the gate of a step that writes for itself.
            drop(writing);
            let reason = inner.fail(volume, serve).await?;
            return Ok((Rested::Failed(reason), None));
        }
        match word {
            Ok(true) => {}
            Ok(false) => return Ok((Rested::NotKnown, None)),
            Err(ControlError::TimedOut) => return Ok((Rested::NotInTime, None)),
            Err(source) => return Err(Error::Control { volume, source }),
        }
        // The record refuses a write file that is not its own.
        let marked = record.clone();
        let mark = move |dir: &RecordDir| dir.rest(&marked.identity(), write);
        // The program rests, so the endpoint goes before the record moves: a
        // write that fails can have left the mark in place.
        inner.note(volume, serve, VolumeState::Stopping);
        inner.change(&writing, volume, false, mark).await?;
        inner.at(Step::RestRecorded).await;
        drop(writing);
        let left = counts.then(&remaining);
        inner.counted(volume, &record, Rested::AtRest, left).await
    }
}

impl Supervisor {
    /// Finishes each rest that a supervisor before this one asked for and
    /// did not record, by the same steps as [`Supervisor::rest`]: a sync of
    /// the device, then the program. One that does not end leaves the intent
    /// in the record, and the start goes on.
    pub(crate) async fn finish_rests(&self) {
        let volumes: Vec<Uuid> = self.inner.entries().keys().copied().collect();
        for volume in volumes {
            let Ok(Some(record)) = self.inner.read(volume).await else {
                continue;
            };
            if !record.rest_asked || record.phase != Phase::Serving {
                continue;
            }
            let limit = self.inner.config.control_limit;
            let rested = self.clone().rest_now(volume, limit, false).await;
            if !matches!(rested, Ok((Rested::AtRest | Rested::HoldsWrites, _))) {
                tracing::warn!(%volume, ?rested, "a rest that was asked for did not end");
            }
        }
    }
}

impl Inner {
    /// `rested`, and with a `limit` the count that goes with it. The caller
    /// holds the volume's lock and no gate of a step that writes.
    async fn counted(
        &self,
        volume: Uuid,
        record: &Record,
        rested: Rested,
        limit: Option<Duration>,
    ) -> Result<(Rested, Option<Count>), Error> {
        let Some(limit) = limit else {
            return Ok((rested, None));
        };
        if !matches!(rested, Rested::AtRest | Rested::HoldsWrites) {
            return Ok((rested, None));
        }
        let health = match self.health(volume, limit).await {
            Ok(health) => health,
            Err(ControlError::TimedOut) => return Ok((Rested::NotInTime, None)),
            Err(source) => return Err(Error::Control { volume, source }),
        };
        let serve = (record.device_id, record.owner_tag);
        if (health.device_id, health.owner_tag) != serve {
            let source = ControlError::OtherAnswer;
            return Err(Error::Control { volume, source });
        }
        if health.flush_failed == Some(true) {
            self.hear(volume, serve);
            let reason = self.fail(volume, serve).await?;
            return Ok((Rested::Failed(reason), None));
        }
        let took_write = if rested == Rested::HoldsWrites {
            Some(true)
        } else {
            health.took_write
        };
        let counted = Counted {
            layers: record.layers.len(),
            took_write,
            serve_counter: record.serve_counter,
        };
        Ok((rested, Some(Count::Said(counted))))
    }

    /// The record that [`Supervisor::serve_again`] may start.
    async fn to_start_again(&self, spec: &VolumeSpec) -> Result<Record, Error> {
        let volume = spec.id;
        let record = self.read(volume).await?;
        let mut record = record.ok_or(Error::NoRecord { volume })?;
        // A volume that was to be deleted is not started again, also when
        // the record could not say so.
        if record.deleted || self.unmarked().contains(&volume) {
            let (phase, why) = (record.phase, Why::Deleted);
            return Err(Error::Refused { volume, phase, why });
        }
        self.settle(volume, &mut record).await?;
        let phase = record.phase;
        let why = match same_serve(&record, spec) {
            Err(why) => why,
            Ok(()) => match phase {
                // A program would write where the undo of the seal cuts. The
                // keeper of the seal ends it; this call does not.
                Phase::Stopping if record.coming_write.is_some() || record.held_seal.is_some() => {
                    Why::SealUnfinished
                }
                Phase::Stopping if !record.flush_known() => return Ok(record),
                Phase::Stopping | Phase::Failed(_) => Why::Ended,
                Phase::Starting | Phase::Serving => Why::NotStopped,
            },
        };
        Err(Error::Refused { volume, phase, why })
    }

    /// The record that a rest works on, and its answer when the record
    /// alone gives it. The caller holds the volume's lock.
    async fn to_rest(&self, volume: Uuid) -> Result<(Record, Option<Rested>), Error> {
        let record = self.read(volume).await?;
        let mut record = record.ok_or(Error::NoRecord { volume })?;
        self.settle(volume, &mut record).await?;
        let answer = match record.phase {
            Phase::Failed(reason) => Some(Rested::Failed(reason)),
            _ if record.at_rest => Some(Rested::AtRest),
            // Its endpoint was never answered: there is nothing to suspend.
            phase @ Phase::Starting => {
                let why = Why::NotLive;
                return Err(Error::Refused { volume, phase, why });
            }
            // A program that came to rest during a seal would take no write
            // again, and the record would not take the rest. Said here, so
            // that nothing is synced for a rest that is refused.
            phase @ (Phase::Serving | Phase::Stopping) if record.held_seal.is_some() => {
                let why = Why::SealUnfinished;
                return Err(Error::Refused { volume, phase, why });
            }
            Phase::Serving | Phase::Stopping => None,
        };
        Ok((record, answer))
    }

    /// Puts the record of a failed start at rest, when its endpoint was
    /// never answered and its device is gone. The caller has seen the
    /// program killed and the record moved to stopping. `record` is the one
    /// that the start began with, and `held` is the volume's lock, which is
    /// given up while the device is ended.
    ///
    /// A record that cannot get the mark stays without it, and the next
    /// attach is refused. `true` when the record got the mark.
    pub(crate) async fn rest_failed_start(
        &self,
        held: impl Sized + Send,
        volume: Uuid,
        record: &Record,
    ) -> bool {
        // Only a record in phase starting with no recovery was never
        // answered: a guest of any other may have written.
        if record.phase != Phase::Starting || !record.recoveries.is_empty() {
            return false;
        }
        // Noted while the lock is held, so that a serve in the wait is told
        // to ask again.
        self.marks().insert(volume);
        let marked = self.mark_failed_start(held, volume, record).await;
        self.marks().remove(&volume);
        marked
    }

    async fn mark_failed_start(
        &self,
        held: impl Sized + Send,
        volume: Uuid,
        record: &Record,
    ) -> bool {
        let serve = (record.device_id, record.owner_tag);
        let ended = self.end_device(held, volume, serve);
        if !matches!(
            ended.await,
            Ok(DeviceEnd::Ended | DeviceEnd::NotThere | DeviceEnd::NotOurs)
        ) {
            return false;
        }
        self.at(Step::FailedStartEnded).await;
        let gate = self.locks.gate(&volume);
        let _held = gate.lock().await;
        let Ok(Some(mut now)) = self.read(volume).await else {
            return false;
        };
        // The lock was given up: the record can be gone or of another serve.
        if (now.device_id, now.owner_tag) != serve || self.settle(volume, &mut now).await.is_err() {
            return false;
        }
        let Ok(writing) = self.writing().await else {
            return false;
        };
        // The record refuses the mark when it failed in the meantime.
        let mark = move |dir: &RecordDir| dir.rest(&now.identity(), now.write.id);
        let until = after(self.config.stop_limit);
        let marked = self.while_busy(&writing, volume, until, mark).await;
        if let Err(error) = &marked {
            tracing::warn!(%volume, %error, "a failed start left its record not at rest");
        }
        marked.is_ok()
    }

    /// The record that a new attach with `spec` puts in the place of `old`.
    pub(crate) fn attach_record(&self, spec: &VolumeSpec, old: &Record, owner_tag: u64) -> Record {
        let spec = spec.clone();
        Record {
            boot_id: self.config.boot_id.clone(),
            volume_id: spec.id.to_string(),
            holder: spec.holder,
            bind_counter: spec.bind_counter,
            list_version: spec.list_version,
            node_counter: spec.node_counter,
            serve_counter: spec.serve_counter,
            layers: spec.layers,
            write: spec.write,
            device_id: old.device_id,
            owner_tag,
            phase: Phase::Starting,
            at_rest: false,
            flushed_at_stop: false,
            file_system_made: spec.file_system_made,
            writes_in_doubt: false,
            rest_asked: false,
            recoveries: Vec::new(),
            deleted: false,
            coming_write: None,
            held_seal: None,
        }
    }

    /// Asks the record whether it takes `new` in the place of `old`, and
    /// writes nothing. The replace itself asks again when it writes.
    pub(crate) async fn check_attach(
        &self,
        volume: Uuid,
        old: &Record,
        new: Record,
    ) -> Result<(), Error> {
        let directory = self.config.directory_of(volume);
        let old = old.clone();
        let checked = blocking(move || {
            let with = Replace::Attach(new);
            RecordDir::open(&directory)?.check_replace(&old.identity(), with)
        });
        let checked = checked.await?;
        checked.map_err(|source| record_error(volume, source))
    }

    /// Writes the record of a new attach in the place of a record at rest,
    /// and removes the files that only the old one named. The caller holds
    /// the volume's lock and has seen the program and the device gone.
    pub(crate) async fn attach_again(
        &self,
        volume: Uuid,
        new: Record,
        old: Record,
    ) -> Result<Record, Error> {
        self.at(Step::ReplaceChecked).await;
        let writing = self.writing().await?;
        let before = old.clone();
        let serve = (old.device_id, old.owner_tag);
        // With no layer a new attach may take the old write file again.
        let same_file = old.write.id == new.write.id;
        let next_tag = new.owner_tag;
        let replace = move |dir: &RecordDir| {
            let replaced = dir.replace(&before.identity(), Replace::Attach(new));
            replaced.map(drop)
        };
        let changed = self.change(&writing, volume, false, replace).await;
        // Also after a failed change: the new record can be there then.
        if same_file {
            match self.read(volume).await {
                Ok(Some(now)) if now.owner_tag != serve.1 => {
                    self.note_again(volume, serve, (now.device_id, now.owner_tag));
                }
                Err(_) => self.may_be_again(volume, serve, next_tag),
                _ => {}
            }
        }
        changed?;
        self.at(Step::ReplaceRecorded).await;
        // The record that was written has the values that it took over.
        let record = self.read(volume).await?;
        let record = record.ok_or(Error::NoRecord { volume })?;
        // A mark can have come since the record was written. Nothing is removed
        // then, and the start that follows looks again.
        match self.marked(volume).await {
            Ok(false) => self.remove_dropped(volume, &old, &record).await?,
            _ => tracing::warn!(
                %volume,
                "the files of the old record stay: the volume is marked, or that is not known"
            ),
        }
        drop(writing);
        if same_file {
            self.refuse_lost_flush(volume, &record).await?;
        }
        Ok(record)
    }

    /// Writes a failed flush of an earlier serve of the record's write file,
    /// when one is noted, and then refuses the start. The caller holds the
    /// volume's lock and no gate of a step that writes.
    async fn refuse_lost_flush(&self, volume: Uuid, record: &Record) -> Result<(), Error> {
        let serve = (record.device_id, record.owner_tag);
        if !self.flush_failed(volume, serve) {
            return Ok(());
        }
        let phase = Phase::Failed(self.fail(volume, serve).await?);
        let why = Why::Ended;
        Err(Error::Refused { volume, phase, why })
    }

    /// Removes the old write file and the layer files that the new record
    /// does not name, after the rename. A file that cannot be removed stays
    /// until the removal of the next boot. The caller holds the gate of a
    /// step that writes.
    async fn remove_dropped(&self, volume: Uuid, old: &Record, new: &Record) -> Result<(), Error> {
        let kept: Vec<&String> = files(new).collect();
        let directory = self.config.directory_of(volume);
        let dropped: Vec<_> = files(old)
            .filter(|name| !kept.contains(name))
            .map(|name| directory.join(name))
            .collect();
        blocking(move || {
            for path in dropped {
                if let Err(error) = std::fs::remove_file(&path) {
                    tracing::warn!(%volume, %error, "a file of the old record stays");
                }
            }
        })
        .await
    }
}

/// The names of the files that a record names.
fn files(record: &Record) -> impl Iterator<Item = &String> {
    let layers = record
        .layers
        .iter()
        .filter_map(|layer| layer.local.as_ref());
    let layers = layers.map(|local| &local.file);
    layers.chain([&record.write.data, &record.write.index])
}

#[cfg(test)]
mod tests;
