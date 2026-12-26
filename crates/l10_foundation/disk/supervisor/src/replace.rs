//! The rest of a volume, and the record of its next attach in this boot.

use std::time::Duration;

use pplx_space_disk_record::{FailReason, Phase, Record, RecordDir, Replace};
use tokio::time::Instant;
use uuid::Uuid;

use crate::control::{ControlError, RestAnswer};
use crate::supervisor::{Inner, Step, blocking};
use crate::{DeviceEnd, Error, Supervisor, Synced, VolumeSpec, VolumeState, Why, after, within};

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
    /// The volume failed. It gets no mark.
    Failed(FailReason),
}

impl Supervisor {
    /// Puts a volume at rest, so that it can be served again in this boot.
    ///
    /// The caller has sealed the write file and unbound the device, and
    /// calls this before it stops the program. The device is synced, the
    /// program is asked to come to rest, and only when both ended well the
    /// record gets the mark. [`Supervisor::stop`] never writes it. A record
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
    pub async fn rest(&self, volume: Uuid, limit: Duration) -> Result<Rested, Error> {
        Self::own(self.clone().rest_now(volume, limit)).await
    }

    async fn rest_now(self, volume: Uuid, limit: Duration) -> Result<Rested, Error> {
        let inner = &self.inner;
        inner.usable()?;
        let deadline = after(limit);
        let gate = inner.locks.gate(&volume);
        let Some(held) = within(deadline, gate.lock()).await else {
            return Ok(Rested::NotInTime);
        };
        let serve = match inner.to_rest(volume).await? {
            (_, Some(answer)) => return Ok(answer),
            (record, None) => (record.device_id, record.owner_tag),
        };
        drop(held);
        // With no lock held: a sync that hangs must not hold up a stop.
        let left = deadline.map_or(limit, |deadline| {
            deadline.saturating_duration_since(Instant::now())
        });
        match self.sync_device(volume, left).await? {
            Synced::Done => {}
            Synced::NotInTime => return Ok(Rested::NotInTime),
            Synced::Failed(reason) => return Ok(Rested::Failed(reason)),
        }
        let Some(_held) = within(deadline, gate.lock()).await else {
            return Ok(Rested::NotInTime);
        };
        let record = match inner.to_rest(volume).await? {
            (_, Some(answer)) => return Ok(answer),
            // The sync was of an attachment that is not there any more.
            (record, None) if (record.device_id, record.owner_tag) != serve => {
                return Ok(Rested::NotInTime);
            }
            (record, None) => record,
        };
        // One step that writes, from the request on: a close waits for the
        // mark of a program that came to rest.
        let writing = inner.writing().await?;
        let control_limit = inner.config.control_limit;
        let left = deadline.map_or(control_limit, |deadline| {
            let left = deadline.saturating_duration_since(Instant::now());
            left.min(control_limit)
        });
        if left.is_zero() {
            return Ok(Rested::NotInTime);
        }
        let socket = inner.config.socket_of(volume);
        let asked = within(after(left), inner.control.rest(&socket, left)).await;
        let write = match asked {
            None | Some(Err(ControlError::TimedOut)) => return Ok(Rested::NotInTime),
            Some(Err(source)) => return Err(Error::Control { volume, source }),
            Some(Ok(RestAnswer::HoldsWrites)) => return Ok(Rested::HoldsWrites),
            Some(Ok(RestAnswer::Resting { write })) => write,
        };
        inner.at(Step::RestAsked).await;
        // A flush can have failed while the program was asked: a volume
        // that lost a flush gets no mark.
        if inner.flush_failed(volume, serve) {
            // `fail` takes the gate of a step that writes for itself.
            drop(writing);
            let reason = inner.fail(volume, serve).await?;
            return Ok(Rested::Failed(reason));
        }
        // The record refuses a write file that is not its own.
        let mark = move |dir: &RecordDir| dir.rest(&record.identity(), write);
        // The program rests, so the endpoint goes before the record moves: a
        // write that fails can have left the mark in place.
        inner.note(volume, serve, VolumeState::Stopping);
        inner.change(&writing, volume, false, mark).await?;
        inner.at(Step::RestRecorded).await;
        Ok(Rested::AtRest)
    }
}

impl Inner {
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
        let ended = self.end_device(held, volume, serve, Phase::Stopping).await;
        if !matches!(ended, Ok(DeviceEnd::Ended | DeviceEnd::NotThere)) {
            return false;
        }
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
        let marked = self.change(&writing, volume, false, mark).await;
        if let Err(error) = &marked {
            tracing::warn!(%volume, %error, "a failed start left its record not at rest");
        }
        marked.is_ok()
    }

    /// Writes the record of a new attach in the place of a record at rest,
    /// and removes the files that only the old one named. The caller holds
    /// the volume's lock and has seen the program and the device gone.
    pub(crate) async fn attach_again(
        &self,
        spec: VolumeSpec,
        old: Record,
    ) -> Result<Record, Error> {
        let volume = spec.id;
        self.at(Step::ReplaceChecked).await;
        // Before any write: with no tag, nothing is written.
        let tag = self.tags.next();
        let owner_tag = tag.map_err(|source| Error::Tag { volume, source })?;
        let writing = self.writing().await?;
        let new = Record {
            boot_id: self.config.boot_id.clone(),
            volume_id: volume.to_string(),
            holder: spec.holder,
            bind_counter: spec.bind_counter,
            list_version: spec.list_version,
            node_counter: spec.node_counter,
            layers: spec.layers,
            write: spec.write,
            device_id: old.device_id,
            owner_tag,
            phase: Phase::Starting,
            at_rest: false,
            recoveries: Vec::new(),
        };
        let before = old.clone();
        let replace = move |dir: &RecordDir| {
            let replaced = dir.replace(&before.identity(), Replace::Attach(new));
            replaced.map(drop)
        };
        self.change(&writing, volume, false, replace).await?;
        self.at(Step::ReplaceRecorded).await;
        // The record that was written has the values that it took over.
        let record = self.read(volume).await?;
        let record = record.ok_or(Error::NoRecord { volume })?;
        self.remove_dropped(volume, &old, &record).await?;
        Ok(record)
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
