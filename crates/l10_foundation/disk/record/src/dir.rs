//! The directory of one volume, and the calls that read and change the
//! record in it.

use std::ffi::OsStr;
use std::fs::File;
use std::io::{self, Read as _, Write as _};
use std::path::{Path, PathBuf};

use nix::errno::Errno;
use nix::fcntl::{AtFlags, OFlag, open, openat};
use nix::sys::stat::{Mode, fstatat};
use nix::unistd::{UnlinkatFlags, unlinkat};
use pplx_space_atomic_file::{Durability, WriteOptions, write_at_with};
use uuid::Uuid;

use crate::{
    FLUSH_FAILED_FILE, LOCK_FILE, Layer, LocalFile, MAX_LAYERS, MAX_RECORD_BYTES, MAX_RECOVERIES,
    PENDING_FILE, Phase, RECORD_DELETED_FILE, RECORD_FILE, Record, RecordError, Replaced,
    WriteFile, decode, decode_after, encode, encode_after,
};

#[cfg(test)]
mod tests;

/// Whose record a change expects. A change of a record that differs in one
/// of the three is refused and writes nothing.
///
/// A change does not look at the boot under which the record was written.
/// The caller reads the record with its boot first.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Identity<'a> {
    /// The volume that is served.
    pub volume_id: &'a str,
    /// The volume's bind counter.
    pub bind_counter: u64,
    /// The tag that the owner of the device gave it.
    pub owner_tag: u64,
}

impl Identity<'_> {
    fn check(&self, record: &Record) -> Result<(), RecordError> {
        if record.volume_id != self.volume_id {
            return Err(RecordError::OtherVolume);
        }
        if record.bind_counter != self.bind_counter {
            return Err(RecordError::OtherBind);
        }
        if record.owner_tag != self.owner_tag {
            return Err(RecordError::OtherOwner);
        }
        Ok(())
    }
}

impl Record {
    /// The identity that a change of this record must give.
    pub fn identity(&self) -> Identity<'_> {
        Identity {
            volume_id: &self.volume_id,
            bind_counter: self.bind_counter,
            owner_tag: self.owner_tag,
        }
    }
}

/// The layer that a seal makes of the write file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SealedLayer {
    /// The layer's ID: the ID of the write file that is sealed.
    pub id: Uuid,
    /// The layer's size.
    pub size: u64,
    /// The layer's file in the volume's directory.
    pub local: LocalFile,
    /// The key under which the layer is stored away from the host.
    pub key: Option<String>,
}

/// The write file that takes the place of a sealed one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewWrite {
    /// The new file's ID.
    pub id: Uuid,
    /// The name of the new data file.
    pub data: String,
    /// The name of the new index file.
    pub index: String,
}

/// What [`RecordDir::replace`] puts in the place of a record.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Replace {
    /// The record of a new attach of the volume, in the same boot.
    ///
    /// Its layers are the volume's list, as the caller has it now. A layer
    /// that the old record holds too keeps the old record's local file,
    /// digest and key where the list gives none.
    Attach(Record),
}

/// The directory of one volume, held open.
///
/// Each call opens this crate's files through the directory's descriptor,
/// never through a path, and follows no symlink. So the calls stay in the
/// directory that was opened, also when its path is renamed or replaced.
///
/// A change locks [`LOCK_FILE`] for its whole run, so two changes never mix,
/// in one process or in two, while the lock file stays. The lock is on the
/// file and not on its name: when a hand unlinks it under a change that
/// holds it, the next change makes a new file and locks that one, and the two
/// run at once. A change writes the new record to [`PENDING_FILE`], syncs it,
/// renames it over [`RECORD_FILE`] and syncs the directory. A reader takes no
/// lock: it sees the old record or the new one, whole.
#[derive(Debug)]
pub struct RecordDir {
    dir: File,
}

impl RecordDir {
    /// Opens the directory at `path`. The crate never makes it.
    ///
    /// The last component is not followed: a symlink there is
    /// [`RecordError::NotADirectory`], also with a trailing `/`.
    pub fn open(path: &Path) -> Result<Self, RecordError> {
        // With a trailing `/` the kernel follows a symlink in the last
        // component. Building the path from its components drops it.
        let path: PathBuf = path.components().collect();
        let flags = OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC;
        match open(&path, flags, Mode::empty()) {
            Ok(dir) => Ok(Self { dir: dir.into() }),
            Err(Errno::ENOENT) => Err(RecordError::NoDirectory),
            Err(Errno::ENOTDIR | Errno::ELOOP) => Err(RecordError::NotADirectory),
            Err(errno) => Err(RecordError::Io(errno.into())),
        }
    }

    /// Reads the record. `None` means that no file has the record's name,
    /// and nothing else: every other state of the file is an error.
    ///
    /// A directory that holds [`RECORD_DELETED_FILE`] is
    /// [`RecordError::Deleted`], and one that holds [`FLUSH_FAILED_FILE`] is
    /// [`RecordError::FlushFailedMark`], with a record or without. Each call
    /// that reads the record refuses the same.
    ///
    /// A record that was written under another boot than `boot_id` is
    /// [`RecordError::OtherBoot`].
    ///
    /// The call is not told which volume it is for: the caller compares the
    /// volume ID of the record.
    pub fn read(&self, boot_id: &str) -> Result<Option<Record>, RecordError> {
        let Some(record) = self.load()? else {
            return Ok(None);
        };
        if record.boot_id != boot_id {
            return Err(RecordError::OtherBoot);
        }
        Ok(Some(record))
    }

    /// Reads the record of whatever boot, for a caller that asks which files
    /// it names before it removes any. It gives no right to serve or change
    /// the volume. `None` is as for [`RecordDir::read`].
    pub fn read_of_any_boot(&self) -> Result<Option<Record>, RecordError> {
        self.load()
    }

    /// Writes the first record of the directory.
    ///
    /// When the same record is already there, the call is a repeat: it
    /// writes nothing and is `Ok`. A regular file with other bytes under
    /// the record's name is [`RecordError::Exists`], and stays. What
    /// [`RecordDir::read`] refuses before it parses is refused here with
    /// the same error: a thing that is not a regular file, a file larger
    /// than the limit, and a file that cannot be read.
    ///
    /// A volume has one owner. The call is safe to repeat only while no
    /// other change came between: after a remove it writes the record again.
    pub fn create(&self, record: &Record) -> Result<(), RecordError> {
        let bytes = encode(record)?;
        let _lock = self.lock()?;
        match self.load_bytes()? {
            None => self.store(&bytes),
            Some(there) if there == bytes => Ok(sync_directory(&self.dir)?),
            Some(_) => Err(RecordError::Exists),
        }
    }

    /// Moves the record to `phase`.
    ///
    /// The phase that the record already has writes nothing and is `Ok`. A
    /// move that [`Phase::can_move_to`] does not allow is
    /// [`RecordError::PhaseMove`]. A move to a failed phase ends the rest of
    /// a record.
    pub fn set_phase(&self, identity: &Identity<'_>, phase: Phase) -> Result<(), RecordError> {
        self.change(identity, |record| {
            let from = record.phase;
            if from != phase && !from.can_move_to(phase) {
                return Err(RecordError::PhaseMove { from, to: phase });
            }
            record.phase = phase;
            if matches!(phase, Phase::Failed(_)) {
                record.at_rest = false;
            }
            Ok(())
        })
        .map(drop)
    }

    /// Puts the record at rest: in one rename it gets [`Record::at_rest`]
    /// and phase [`Phase::Stopping`]. See the field for what the caller must
    /// have seen before this call.
    ///
    /// `expected_write` is the ID of the write file that the caller saw at
    /// rest; a record with another one is [`RecordError::NotTheWriteFile`].
    /// A failed record is [`RecordError::VolumeFailed`]. A record that is at
    /// rest already is a repeat: nothing is written and the call is `Ok`.
    pub fn rest(&self, old: &Identity<'_>, expected_write: Uuid) -> Result<(), RecordError> {
        self.change(old, |record| {
            if let Phase::Failed(reason) = record.phase {
                return Err(RecordError::VolumeFailed(reason));
            }
            if record.write.id != expected_write {
                return Err(RecordError::NotTheWriteFile);
            }
            record.phase = Phase::Stopping;
            record.at_rest = true;
            Ok(())
        })
        .map(drop)
    }

    /// Replaces the record in one rename, under the lock, and returns the
    /// record that it wrote. No other file of the directory changes: the old
    /// write file and the files of layers that the new record does not name
    /// stay.
    ///
    /// [`Replace::Attach`] takes a record at rest of the same boot. A failed
    /// record is [`RecordError::VolumeFailed`], and any other record that is
    /// not at rest is [`RecordError::NotAtRest`]. The new record is in phase
    /// starting, with no recovery times. It names the same volume and
    /// another owner tag. Its counters and list version do not go down, and
    /// its holder changes only with a higher bind counter. Its write file
    /// has an ID and two names that the old record does not use, and no layer
    /// has the ID of the old write file. A local file
    /// that it gives a layer is the one that the old record has for that
    /// layer, or has a name that the old record does not use. With the
    /// old list version it has the same layer IDs in the same order; with a
    /// higher one it holds the old record's last layer. Where a listed layer
    /// is in the old record, the two agree on every value that both give. A
    /// listed layer that makes one of the record [`Layer::stored`] gives its
    /// key and a digest itself.
    ///
    /// A record that is refused writes nothing. The same call again, while
    /// the record is still as that call wrote it, writes nothing, syncs the
    /// directory and returns the record. So a caller whose call failed at
    /// the directory sync, with the new record in place already, calls
    /// again. Every other call with the old identity is refused, because the
    /// record has the new one.
    ///
    /// The file keeps the old owner tag and bind counter beside the new
    /// record, so only the identity that this call replaced gets the answer
    /// of a repeat. An earlier owner gets [`RecordError::OtherOwner`].
    ///
    /// The `Ok` of a repeat says only that the record reads like `with` now,
    /// not that the first call wrote it so: what a later change gave the
    /// record, such as a higher list version, counts too.
    ///
    /// The caller gives each attach an owner tag that no attach of the volume
    /// had before. This crate compares a new tag only with the one in the
    /// record, and a tag that is used again lets a late call of an earlier
    /// owner change or remove the record of a later one.
    pub fn replace(&self, old: &Identity<'_>, with: Replace) -> Result<Record, RecordError> {
        let Replace::Attach(new) = with;
        let _lock = self.lock()?;
        let (there, replaced) = self.load_after()?.ok_or(RecordError::NoRecord)?;
        let asked = Replaced {
            owner_tag: old.owner_tag,
            bind_counter: old.bind_counter,
        };
        if replaced == Some(asked) && is_replaced(&there, old, &new) {
            sync_directory(&self.dir)?;
            return Ok(there);
        }
        old.check(&there)?;
        let written = attach(&there, new)?;
        let replaced = Replaced {
            owner_tag: there.owner_tag,
            bind_counter: there.bind_counter,
        };
        self.store(&encode_after(&written, Some(replaced))?)?;
        Ok(written)
    }

    /// Raises the record's list version: the version of the volume's list
    /// of layers that this record's layers rest on. The caller raises it; it
    /// never goes down.
    ///
    /// The version that the record already has writes nothing and is `Ok`.
    /// A lower one is [`RecordError::ListVersionLower`]. Every phase takes
    /// the call.
    pub fn set_list_version(
        &self,
        identity: &Identity<'_>,
        new_version: u64,
    ) -> Result<(), RecordError> {
        self.change(identity, |record| {
            let stored = record.list_version;
            if new_version < stored {
                let asked = new_version;
                return Err(RecordError::ListVersionLower { stored, asked });
            }
            record.list_version = new_version;
            Ok(())
        })
        .map(drop)
    }

    /// Adds the time of a recovery, in milliseconds since boot, and returns
    /// the times that the record now keeps: the last [`MAX_RECOVERIES`],
    /// oldest first.
    ///
    /// A repeat with the time of the last recovery adds nothing: it writes
    /// nothing, syncs the directory and returns the times as they are. So a
    /// caller whose call failed at the directory sync, with the new record
    /// in place already, calls again with the same time. Two recoveries
    /// that follow each other with one time are kept as one.
    ///
    /// A volume has one owner. The call is safe to repeat only while no
    /// other change came between.
    pub fn note_recovery(
        &self,
        identity: &Identity<'_>,
        at_ms: u64,
    ) -> Result<Vec<u64>, RecordError> {
        self.change(identity, |record| {
            if record.recoveries.last() == Some(&at_ms) {
                return Ok(());
            }
            record.recoveries.push(at_ms);
            let extra = record.recoveries.len().saturating_sub(MAX_RECOVERIES);
            record.recoveries.drain(..extra);
            Ok(())
        })
        .map(|record| record.recoveries)
    }

    /// Seals the write file: in one rename it becomes the last layer, and
    /// `next` becomes the write file with that layer as its parent.
    ///
    /// `expected_write` is the ID of the write file that the caller sealed;
    /// `sealed` must have the same ID. A record with another write file is
    /// [`RecordError::NotTheWriteFile`]. A record that already shows exactly
    /// the result of this seal is a repeat: nothing is written and the call
    /// is `Ok`, also on a failed record. A failed record takes no new seal:
    /// [`RecordError::VolumeFailed`]. A record with [`MAX_LAYERS`] layers is
    /// [`RecordError::LayersFull`]. A record at rest is
    /// [`RecordError::AtRest`], also for a repeat.
    pub fn seal(
        &self,
        identity: &Identity<'_>,
        expected_write: Uuid,
        sealed: SealedLayer,
        next: NewWrite,
    ) -> Result<(), RecordError> {
        if sealed.id != expected_write {
            return Err(RecordError::SealedLayerId);
        }
        let layer = Layer {
            id: sealed.id,
            size: sealed.size,
            key: sealed.key,
            stored: false,
            local: Some(sealed.local),
            object: None,
        };
        let write = WriteFile {
            id: next.id,
            parent: Some(layer.id),
            data: next.data,
            index: next.index,
        };
        self.change(identity, |record| {
            if record.at_rest {
                return Err(RecordError::AtRest);
            }
            // A repeat also finds a layer that has got its object since.
            let sealed_before = |last: &Layer| {
                let mut asked = layer.clone();
                asked.stored = last.stored;
                asked.object = last.object.clone();
                *last == asked
            };
            if record.layers.last().is_some_and(sealed_before) && record.write == write {
                return Ok(());
            }
            if record.write.id != expected_write {
                return Err(RecordError::NotTheWriteFile);
            }
            // A failed volume can have lost a write, and a layer cut from
            // it would keep that loss.
            if let Phase::Failed(reason) = record.phase {
                return Err(RecordError::VolumeFailed(reason));
            }
            if record.layers.len() >= MAX_LAYERS {
                return Err(RecordError::LayersFull);
            }
            record.layers.push(layer);
            record.write = write;
            Ok(())
        })
        .map(drop)
    }

    /// Removes the record, and a pending file that an interrupted change
    /// left, and syncs the directory. No record is `Ok`.
    ///
    /// Nothing else is removed: the lock file, the directory and every file
    /// that is not this crate's stay. The crate never removes its lock file;
    /// the one that removes the volume's directory removes it with the
    /// directory. A file that is not a record is an error and stays, because
    /// its identity cannot be read. When the sync fails, the call is
    /// [`RecordError::Io`] and the two files are gone already; a repeat
    /// syncs again.
    ///
    /// A volume has one owner. The call is safe to repeat only while no
    /// other change came between.
    pub fn remove(&self, identity: &Identity<'_>) -> Result<(), RecordError> {
        let _lock = self.lock()?;
        if let Some(record) = self.load()? {
            identity.check(&record)?;
        }
        // Refuses what is not a file at the pending name before anything
        // is removed.
        self.open_own(PENDING_FILE, OFlag::O_RDONLY)?;
        for name in [RECORD_FILE, PENDING_FILE] {
            match unlinkat(&self.dir, name, UnlinkatFlags::NoRemoveDir) {
                Ok(()) | Err(Errno::ENOENT) => {}
                Err(errno) => return Err(RecordError::Io(errno.into())),
            }
        }
        Ok(sync_directory(&self.dir)?)
    }

    /// Runs one change under the lock: reads the record, checks whose it
    /// is, lets `step` build the next record, and writes that one.
    ///
    /// A step that leaves the record as it was writes nothing. The
    /// directory is synced all the same: the call that first wrote this
    /// record may have stopped before its own sync.
    fn change(
        &self,
        identity: &Identity<'_>,
        step: impl FnOnce(&mut Record) -> Result<(), RecordError>,
    ) -> Result<Record, RecordError> {
        let _lock = self.lock()?;
        let (before, replaced) = self.load_after()?.ok_or(RecordError::NoRecord)?;
        identity.check(&before)?;
        let mut after = before.clone();
        step(&mut after)?;
        if after == before {
            sync_directory(&self.dir)?;
        } else {
            self.store(&encode_after(&after, replaced)?)?;
        }
        Ok(after)
    }

    /// Takes the exclusive lock of the directory's changes. Dropping the
    /// file gives it back, on every way out of a change.
    ///
    /// The lock is on the file and not on its name, so the lock file must
    /// stay while the directory is in use. When a hand unlinks it under a
    /// change that holds it, the next change makes a new file and locks
    /// that one: the two changes run at once.
    fn lock(&self) -> Result<File, RecordError> {
        // With `O_CREAT`, an absent name means that the directory is gone.
        let lock = self
            .open_own(LOCK_FILE, OFlag::O_RDWR | OFlag::O_CREAT)?
            .ok_or(RecordError::NoDirectory)?;
        lock.lock()?;
        Ok(lock)
    }

    fn load(&self) -> Result<Option<Record>, RecordError> {
        self.load_bytes()?.map(|bytes| decode(&bytes)).transpose()
    }

    fn load_after(&self) -> Result<Option<(Record, Option<Replaced>)>, RecordError> {
        self.load_bytes()?
            .map(|bytes| decode_after(&bytes))
            .transpose()
    }

    fn load_bytes(&self) -> Result<Option<Vec<u8>>, RecordError> {
        let file = self.open_own(RECORD_FILE, OFlag::O_RDONLY)?;
        // Looked at after the open: a later build renames the record to the
        // deleted name, and a look before the open could miss both names.
        self.refuse_later_names()?;
        let Some(file) = file else {
            return Ok(None);
        };
        let mut bytes = Vec::new();
        file.take(MAX_RECORD_BYTES as u64 + 1)
            .read_to_end(&mut bytes)?;
        if bytes.len() > MAX_RECORD_BYTES {
            return Err(RecordError::TooLarge);
        }
        Ok(Some(bytes))
    }

    /// Refuses a directory that holds a name that only a later build writes.
    /// Any entry with the name counts, and no symlink is followed.
    fn refuse_later_names(&self) -> Result<(), RecordError> {
        for (name, refusal) in [
            (RECORD_DELETED_FILE, RecordError::Deleted),
            (FLUSH_FAILED_FILE, RecordError::FlushFailedMark),
        ] {
            match fstatat(&self.dir, name, AtFlags::AT_SYMLINK_NOFOLLOW) {
                Ok(_) => return Err(refusal),
                Err(Errno::ENOENT) => {}
                Err(errno) => return Err(RecordError::Io(errno.into())),
            }
        }
        Ok(())
    }

    fn store(&self, bytes: &[u8]) -> Result<(), RecordError> {
        // The write unlinks what is at the pending name. Only the file of
        // an interrupted change may be there.
        self.open_own(PENDING_FILE, OFlag::O_RDONLY)?;
        write_at_with(
            &self.dir,
            OsStr::new(RECORD_FILE),
            WriteOptions::fixed(OsStr::new(PENDING_FILE)),
            Durability::Durable,
            |mut pending| pending.write_all(bytes),
        )?;
        // A test fails the directory sync of a write here. As after the
        // real failure, the new record is in place already.
        #[cfg(test)]
        if FAIL_NEXT_DIRECTORY_SYNC.take() {
            let failed = io::Error::other("a test failed this sync");
            return Err(pplx_space_atomic_file::AtomicWriteError::SyncDirectory(failed).into());
        }
        Ok(())
    }

    /// Opens one of this crate's names in the directory, without following
    /// a symlink. `None` means that the name is absent.
    fn open_own(&self, name: &'static str, flags: OFlag) -> Result<Option<File>, RecordError> {
        // `O_NONBLOCK` keeps the open of a FIFO at the name from waiting.
        let flags = flags | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC | OFlag::O_NONBLOCK;
        let file = match openat(&self.dir, name, flags, Mode::from_bits_truncate(0o600)) {
            Ok(file) => File::from(file),
            Err(Errno::ENOENT) => return Ok(None),
            // A symlink, or a directory that was opened for writing.
            Err(Errno::ELOOP | Errno::EISDIR) => return Err(RecordError::NotAFile(name)),
            Err(errno) => return Err(RecordError::Io(errno.into())),
        };
        if !file.metadata()?.is_file() {
            return Err(RecordError::NotAFile(name));
        }
        Ok(Some(file))
    }
}

/// The record of a new attach after `old`: `new`, with what `old` has of
/// its listed layers. [`Record::check`] runs on the result before it is
/// written.
fn attach(old: &Record, mut new: Record) -> Result<Record, RecordError> {
    if new.boot_id != old.boot_id {
        return Err(RecordError::OtherBoot);
    }
    if let Phase::Failed(reason) = old.phase {
        return Err(RecordError::VolumeFailed(reason));
    }
    if old.phase != Phase::Stopping || !old.at_rest {
        return Err(RecordError::NotAtRest { phase: old.phase });
    }
    if !is_new_start(&new) {
        return Err(RecordError::NotANewStart);
    }
    if new.volume_id != old.volume_id {
        return Err(RecordError::OtherVolume);
    }
    if new.owner_tag == old.owner_tag {
        return Err(RecordError::SameOwnerTag);
    }
    if new.bind_counter < old.bind_counter {
        let (stored, asked) = (old.bind_counter, new.bind_counter);
        return Err(RecordError::BindCounterLower { stored, asked });
    }
    if new.node_counter < old.node_counter {
        let (stored, asked) = (old.node_counter, new.node_counter);
        return Err(RecordError::NodeCounterLower { stored, asked });
    }
    if new.list_version < old.list_version {
        let (stored, asked) = (old.list_version, new.list_version);
        return Err(RecordError::ListVersionLower { stored, asked });
    }
    if new.bind_counter == old.bind_counter && new.holder != old.holder {
        return Err(RecordError::OtherHolder);
    }
    let mut ids = old.layers.iter().map(|layer| layer.id);
    if new.write.id == old.write.id || ids.any(|id| id == new.write.id) {
        return Err(RecordError::UsedAgain);
    }
    // The old write file was never sealed, so no layer has its ID.
    if new.layers.iter().any(|layer| layer.id == old.write.id) {
        return Err(RecordError::UsedAgain);
    }
    let local = old.layers.iter().filter_map(|layer| layer.local.as_ref());
    let used: Vec<String> = local
        .map(|local| &local.file)
        .chain([&old.write.data, &old.write.index])
        .map(|name| name.to_ascii_lowercase())
        .collect();
    // In any case of the letters, as in [`Record::check`].
    let is_used = |name: &String| used.contains(&name.to_ascii_lowercase());
    if is_used(&new.write.data) || is_used(&new.write.index) {
        return Err(RecordError::UsedAgain);
    }
    for layer in &new.layers {
        let Some(given) = &layer.local else { continue };
        let had = old.layers.iter().find(|here| here.id == layer.id);
        let had = had.and_then(|here| here.local.as_ref());
        if had.is_none_or(|had| had.file != given.file) && is_used(&given.file) {
            return Err(RecordError::UsedAgain);
        }
    }
    let place = |id: Uuid| new.layers.iter().position(|layer| layer.id == id);
    let listed = new.layers.iter().map(|layer| layer.id);
    if new.list_version == old.list_version {
        if !listed.eq(old.layers.iter().map(|layer| layer.id)) {
            return Err(RecordError::OtherList);
        }
    } else if let Some(last) = old.layers.last()
        && !new.layers.iter().any(|layer| layer.id == last.id)
    {
        return Err(RecordError::ListLacksLayer);
    }
    let mut only_here = old
        .layers
        .iter()
        .filter(|layer| layer.local.is_some() && !layer.stored);
    if only_here.any(|layer| place(layer.id).is_none()) {
        return Err(RecordError::ListDropsUnstoredLayer);
    }
    if !old
        .layers
        .iter()
        .filter_map(|layer| place(layer.id))
        .is_sorted()
    {
        return Err(RecordError::ListTurnsLayers);
    }
    for layer in &mut new.layers {
        if let Some(here) = old.layers.iter().find(|here| here.id == layer.id) {
            take_over(layer, here)?;
        }
    }
    Ok(new)
}

/// Whether `record` can be the record of an attach that has just begun.
fn is_new_start(record: &Record) -> bool {
    record.phase == Phase::Starting && !record.at_rest && record.recoveries.is_empty()
}

/// Whether `there` is what a replace of the record of `old` with `new` wrote.
/// Who had the old record is not in `there`: the caller compares what the file
/// keeps beside it.
fn is_replaced(there: &Record, old: &Identity<'_>, new: &Record) -> bool {
    if !is_new_start(new) || old.volume_id != there.volume_id {
        return false;
    }
    let mut new = new.clone();
    for layer in &mut new.layers {
        let here = there.layers.iter().find(|here| here.id == layer.id);
        if here.is_some_and(|here| take_over(layer, here).is_err()) {
            return false;
        }
    }
    new == *there
}

impl Layer {
    /// Whether `listed`, a layer of a list, asks for this layer of a record:
    /// what the list does not say, also a digest, the record has.
    pub fn is_listed_as(&self, listed: &Layer) -> bool {
        let mut listed = listed.clone();
        take_over(&mut listed, self).is_ok() && listed == *self
    }
}

/// Gives a listed layer what the record has of it and the list does not say.
fn take_over(listed: &mut Layer, here: &Layer) -> Result<(), RecordError> {
    if listed.size != here.size {
        return Err(RecordError::LayerDiffers);
    }
    // A list that makes a layer stored gives the key and the digest itself:
    // the ones that the record has were never read back.
    if listed.stored && !here.stored {
        listed.check_stored().map_err(RecordError::Invalid)?;
    }
    keep(&mut listed.key, here.key.as_ref())?;
    listed.stored |= here.stored;
    match (&listed.object, &here.object) {
        (Some(given), Some(had)) if given != had => return Err(RecordError::LayerDiffers),
        (None, had) => listed.object.clone_from(had),
        (Some(_), _) => {}
    }
    match (&mut listed.local, &here.local) {
        (Some(given), Some(had)) => {
            if given.file != had.file {
                return Err(RecordError::LayerDiffers);
            }
            keep(&mut given.digest, had.digest.as_ref())?;
        }
        (given @ None, had) => given.clone_from(had),
        (Some(_), None) => {}
    }
    Ok(())
}

fn keep(given: &mut Option<String>, had: Option<&String>) -> Result<(), RecordError> {
    match (given.as_ref(), had) {
        (Some(one), Some(other)) if one != other => return Err(RecordError::LayerDiffers),
        (None, _) => *given = had.cloned(),
        (Some(_), _) => {}
    }
    Ok(())
}

#[cfg(test)]
thread_local! {
    /// What [`sync_directory`] synced on this thread, each as its device
    /// and its inode, in order. A test takes the list.
    static SYNCED: std::cell::RefCell<Vec<(u64, u64)>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

#[cfg(test)]
thread_local! {
    /// Set by a test: the next [`sync_directory`] on this thread fails,
    /// once, and syncs nothing. When a write of a record comes first, that
    /// write fails in its place, after its rename.
    static FAIL_NEXT_DIRECTORY_SYNC: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Syncs the directory. Every sync that this crate makes itself goes through
/// here: the one of a remove, and the one of a call that finds its result
/// already there. So a test can tell that a call synced the directory, and
/// can make one sync fail, which no directory on a healthy disk does. A new
/// record is written by `write_at_with`, which syncs the pending file and
/// the directory for itself; a test fails that sync in `store`.
fn sync_directory(directory: &File) -> io::Result<()> {
    #[cfg(test)]
    if FAIL_NEXT_DIRECTORY_SYNC.take() {
        return Err(io::Error::other("a test failed this sync"));
    }
    directory.sync_all()?;
    #[cfg(test)]
    {
        use std::os::unix::fs::MetadataExt as _;
        let metadata = directory.metadata()?;
        SYNCED.with_borrow_mut(|list| list.push((metadata.dev(), metadata.ino())));
    }
    Ok(())
}
