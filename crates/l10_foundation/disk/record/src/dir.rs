//! The directory of one volume, and the calls that read and change the
//! record in it.

use std::ffi::OsStr;
use std::fs::{File, TryLockError};
use std::io::{self, Read as _, Write as _};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use nix::errno::Errno;
use nix::fcntl::{AtFlags, OFlag, open, openat, renameat};
use nix::sys::stat::{Mode, SFlag, fstatat};
use nix::unistd::{UnlinkatFlags, unlinkat};
use pplx_space_atomic_file::{Durability, WriteOptions, write_at_with};
use uuid::Uuid;

use crate::{
    FLUSH_FAILED_FILE, FailReason, LOCK_FILE, Layer, LocalFile, MAX_LAYERS, MAX_RECORD_BYTES,
    MAX_RECOVERIES, PENDING_FILE, Phase, RECORD_DELETED_FILE, RECORD_FILE, Record, RecordError,
    Replaced, WriteFile, decode_after, encode, encode_after,
};

#[cfg(test)]
mod tests;

/// How long a change waits for the lock of its directory. Another change of
/// this process holds it for one write, so a change waits for that one.
const LOCK_LIMIT: Duration = Duration::from_secs(2);
/// The time between two tries for that lock.
const LOCK_PAUSE: Duration = Duration::from_millis(5);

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
/// in one process or in two, while the lock file stays. A change that cannot
/// get the lock within two seconds is [`RecordError::Busy`] and changes
/// nothing. The lock is on the file and not on its name: when a hand unlinks it
/// under a change that holds it, the next change makes a new file and locks
/// that one, and the two run at once. A change writes the new record to
/// [`PENDING_FILE`], syncs it, renames it over [`RECORD_FILE`] and syncs the
/// directory. A reader takes no lock: it sees the old record or the new one,
/// whole.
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

    /// Whether [`FLUSH_FAILED_FILE`] is there. No symlink is followed. An
    /// error says neither.
    pub fn flush_marked(&self) -> Result<bool, RecordError> {
        #[cfg(test)]
        if FAIL_MARK_LOOK.get() {
            let error = io::Error::other("a test failed this look-up");
            return Err(RecordError::Io(error));
        }
        match fstatat(&self.dir, FLUSH_FAILED_FILE, AtFlags::AT_SYMLINK_NOFOLLOW) {
            Ok(_) => Ok(true),
            Err(Errno::ENOENT) => Ok(false),
            Err(errno) => Err(RecordError::Io(errno.into())),
        }
    }

    /// Makes [`FLUSH_FAILED_FILE`] and syncs it and the directory, when
    /// `ours` says so of the record that is there. It holds the lock of the
    /// changes, so no change that the mark refuses is between its look and
    /// its write. With no record, or a deleted one, nothing is made.
    pub fn mark_flush_failed(&self, ours: impl FnOnce(&Record) -> bool) -> Result<(), RecordError> {
        let _lock = self.lock()?;
        let record = self.load()?;
        if !record.is_some_and(|record| !record.deleted && ours(&record)) {
            return Ok(());
        }
        self.make_mark()
    }

    /// [`RecordDir::mark_flush_failed`] for a caller that holds the lock.
    fn make_mark(&self) -> Result<(), RecordError> {
        // Any entry with the name is the mark.
        if !self.flush_marked()? {
            let flags = OFlag::O_WRONLY | OFlag::O_CREAT;
            let mark = self.open_own(FLUSH_FAILED_FILE, flags)?;
            mark.ok_or(RecordError::NoDirectory)?.sync_all()?;
        }
        Ok(sync_directory(&self.dir)?)
    }

    fn refuse_marked(&self) -> Result<(), RecordError> {
        let in_doubt = || Ok::<_, RecordError>(self.load()?.is_some_and(|r| r.writes_in_doubt));
        if self.flush_marked()? || in_doubt()? {
            return Err(RecordError::VolumeFailed(FailReason::FlushFailed));
        }
        Ok(())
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
    /// After a replace the file also keeps the old owner tag, so a create of
    /// the record that the replace wrote is [`RecordError::Exists`].
    ///
    /// With no record and [`FLUSH_FAILED_FILE`] there, the call is
    /// [`RecordError::MarkWithoutRecord`] and writes no record.
    ///
    /// A volume has one owner. The call is safe to repeat only while no
    /// other change came between: after a remove it writes the record again.
    pub fn create(&self, record: &Record) -> Result<(), RecordError> {
        let bytes = encode(record)?;
        refuse_stored(record)?;
        let _lock = self.lock()?;
        match self.load_bytes(RECORD_FILE)? {
            None if self
                .open_own(RECORD_DELETED_FILE, OFlag::O_RDONLY)?
                .is_some() =>
            {
                Err(RecordError::Deleted)
            }
            None if self.flush_marked()? => Err(RecordError::MarkWithoutRecord),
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
                record.rest_unconfirmed = false;
                record.flushed_at_stop = false;
            }
            Ok(())
        })
        .map(drop)
    }

    /// Writes [`Record::rest_asked`]. A value that is there already is a
    /// repeat: nothing is written and the call is `Ok`.
    pub fn set_rest_asked(&self, identity: &Identity<'_>, asked: bool) -> Result<(), RecordError> {
        self.change(identity, |record| {
            record.rest_asked = asked;
            Ok(())
        })
        .map(drop)
    }

    /// Writes [`Record::rest_asked`] for a rest of the write file `write`. A
    /// record that names another one is [`RecordError::NotTheWriteFile`] and
    /// gets nothing: a seal can have come since the caller looked.
    pub fn ask_rest(&self, identity: &Identity<'_>, write: Uuid) -> Result<(), RecordError> {
        self.change(identity, |record| {
            if record.write.id != write {
                return Err(RecordError::NotTheWriteFile);
            }
            record.rest_asked = true;
            Ok(())
        })
        .map(drop)
    }

    /// Writes [`Record::writes_in_doubt`]. Nothing takes it away. From then
    /// on every step that the mark of a failed flush refuses is refused.
    pub fn set_writes_in_doubt(&self, identity: &Identity<'_>) -> Result<(), RecordError> {
        self.change(identity, |record| {
            record.writes_in_doubt = true;
            Ok(())
        })
        .map(drop)
    }

    /// Writes [`Record::flushed_at_stop`]. See the field for what the caller
    /// must have seen before this call. A record in another phase than
    /// stopping is [`RecordError::Invalid`]. A record that says it already
    /// is a repeat: nothing is written and the call is `Ok`.
    pub fn set_flushed_at_stop(&self, identity: &Identity<'_>) -> Result<(), RecordError> {
        self.change(identity, |record| {
            if record.rest_unconfirmed {
                let phase = record.phase;
                return Err(RecordError::NotAtRest { phase });
            }
            self.refuse_marked()?;
            record.flushed_at_stop = true;
            Ok(())
        })
        .map(drop)
    }

    /// Moves a stopping record whose flush is not known to be good back to
    /// starting, on the same write file, and notes `at_ms` as a recovery.
    /// With that time a failed start of it is never taken for the start of
    /// a new write file, which is put at rest.
    ///
    /// A failed record, and a directory that holds [`FLUSH_FAILED_FILE`],
    /// are [`RecordError::VolumeFailed`]. A record in another phase, or with
    /// a flush that is known to be good, is [`RecordError::PhaseMove`].
    ///
    /// The same change gives the record `owner_tag`, which the caller takes
    /// as for an attach: one that no attach of the volume had before. The tag
    /// that the record has is [`RecordError::SameOwnerTag`], and nothing is
    /// written. The call is not safe to repeat: after a failure at the
    /// directory sync the record can have the new tag, and `identity` is then
    /// refused.
    pub fn start_again_as(
        &self,
        identity: &Identity<'_>,
        owner_tag: u64,
        at_ms: u64,
    ) -> Result<(), RecordError> {
        self.restart(identity, Some(owner_tag), at_ms)
    }

    /// Gives a record that is starting the tag of a device that is made again
    /// for it, so that a late end of the old one ends nothing. The tag that
    /// the record has is [`RecordError::SameOwnerTag`], a failed or marked
    /// volume [`RecordError::VolumeFailed`], and a record in another phase
    /// [`RecordError::PhaseMove`].
    pub fn set_owner_tag(
        &self,
        identity: &Identity<'_>,
        owner_tag: u64,
    ) -> Result<(), RecordError> {
        self.change(identity, |record| {
            let from = record.phase;
            if let Phase::Failed(reason) = from {
                return Err(RecordError::VolumeFailed(reason));
            }
            self.refuse_marked()?;
            if from != Phase::Starting {
                let to = Phase::Starting;
                return Err(RecordError::PhaseMove { from, to });
            }
            if owner_tag == record.owner_tag {
                return Err(RecordError::SameOwnerTag);
            }
            record.owner_tag = owner_tag;
            Ok(())
        })
        .map(drop)
    }

    /// The move of [`RecordDir::start_again_as`] with the tag kept, for this
    /// crate's tests of the move. A record that is starting with a recovery is
    /// a repeat.
    #[cfg(test)]
    fn start_again(&self, identity: &Identity<'_>, at_ms: u64) -> Result<(), RecordError> {
        self.restart(identity, None, at_ms)
    }

    fn restart(
        &self,
        identity: &Identity<'_>,
        owner_tag: Option<u64>,
        at_ms: u64,
    ) -> Result<(), RecordError> {
        self.change(identity, |record| {
            if owner_tag == Some(record.owner_tag) {
                return Err(RecordError::SameOwnerTag);
            }
            let from = record.phase;
            if let Phase::Failed(reason) = from {
                return Err(RecordError::VolumeFailed(reason));
            }
            self.refuse_marked()?;
            if owner_tag.is_none() && from == Phase::Starting && !record.recoveries.is_empty() {
                return Ok(());
            }
            if from != Phase::Stopping || record.flush_known() || record.rest_unconfirmed {
                let to = Phase::Starting;
                return Err(RecordError::PhaseMove { from, to });
            }
            record.phase = Phase::Starting;
            record.rest_asked = false;
            if let Some(owner_tag) = owner_tag {
                record.owner_tag = owner_tag;
            }
            record.recoveries.push(at_ms);
            let extra = record.recoveries.len().saturating_sub(MAX_RECOVERIES);
            record.recoveries.drain(..extra);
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
            self.refuse_marked()?;
            record.phase = Phase::Stopping;
            record.at_rest = true;
            record.rest_asked = false;
            Ok(())
        })
        .map(drop)
    }

    /// The first of the two steps of [`RecordDir::rest`], for a caller that
    /// looks for a failed flush between them: the record gets
    /// [`Record::rest_unconfirmed`] and phase [`Phase::Stopping`]. It takes
    /// and refuses what [`RecordDir::rest`] does.
    pub fn rest_unconfirmed(
        &self,
        old: &Identity<'_>,
        expected_write: Uuid,
    ) -> Result<(), RecordError> {
        self.change(old, |record| {
            if let Phase::Failed(reason) = record.phase {
                return Err(RecordError::VolumeFailed(reason));
            }
            if record.write.id != expected_write {
                return Err(RecordError::NotTheWriteFile);
            }
            self.refuse_marked()?;
            if !record.at_rest {
                record.phase = Phase::Stopping;
                record.rest_unconfirmed = true;
                record.rest_asked = false;
            }
            Ok(())
        })
        .map(drop)
    }

    /// The second step: the caller has looked again and found no failed
    /// flush. `noted` says whether one was noted all the same and has no
    /// mark yet. It is asked under the lock, with the new record written
    /// and not yet in place. When it says yes, the mark is made under the
    /// same lock, the record stays, and the call is
    /// [`RecordError::VolumeFailed`]. A record that is at rest already is a repeat. One without the
    /// first step is [`RecordError::NotAtRest`].
    pub fn confirm_rest(
        &self,
        old: &Identity<'_>,
        expected_write: Uuid,
        noted: impl FnMut() -> bool,
    ) -> Result<(), RecordError> {
        let step = |record: &mut Record| {
            if let Phase::Failed(reason) = record.phase {
                return Err(RecordError::VolumeFailed(reason));
            }
            if record.write.id != expected_write {
                return Err(RecordError::NotTheWriteFile);
            }
            self.refuse_marked()?;
            if !record.at_rest && !record.rest_unconfirmed {
                let phase = record.phase;
                return Err(RecordError::NotAtRest { phase });
            }
            record.at_rest = true;
            record.rest_unconfirmed = false;
            Ok(())
        };
        let mut noted = noted;
        self.change_unless(old, step, Some(&mut noted)).map(drop)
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
    /// has an ID and two names that the old record does not use, but for one
    /// case: when neither record lists a layer and both say
    /// [`Record::file_system_made`], it may be the old write file. No layer
    /// has the ID of the old write file. A local file
    /// that it gives a layer is the one that the old record has for that
    /// layer, or has a name that the old record does not use. With the
    /// old list version it has the same layer IDs in the same order; with a
    /// higher one it holds the old record's last layer. Where a listed layer
    /// is in the old record, the two agree on every value that both give.
    ///
    /// A directory that holds [`FLUSH_FAILED_FILE`] is
    /// [`RecordError::VolumeFailed`], and one in which that cannot be looked
    /// up is [`RecordError::Io`].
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
        let (record, bytes) = self.replacement(old, new)?;
        match bytes {
            Some(bytes) => self.store(&bytes)?,
            None => sync_directory(&self.dir)?,
        }
        Ok(record)
    }

    /// Every check of [`RecordDir::replace`], with nothing written: the error
    /// that the replace would answer now, or `Ok`. It is for a caller that
    /// ends a program or a device before it replaces the record.
    pub fn check_replace(&self, old: &Identity<'_>, with: Replace) -> Result<(), RecordError> {
        let Replace::Attach(new) = with;
        let _lock = self.lock()?;
        self.replacement(old, new).map(drop)
    }

    /// The record that a replace leaves, and the bytes that it has to write,
    /// which are `None` when the record is written already. The caller holds
    /// the lock.
    fn replacement(
        &self,
        old: &Identity<'_>,
        new: Record,
    ) -> Result<(Record, Option<Vec<u8>>), RecordError> {
        // Before anything is written: the caller removes the old record's
        // files after this call, also after a repeat.
        self.refuse_marked()?;
        let (there, replaced) = self.load_after()?.ok_or(RecordError::NoRecord)?;
        if there.deleted {
            return Err(RecordError::Deleted);
        }
        let asked = Replaced {
            owner_tag: old.owner_tag,
            bind_counter: old.bind_counter,
        };
        if replaced == Some(asked) && is_replaced(&there, old, &new) {
            return Ok((there, None));
        }
        old.check(&there)?;
        let written = attach(&there, new)?;
        let replaced = Replaced {
            owner_tag: there.owner_tag,
            bind_counter: there.bind_counter,
        };
        let bytes = encode_after(&written, Some(replaced))?;
        Ok((written, Some(bytes)))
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

    /// Writes that the caller has said that the file system is made: see
    /// [`Record::file_system_made`]. A repeat writes nothing.
    pub fn set_file_system_made(&self, identity: &Identity<'_>) -> Result<(), RecordError> {
        self.change(identity, |record| {
            record.file_system_made = true;
            Ok(())
        })
        .map(drop)
    }

    /// Gives the sealed layer `layer` the key under which it is stored away
    /// from the host. The key alone does not let the layer's file go: see
    /// [`RecordDir::set_layer_stored`].
    ///
    /// A layer keeps the first key that it got. The same key again is a
    /// repeat: nothing is written, the directory is synced and the call is
    /// `Ok`, so a caller whose call failed calls again. Another key is
    /// [`RecordError::LayerDiffers`]. An ID that names no sealed layer of
    /// the record, also the ID of the write file, is
    /// [`RecordError::NoLayer`]. A record in any phase takes the call, and
    /// nothing but the key changes.
    pub fn set_layer_key(
        &self,
        identity: &Identity<'_>,
        layer: Uuid,
        key: &str,
    ) -> Result<(), RecordError> {
        self.change(identity, |record| {
            let found = record.layers.iter_mut().find(|here| here.id == layer);
            let found = found.ok_or(RecordError::NoLayer)?;
            keep_first(&mut found.key, key)
        })
        .map(drop)
    }

    /// Gives the sealed layer `layer` its key and marks it as stored, in
    /// one write. The caller calls this only after it read the stored object
    /// back and found its length and digest equal to those of the layer: from
    /// then on a local file of the layer is a copy that can go.
    ///
    /// The key follows the rules of [`RecordDir::set_layer_key`], and so do
    /// a repeat and the refusals.
    pub fn set_layer_stored(
        &self,
        identity: &Identity<'_>,
        layer: Uuid,
        key: &str,
    ) -> Result<(), RecordError> {
        self.change(identity, |record| {
            let found = record.layers.iter_mut().find(|here| here.id == layer);
            let found = found.ok_or(RecordError::NoLayer)?;
            keep_first(&mut found.key, key)?;
            found.stored = true;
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
    /// the result of this seal, or that result with a key that the layer got
    /// since, is a repeat: nothing is written and the call is `Ok`, also on a
    /// failed record. A failed record takes no new seal:
    /// [`RecordError::VolumeFailed`]. A record with [`MAX_LAYERS`] layers is
    /// [`RecordError::LayersFull`]. A record at rest is
    /// [`RecordError::AtRest`], also for a repeat. A record in phase
    /// stopping without [`Record::flushed_at_stop`] is
    /// [`RecordError::NotFlushed`]; the seal takes the mark away with the
    /// write file that it was about.
    ///
    /// This check does not cover a record that does not stop: its program
    /// can be dead, or nobody may have asked about its last flush. So the
    /// caller seals such a record only after a sync that ended well and a
    /// health answer from the program of this device ID and owner tag that
    /// says that no flush had failed. This crate can check neither.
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
            if record.at_rest || record.rest_unconfirmed {
                return Err(RecordError::AtRest);
            }
            // A repeat also finds a layer that has got its object since.
            let sealed_before = |last: &Layer| {
                let mut asked = layer.clone();
                asked.key = asked.key.or_else(|| last.key.clone());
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
            self.refuse_marked()?;
            if record.phase == Phase::Stopping && !record.flushed_at_stop {
                return Err(RecordError::NotFlushed);
            }
            if record.layers.len() >= MAX_LAYERS {
                return Err(RecordError::LayersFull);
            }
            // A rest that was asked for was one of the sealed file.
            record.rest_asked = false;
            record.layers.push(layer);
            record.write = write;
            // What a stop saw says nothing of the new write file.
            record.flushed_at_stop = false;
            Ok(())
        })
        .map(drop)
    }

    /// Marks the record: its volume was deleted. From then on the record
    /// takes no change and no new serve, and only [`RecordDir::remove`] is
    /// left to do with it. A repeat writes nothing.
    ///
    /// On a disk with no room for the changed record, the record is renamed
    /// to [`RECORD_DELETED_FILE`] instead, so that a full disk does not stop
    /// a deletion.
    pub fn mark_deleted(&self, identity: &Identity<'_>) -> Result<(), RecordError> {
        let _lock = self.lock()?;
        let (mut record, replaced) = self.load_after()?.ok_or(RecordError::NoRecord)?;
        identity.check(&record)?;
        if record.deleted {
            return Ok(sync_directory(&self.dir)?);
        }
        record.deleted = true;
        match self.store(&encode_after(&record, replaced)?) {
            Err(error) if no_space(&error) => {
                self.rename_to_deleted()
                    .map_err(|errno| RecordError::Io(errno.into()))?;
                Ok(sync_directory(&self.dir)?)
            }
            stored => stored,
        }
    }

    fn rename_to_deleted(&self) -> Result<(), Errno> {
        // A test fails the rename here, as a disk with no room at all does.
        #[cfg(test)]
        if FAIL_NEXT_RENAME_NO_SPACE.take() {
            return Err(Errno::ENOSPC);
        }
        renameat(&self.dir, RECORD_FILE, &self.dir, RECORD_DELETED_FILE)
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
    /// [`FLUSH_FAILED_FILE`] goes too, and first, but only when the record
    /// says failed: under a record in another phase the call is
    /// [`RecordError::VolumeFailed`], and with no record it is
    /// [`RecordError::MarkWithoutRecord`]. A folder under that name is
    /// [`RecordError::MarkIsFolder`]. Each removes nothing.
    ///
    /// A volume has one owner. The call is safe to repeat only while no
    /// other change came between.
    pub fn remove(&self, identity: &Identity<'_>) -> Result<(), RecordError> {
        let _lock = self.lock()?;
        let record = self.load()?;
        if let Some(record) = &record {
            identity.check(record)?;
        }
        self.remove_files(record.as_ref())
    }

    /// [`RecordDir::remove`] for a record that names no layer without a key.
    /// Such a layer's file can be the only copy and the record the only
    /// pointer to it, so then nothing is removed and the answer is `false`.
    /// The look and the removal are under one hold of the record's lock.
    pub fn remove_stored(&self, identity: &Identity<'_>) -> Result<bool, RecordError> {
        let _lock = self.lock()?;
        let record = self.load()?;
        if let Some(record) = &record {
            identity.check(record)?;
            if record.layers.iter().any(|layer| layer.key.is_none()) {
                return Ok(false);
            }
        }
        self.remove_files(record.as_ref()).map(|()| true)
    }

    /// The removal of the record's files and the mark. The caller holds the
    /// record's lock and has read `record` under it.
    fn remove_files(&self, record: Option<&Record>) -> Result<(), RecordError> {
        // Refuses what is not a file at the pending name before anything
        // is removed.
        self.open_own(PENDING_FILE, OFlag::O_RDONLY)?;
        if self.flush_marked()? {
            match record.map(|record| record.phase) {
                None => return Err(RecordError::MarkWithoutRecord),
                Some(Phase::Failed(_)) => {}
                Some(_) => return Err(RecordError::VolumeFailed(FailReason::FlushFailed)),
            }
            let flags = AtFlags::AT_SYMLINK_NOFOLLOW;
            let found = fstatat(&self.dir, FLUSH_FAILED_FILE, flags)
                .map_err(|errno| RecordError::Io(errno.into()))?;
            if SFlag::from_bits_truncate(found.st_mode) & SFlag::S_IFMT == SFlag::S_IFDIR {
                return Err(RecordError::MarkIsFolder);
            }
            // The mark goes first. The record says the failure on disk
            // before that, and the mark is gone on disk before the record
            // goes, so a power cut leaves no mark with no record.
            sync_directory(&self.dir)?;
            self.unlink(FLUSH_FAILED_FILE)?;
        }
        // Only the record of a failed volume has had a mark. The mark is gone
        // on disk before a record file goes, also when an earlier call removed
        // it and its sync failed.
        if record.is_some_and(|record| matches!(record.phase, Phase::Failed(_))) {
            sync_directory(&self.dir)?;
        }
        for name in [PENDING_FILE, RECORD_FILE, RECORD_DELETED_FILE] {
            self.unlink(name)?;
        }
        Ok(sync_directory(&self.dir)?)
    }

    /// Removes the write file of a record at rest: its data and its index.
    /// The record stays as it is. A name that is absent is `Ok`, so a call
    /// that stopped early can be asked again.
    ///
    /// A record that is not at rest is [`RecordError::NotAtRest`], and one
    /// beside [`FLUSH_FAILED_FILE`] is [`RecordError::VolumeFailed`]: the
    /// write file may then hold writes. What is under one of the two names
    /// and is not a regular file is [`RecordError::NotAFile`]. Each removes
    /// nothing. The directory is synced first, so that the record is at
    /// rest on disk before a file goes.
    pub fn remove_write_file(&self, identity: &Identity<'_>) -> Result<(), RecordError> {
        let _lock = self.lock()?;
        let record = self.load()?.ok_or(RecordError::NoRecord)?;
        identity.check(&record)?;
        if record.deleted {
            return Err(RecordError::Deleted);
        }
        if !record.at_rest {
            let phase = record.phase;
            return Err(RecordError::NotAtRest { phase });
        }
        self.refuse_marked()?;
        let names = [&record.write.data, &record.write.index];
        // Both are looked at before the first goes.
        for name in names {
            match fstatat(&self.dir, name.as_str(), AtFlags::AT_SYMLINK_NOFOLLOW) {
                Ok(found) if is_regular(found.st_mode) => {}
                Ok(_) => return Err(RecordError::NotAFile("a name of the write file")),
                Err(Errno::ENOENT) => {}
                Err(errno) => return Err(RecordError::Io(errno.into())),
            }
        }
        sync_directory(&self.dir)?;
        for name in names {
            self.unlink(name)?;
        }
        Ok(sync_directory(&self.dir)?)
    }

    /// Removes a file of this crate. One that is not there is `Ok`.
    fn unlink(&self, name: &str) -> Result<(), RecordError> {
        match unlinkat(&self.dir, name, UnlinkatFlags::NoRemoveDir) {
            Ok(()) | Err(Errno::ENOENT) => Ok(()),
            Err(errno) => Err(RecordError::Io(errno.into())),
        }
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
        self.change_unless(identity, step, None)
    }

    /// [`RecordDir::change`], which leaves the mark of a failed flush in
    /// place of its write when `noted` says at the last moment that one
    /// failed.
    fn change_unless(
        &self,
        identity: &Identity<'_>,
        step: impl FnOnce(&mut Record) -> Result<(), RecordError>,
        mut noted: Option<&mut dyn FnMut() -> bool>,
    ) -> Result<Record, RecordError> {
        let _lock = self.lock()?;
        let (before, replaced) = self.load_after()?.ok_or(RecordError::NoRecord)?;
        identity.check(&before)?;
        if before.deleted {
            return Err(RecordError::Deleted);
        }
        let mut after = before.clone();
        step(&mut after)?;
        if after == before {
            if noted.is_some_and(|noted| noted()) {
                self.make_mark()?;
                return Err(RecordError::VolumeFailed(FailReason::FlushFailed));
            }
            sync_directory(&self.dir)?;
        } else {
            let bytes = encode_after(&after, replaced)?;
            let mut held = false;
            let stored = self.store_unless(&bytes, || {
                held = noted.as_mut().is_some_and(|noted| noted());
                held
            });
            if held {
                self.make_mark()?;
                return Err(RecordError::VolumeFailed(FailReason::FlushFailed));
            }
            stored?;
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
        // Tried again and again, and not waited for: a holder that never
        // gives the lock back must not hold the caller for ever.
        let asked = Instant::now();
        loop {
            match lock.try_lock() {
                Ok(()) => return Ok(lock),
                Err(TryLockError::Error(error)) => return Err(error.into()),
                Err(TryLockError::WouldBlock) if asked.elapsed() >= LOCK_LIMIT => {
                    return Err(RecordError::Busy);
                }
                Err(TryLockError::WouldBlock) => std::thread::sleep(LOCK_PAUSE),
            }
        }
    }

    fn load(&self) -> Result<Option<Record>, RecordError> {
        Ok(self.load_after()?.map(|(record, _)| record))
    }

    /// [`RecordDir::load`], with the owner tag that the file keeps beside the
    /// record.
    fn load_after(&self) -> Result<Option<(Record, Option<Replaced>)>, RecordError> {
        if let Some(bytes) = self.load_bytes(RECORD_FILE)? {
            return decode_after(&bytes).map(Some);
        }
        let Some(bytes) = self.load_bytes(RECORD_DELETED_FILE)? else {
            return Ok(None);
        };
        let (mut record, replaced) = decode_after(&bytes)?;
        record.deleted = true;
        Ok(Some((record, replaced)))
    }

    fn load_bytes(&self, name: &'static str) -> Result<Option<Vec<u8>>, RecordError> {
        let Some(file) = self.open_own(name, OFlag::O_RDONLY)? else {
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

    fn store(&self, bytes: &[u8]) -> Result<(), RecordError> {
        self.store_unless(bytes, || false)
    }

    /// Writes the record, unless `held` says so when the bytes are on disk
    /// beside it and only the rename is left.
    fn store_unless(&self, bytes: &[u8], held: impl FnOnce() -> bool) -> Result<(), RecordError> {
        // The write unlinks what is at the pending name. Only the file of
        // an interrupted change may be there.
        self.open_own(PENDING_FILE, OFlag::O_RDONLY)?;
        // A test fails a write here, as a full disk does.
        #[cfg(test)]
        if FAIL_NEXT_STORE_NO_SPACE.take() {
            let full = io::Error::from(Errno::ENOSPC);
            return Err(pplx_space_atomic_file::AtomicWriteError::Write(full).into());
        }
        write_at_with(
            &self.dir,
            OsStr::new(RECORD_FILE),
            WriteOptions::fixed(OsStr::new(PENDING_FILE)),
            Durability::Durable,
            |mut pending| {
                pending.write_all(bytes)?;
                // Here, so that the rename follows the question closely.
                pending.sync_all()?;
                match held() {
                    true => Err(io::Error::other("a failed flush was noted")),
                    false => Ok(()),
                }
            },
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
    refuse_stored(&new)?;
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
    // With no layer the write file is all that the volume has, so a new
    // attach may take that same file again, once its file system is made.
    let same = old.file_system_made
        && new.file_system_made
        && old.layers.is_empty()
        && new.layers.is_empty()
        && new.write == old.write;
    let mut ids = old.layers.iter().map(|layer| layer.id);
    if !same && (new.write.id == old.write.id || ids.any(|id| id == new.write.id)) {
        return Err(RecordError::UsedAgain);
    }
    // The old write file was never sealed, so no layer has its ID.
    if new.layers.iter().any(|layer| layer.id == old.write.id) {
        return Err(RecordError::UsedAgain);
    }
    let local = old.layers.iter().filter_map(|layer| layer.local.as_ref());
    let used: Vec<&String> = local
        .map(|local| &local.file)
        .chain([&old.write.data, &old.write.index])
        .collect();
    if !same && (used.contains(&&new.write.data) || used.contains(&&new.write.index)) {
        return Err(RecordError::UsedAgain);
    }
    for layer in &new.layers {
        let Some(given) = &layer.local else { continue };
        let had = old.layers.iter().find(|here| here.id == layer.id);
        let had = had.and_then(|here| here.local.as_ref());
        if had.is_none_or(|had| had.file != given.file) && used.contains(&&given.file) {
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
    let mut stored_here_only = old.layers.iter().filter(|layer| layer.key.is_none());
    if stored_here_only.any(|layer| place(layer.id).is_none()) {
        return Err(RecordError::ListDropsLayerWithNoKey);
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

/// A list of layers that a caller gives marks no layer as stored: only
/// [`RecordDir::set_layer_stored`] does.
fn refuse_stored(new: &Record) -> Result<(), RecordError> {
    if new.layers.iter().any(|layer| layer.stored) {
        return Err(RecordError::NotANewStart);
    }
    Ok(())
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

/// Gives an absent key its value; a key that is there does not change.
fn keep_first(had: &mut Option<String>, key: &str) -> Result<(), RecordError> {
    if had.get_or_insert_with(|| key.to_owned()) != key {
        return Err(RecordError::LayerDiffers);
    }
    Ok(())
}

/// Gives a listed layer what the record has of it and the list does not say.
fn take_over(listed: &mut Layer, here: &Layer) -> Result<(), RecordError> {
    if listed.size != here.size {
        return Err(RecordError::LayerDiffers);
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
    /// Set by a test to `n`: the `n`th sync from here on on this thread fails.
    static FAIL_DIRECTORY_SYNC_AT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
thread_local! {
    /// Set by a test: the next write of a record on this thread fails for
    /// lack of room, and changes nothing.
    static FAIL_NEXT_STORE_NO_SPACE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static FAIL_NEXT_RENAME_NO_SPACE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(test)]
thread_local! {
    /// Set by a test: every look for the mark on this thread fails.
    static FAIL_MARK_LOOK: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Whether a write of a record failed because the disk or the quota is full.
/// Such a failure leaves the record as it was.
fn no_space(error: &RecordError) -> bool {
    use pplx_space_atomic_file::AtomicWriteError::{CreateTemporary, Rename, SyncFile, Write};
    let RecordError::Store(error) = error else {
        return false;
    };
    let errno = match error {
        CreateTemporary(errno) | Rename(errno) => Some(*errno),
        Write(source) | SyncFile(source) => source.raw_os_error().map(Errno::from_raw),
        _ => None,
    };
    matches!(errno, Some(Errno::ENOSPC | Errno::EDQUOT))
}

fn is_regular(mode: nix::libc::mode_t) -> bool {
    SFlag::from_bits_truncate(mode) & SFlag::S_IFMT == SFlag::S_IFREG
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
    #[cfg(test)]
    {
        let left = FAIL_DIRECTORY_SYNC_AT.get();
        FAIL_DIRECTORY_SYNC_AT.set(left.saturating_sub(1));
        if left == 1 {
            return Err(io::Error::other("a test failed this sync"));
        }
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
