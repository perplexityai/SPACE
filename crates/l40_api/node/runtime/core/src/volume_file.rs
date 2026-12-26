//! What the node remembers of one volume that is a file on this host: a
//! note beside the drive, read and written under the drive's lock.
//!
//! The note holds the highest command counter that was written down, the
//! operation that carried it, and whether a discard or a delete of the drive
//! has begun and not ended. It is in the drive's kept directory, so it stays
//! when the drive is discarded or retired.

use std::path::Path;

use pplx_space_drive_backend::DriveError;
use pplx_space_drive_backend::file::{DriveLock, FileDrive};

use crate::volume_slot::record::RecordError;

mod note;

#[cfg(test)]
mod tests;

pub use note::{Ending, NOTE_FILE, Note};

/// Why a volume's file cannot be held.
#[derive(Debug, thiserror::Error)]
pub enum HoldError {
    #[error(transparent)]
    Drive(#[from] DriveError),
    #[error(transparent)]
    Note(#[from] RecordError),
}

/// One volume's file, held. While it lives, no other hold of the volume is
/// given, in this process or in another on the host. The note is read and
/// written only through it.
#[derive(Debug)]
pub struct VolumeFileHold {
    lock: DriveLock,
}

impl VolumeFileHold {
    /// Takes the lock of the drive of `volume_id` under `root`, then reads
    /// the note. It waits on this thread for as long as another holds the
    /// lock. A note that cannot be read is refused here.
    pub fn take(root: &Path, volume_id: &str) -> Result<Self, HoldError> {
        let lock = FileDrive::new(root, volume_id, false)?.lock()?;
        let hold = Self { lock };
        hold.note()?;
        Ok(hold)
    }

    /// The note as it is now, or `None` before the first.
    pub fn note(&self) -> Result<Option<Note>, RecordError> {
        note::read(self.lock.kept_path(), self.lock.kept())
    }

    /// Whether a command with `counter` and `operation_id` may be taken. A
    /// counter below the note's is refused, and so is the note's counter
    /// under another operation. The same counter and operation passes: it is
    /// a repeat, which joins or finishes what the first began.
    pub fn check(&self, counter: u64, operation_id: &str) -> Result<(), RecordError> {
        let Some(note) = self.note()? else {
            return Ok(());
        };
        if counter < note.counter {
            return Err(RecordError::Stale {
                counter,
                recorded: note.counter,
            });
        }
        if counter == note.counter && operation_id != note.operation_id {
            return Err(RecordError::Reused);
        }
        Ok(())
    }

    /// Replaces the note, if [`check`](Self::check) passes the command. When
    /// it returns `Ok`, the new note survives a crash. A write that fails
    /// late can leave the new note to be read.
    pub fn write(
        &mut self,
        counter: u64,
        operation_id: &str,
        begun: Option<Ending>,
    ) -> Result<(), RecordError> {
        self.check(counter, operation_id)?;
        let note = Note::new(counter, operation_id, begun);
        note::write(self.lock.kept_path(), self.lock.kept(), &note)
    }
}
