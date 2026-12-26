//! The undo of a seal whose program is gone, see [`SealUndo`].
//!
//! It runs only after the [`Host`](crate::Host) said that the program is gone;
//! a call that has no answer says nothing of that. Each step can be done
//! again, so the next look at the record goes on where a supervisor ended.
//! Only a named mismatch fails the volume; after a passing error the undo is
//! made again from its first step. A sync is not made again after it failed:
//! see [`ComingWrite::syncing`].

use std::collections::HashSet;
use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};
#[cfg(test)]
use std::sync::atomic::Ordering::SeqCst;
use std::sync::{MutexGuard, PoisonError};

use async_trait::async_trait;
use pplx_space_disk_record::{ComingWrite, FailReason, Phase, Record};
use uuid::Uuid;

use crate::supervisor::{Gate, Inner, Step, VolumeState, blocking};
use crate::{Error, FillError, after, within};

/// Why a call of [`SealUndo`] did not end well.
#[derive(Debug, thiserror::Error)]
pub enum UndoError {
    /// The files do not allow the undo, and a repeat would find the same.
    /// The volume fails and keeps its files.
    #[error("the undo is refused: {name}")]
    Refused {
        /// What does not match.
        name: Mismatch,
    },
    /// Not yet: the call could not be done now, as with no memory, no space,
    /// too many open files, an interrupted call or a time limit that passed.
    /// Every other error is of this kind too. It is made again later.
    #[error("not yet: {0}")]
    Passing(FillError),
}

/// What fails an undo for good.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum Mismatch {
    /// The coming write file holds data.
    #[error("the coming write file holds data")]
    ComingData,
    /// The index does not have the noted length.
    #[error("the index does not have the noted length")]
    IndexLength,
    /// The data file is shorter than the noted length.
    #[error("the data file is shorter than the noted length")]
    ShorterData,
    /// A file of the old write file is not there.
    #[error("a file of the write file is missing")]
    FileMissing,
    /// The header does not say what the record says.
    #[error("the header does not say what the record says")]
    Header,
    /// A sync of the cut data file failed or may have: a write of that file
    /// may be lost. The volume fails as for a failed flush.
    #[error("a sync of the cut data file is not known to be good")]
    SyncFailed,
}

impl From<io::Error> for UndoError {
    fn from(error: io::Error) -> Self {
        Self::Passing(error.into())
    }
}

fn refused(name: Mismatch) -> UndoError {
    UndoError::Refused { name }
}

fn passing(error: impl Into<FillError>) -> UndoError {
    UndoError::Passing(error.into())
}

/// What the supervisor needs of the disk engine to undo a seal that did not
/// finish. No program of the volume runs during a call, and each call is safe
/// to make again.
#[async_trait]
pub trait SealUndo: Send + Sync {
    /// Whether the coming write file of the seal holds no data: at most its
    /// header, or no file at all.
    async fn holds_no_data(&self, data: &Path, index: &Path) -> Result<bool, UndoError>;
    /// Cuts the data file of the old write file back to `data_len` bytes and
    /// leaves the index. It refuses when the index is not `index_len` bytes
    /// long, the data file is shorter than `data_len` or a file is missing.
    /// `true` when it cut. A repeat after a call that ended at any point
    /// leaves the same bytes as one call. The call does not sync: the
    /// supervisor syncs the data file and records that it does, and it knows
    /// nothing of a sync inside this call.
    async fn undo_unfinished_seal(
        &self,
        data: &Path,
        index: Option<&Path>,
        data_len: u64,
        index_len: u64,
    ) -> Result<bool, UndoError>;
    /// What the header of a write file says.
    async fn header(&self, data: &Path, index: &Path) -> Result<FileHeader, UndoError>;
}

/// What the header of a write file says of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileHeader {
    /// The file's ID.
    pub id: Uuid,
    /// The size of the volume.
    pub virtual_size: u64,
}

impl Inner {
    /// Ends the seal `seal` of a volume whose program is gone: a seal that
    /// the record does not say as finished is undone. A refused undo fails
    /// the volume and keeps its files. `false` after a passing error: the
    /// record is as it was, and the caller calls again. The caller holds the
    /// volume's lock.
    pub(crate) async fn end_dead_seal(
        &self,
        volume: Uuid,
        record: &Record,
        seal: Uuid,
    ) -> Result<bool, Error> {
        let serve = (record.device_id, record.owner_tag);
        // No program: the volume is not served, whatever the undo does.
        if record.phase == Phase::Serving {
            self.note(volume, serve, VolumeState::Lost);
        }
        // A close waits for the whole undo: a cut that began is not left.
        let writing = self.writing().await?;
        if let Some(coming) = &record.coming_write {
            let directory = self.config.directory_of(volume);
            let cut = self.cut_seal(&writing, &directory, record, coming);
            match cut.await {
                Ok(()) => {}
                Err(error @ UndoError::Passing(_)) => {
                    tracing::warn!(%volume, %error, "a seal is not undone yet");
                    return Ok(false);
                }
                Err(error) => {
                    tracing::error!(
                        %volume,
                        %error,
                        "a seal cannot be undone, so the volume failed and its files stay"
                    );
                    let reason = match error {
                        UndoError::Refused {
                            name: Mismatch::SyncFailed,
                        } => {
                            // Also when the write below fails.
                            self.hear(volume, serve);
                            FailReason::FlushFailed
                        }
                        _ => FailReason::SealFailed,
                    };
                    let identity = record.clone();
                    self.change(&writing, volume, false, move |dir| {
                        dir.set_phase(&identity.identity(), Phase::Failed(reason))
                    })
                    .await?;
                    self.note(volume, serve, VolumeState::Failed(reason));
                    return Ok(true);
                }
            }
            // Before the record drops the names: nothing else says them.
            let names = [&coming.data, &coming.index].map(|name| directory.join(name));
            let removed = blocking(move || remove(&directory, &names)).await?;
            removed.map_err(|source| Error::Directory { volume, source })?;
            self.at(Step::UndoRemoved).await;
            let (identity, write) = (record.clone(), record.write.id);
            self.change(&writing, volume, false, move |dir| {
                dir.drop_seal(&identity.identity(), write)
            })
            .await?;
            self.at(Step::UndoDropped).await;
        }
        let identity = record.clone();
        self.change(&writing, volume, false, move |dir| {
            dir.close_seal(&identity.identity(), seal)
        })
        .await?;
        Ok(true)
    }

    /// Cuts the old write file back to what it was before the seal, synced,
    /// and checks that it is the file that the record names.
    async fn cut_seal(
        &self,
        writing: &Gate<'_>,
        directory: &Path,
        record: &Record,
        coming: &ComingWrite,
    ) -> Result<(), UndoError> {
        // A new open of the file is told nothing of the failed sync, so no
        // second sync is asked.
        if coming.syncing && !self.sync_not_lost().contains(&coming.id) {
            return Err(refused(Mismatch::SyncFailed));
        }
        let limit = self.config.control_limit;
        let at = |name: &String| directory.join(name);
        let (data, index) = (at(&record.write.data), at(&record.write.index));
        let (new_data, new_index) = (at(&coming.data), at(&coming.index));
        // Both looks have a limit, and nothing is cut when one passes it.
        let empty = self.undo.holds_no_data(&new_data, &new_index);
        let empty = within(after(limit), empty).await;
        if !empty.ok_or_else(|| passing("no answer"))?? {
            return Err(refused(Mismatch::ComingData));
        }
        self.at(Step::UndoChecked).await;
        // No limit: a cut that began is not left.
        let lengths = (coming.old_data_len, coming.old_index_len);
        self.undo
            .undo_unfinished_seal(&data, Some(&index), lengths.0, lengths.1)
            .await?;
        let cut = data.clone();
        let opened = blocking(move || File::open(cut)).await;
        let file = match opened.map_err(passing)? {
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return Err(refused(Mismatch::FileMissing));
            }
            opened => opened?,
        };
        // The record says it before the sync: a supervisor that ends during
        // the sync leaves a volume that the next one does not open.
        self.sync_not_lost().insert(coming.id);
        self.seal_syncing(writing, record, true).await?;
        self.at(Step::UndoSyncing).await;
        self.sync_not_lost().remove(&coming.id);
        #[cfg(test)]
        let fail = self.fail_cut_sync.swap(false, SeqCst);
        let synced = blocking(move || {
            #[cfg(test)]
            if fail {
                return Err(io::Error::other("a test failed this sync"));
            }
            file.sync_all()
        });
        if synced.await.map_err(passing)?.is_err() {
            return Err(refused(Mismatch::SyncFailed));
        }
        // Kept while the record may still say that the sync runs.
        self.sync_not_lost().insert(coming.id);
        self.seal_syncing(writing, record, false).await?;
        self.at(Step::UndoCut).await;
        let header = self.undo.header(&data, &index);
        let header = within(after(limit), header).await;
        let header = header.ok_or_else(|| passing("no answer"))??;
        let named = FileHeader {
            id: record.write.id,
            virtual_size: coming.virtual_size,
        };
        if header != named {
            return Err(refused(Mismatch::Header));
        }
        Ok(())
    }

    async fn seal_syncing(
        &self,
        writing: &Gate<'_>,
        record: &Record,
        syncing: bool,
    ) -> Result<(), UndoError> {
        let (identity, write) = (record.clone(), record.write.id);
        let volume = record.volume_id.parse().map_err(passing)?;
        self.change(writing, volume, false, move |dir| {
            dir.set_seal_syncing(&identity.identity(), write, syncing)
        })
        .await
        .map_err(passing)
    }

    fn sync_not_lost(&self) -> MutexGuard<'_, HashSet<Uuid>> {
        self.sync_not_lost
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

/// Removes the files that are there, and syncs their directory.
fn remove(directory: &Path, files: &[PathBuf]) -> io::Result<()> {
    for file in files {
        match std::fs::remove_file(file) {
            Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error),
            _ => {}
        }
    }
    File::open(directory)?.sync_all()
}
