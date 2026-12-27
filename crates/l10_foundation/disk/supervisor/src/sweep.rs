//! The removal of the tree of a volume, which is its directory. The start
//! runs it, and so does the call that forgets a deleted volume.
//!
//! A record that is marked deleted says that no byte of its tree is wanted.
//! The tree goes, whatever it holds and whichever boot wrote the record.
//!
//! A record of another boot was written before the host booted: the device
//! that it names is gone with that boot. The start removes such a tree,
//! unless it may hold the only copy of something: its record names no layer or
//! one that is not marked as stored, or it holds a regular file that its
//! record does not name. A key alone does not prove that the layer is stored,
//! because a seal takes the key that its caller gives. A tree also stays when a flush
//! failed in it, and when its record is not at rest: the write file may then
//! hold writes that are in no layer. A good last flush says only that those
//! writes are safe in this file.
//!
//! The removal crosses no mount. It looks through the whole tree first, so a
//! mount that it finds there leaves the tree as it was, and then it opens each
//! directory only if nothing is mounted on it.

use std::collections::HashSet;
use std::ffi::{CStr, OsStr, OsString};
use std::fmt;
use std::fs::File;
use std::io;
use std::ops::ControlFlow;
use std::os::fd::AsRawFd as _;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use nix::dir::Dir;
use nix::errno::Errno;
use nix::fcntl::{AtFlags, OFlag, open, openat};
use nix::sys::stat::{FileStat, Mode, SFlag, fstat, fstatat};
use nix::unistd::{UnlinkatFlags, unlinkat};
use pplx_space_disk_record::{
    FLUSH_FAILED_FILE, FailReason, LOCK_FILE, PENDING_FILE, Phase, RECORD_DELETED_FILE,
    RECORD_FILE, Record, RecordDir, RecordError,
};
use pplx_space_nofollow_fs::same_mount::{
    Limits, SameMountError, Visit, look, open_dir_same_mount, remove_tree,
};
use pplx_space_procfs::fdinfo::parse_fdinfo_mount_id;
use uuid::Uuid;

use crate::Error;
use crate::Why;
use crate::scan::{Unreadable, read_record};
use crate::supervisor::{Inner, Named, blocking, mark_found, stays};
use crate::within;

/// The flags that open a directory and never a symlink to one.
const DIRECTORY: OFlag = OFlag::O_RDONLY
    .union(OFlag::O_DIRECTORY)
    .union(OFlag::O_NOFOLLOW)
    .union(OFlag::O_CLOEXEC);

/// The time that the count of one kept tree's space may take.
const SIZE_LIMIT: Duration = Duration::from_secs(10);

/// What the start did with the volumes root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartReport {
    /// The volumes whose trees were removed: the deleted ones, and those of
    /// another boot.
    pub removed: Vec<Uuid>,
    /// The volumes whose trees stay: those of another boot, and the deleted
    /// ones that could not be removed, in the order of their IDs.
    pub kept: Vec<Kept>,
    /// The entries that could not be read as a volume, in the order of
    /// their names.
    pub left: Vec<Left>,
    /// How many volume directories have no record. They stay.
    pub no_record: usize,
}

impl StartReport {
    /// The disk space of the kept trees, in bytes: space of the host that is
    /// used and that no volume of this boot accounts for. `None` when one of
    /// the trees could not be counted. It does not cover [`Self::left`] or
    /// the directories with no record.
    pub fn kept_bytes(&self) -> Option<u64> {
        let mut sizes = self.kept.iter().map(|kept| kept.bytes);
        sizes.try_fold(0, |total: u64, bytes| Some(total.saturating_add(bytes?)))
    }
}

/// The tree of a volume of another boot, or of a deleted one, that the start
/// kept.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Kept {
    /// The volume's ID, which is the name of its directory.
    pub volume: Uuid,
    /// Why the tree stays. The first reason that was found is given.
    pub reason: KeptReason,
    /// The disk space that the tree takes: the blocks of each of its
    /// entries, a symlink as itself. `None` when it could not be counted,
    /// also because that took too long.
    pub bytes: Option<u64>,
}

/// Why the tree of a volume stays.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KeptReason {
    /// The record was no longer of another boot when the removal looked.
    RecordChanged,
    /// The host did not say that the volume's program is gone.
    ProgramNotGone {
        /// What the host said.
        detail: String,
    },
    /// The tree had no record when the removal looked.
    RecordGone,
    /// The record names another volume than the directory does, so what it
    /// says is not about these files.
    OtherVolume,
    /// The mark of a failed flush could not be looked up.
    MarkNotLooked,
    /// A flush failed in the volume.
    FlushFailed,
    /// The record names a layer that has no key.
    LayerNoKey,
    /// The tree holds a regular file that the record does not name.
    UnnamedFile,
    /// The write file's last flush is not known to be good.
    FlushNotKnown,
    /// The write file's last flush was good, and the record is not at rest:
    /// the file may hold writes that are in no layer.
    WriteFileNotSealed,
    /// The record names a layer and does not mark it as stored. It has a
    /// key, which alone proves nothing.
    LayerNotProvenStored,
    /// The record names no layer, so the write file is all that the volume
    /// has. It goes only with a delete of the volume.
    NoLayer,
    /// The tree could not be looked into. Nothing was removed.
    NotLooked {
        /// What failed.
        detail: String,
    },
    /// The removal did not end. A part of the tree may be gone.
    RemovalFailed {
        /// What failed.
        detail: String,
    },
}

impl fmt::Display for KeptReason {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        let words = match self {
            Self::RecordChanged => "the record is no longer of another boot",
            Self::ProgramNotGone { detail } => {
                return write!(out, "the volume's program may still run: {detail}");
            }
            Self::RecordGone => "the record is gone",
            Self::OtherVolume => "the record names another volume",
            Self::MarkNotLooked => "the mark of a failed flush could not be looked up",
            Self::FlushFailed => "a flush failed in this volume",
            Self::LayerNoKey => "a layer in the record has no key",
            Self::UnnamedFile => "the tree holds a file that the record does not name",
            Self::FlushNotKnown => "the flush of the write file is not known to be good",
            Self::WriteFileNotSealed => "the write file may hold writes that are in no layer",
            Self::LayerNotProvenStored => "a layer is not proven to be stored",
            Self::NoLayer => "the record names no layer, so only the write file holds the volume",
            Self::NotLooked { detail } => {
                let kept = "nothing was removed: the tree could not be looked into";
                return write!(out, "{kept}: {detail}");
            }
            Self::RemovalFailed { detail } => {
                return write!(out, "the tree could not be removed: {detail}");
            }
        };
        out.write_str(words)
    }
}

/// An entry of the volumes root that the start left.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Left {
    /// The entry's name in the volumes root.
    pub name: String,
    /// Why it stays.
    pub why: String,
}

/// A test runs this in each step that removes one entry.
#[cfg(test)]
pub(crate) type Hook = Arc<dyn Fn() -> io::Result<()> + Send + Sync>;

/// Why the removal of one tree ended early.
enum Halt {
    /// The tree stays, for this reason. The start goes on.
    Kept(KeptReason),
    /// The start ends with this error.
    Ended(Error),
}

impl From<Error> for Halt {
    fn from(error: Error) -> Self {
        Self::Ended(error)
    }
}

impl From<io::Error> for Halt {
    fn from(error: io::Error) -> Self {
        let detail = error.to_string();
        Self::Kept(KeptReason::RemovalFailed { detail })
    }
}

/// Removes, one after the other, every tree of a deleted volume and every
/// tree of another boot, whose program is gone.
pub(crate) async fn sweep(inner: &Inner) -> Result<StartReport, Error> {
    let scan = Inner::scan(&inner.config).await?;
    let left = |entry: Unreadable| Left {
        name: entry.name,
        why: entry.why,
    };
    let mut report = StartReport {
        removed: Vec::new(),
        kept: Vec::new(),
        left: scan.unreadable.into_iter().map(left).collect(),
        no_record: scan.no_record,
    };
    // A record was lost here, maybe with writes. Only an operator ends that.
    report
        .left
        .extend(scan.lone_marks.into_iter().map(|(name, why)| Left {
            name,
            why: why.to_owned(),
        }));
    // A marked record of this boot is listed with the volumes of this boot.
    let marked = scan.records.iter().filter(|(_, record)| record.deleted);
    let marked = marked.map(|(volume, _)| volume.to_string());
    let mut names = scan.stale;
    names.extend(marked);
    names.sort();
    for name in names {
        // The walk lists a record only under a volume's ID.
        let volume = Uuid::try_parse(&name).map_err(|error| Error::Task(error.to_string()))?;
        let gate = inner.locks.gate(&volume);
        let _held = gate.lock().await;
        // A forget can have removed the tree while the lock was taken.
        let path = inner.config.directory_of(volume);
        let there = blocking(move || path.symlink_metadata()).await?;
        if there.is_err_and(|error| error.kind() == io::ErrorKind::NotFound) {
            continue;
        }
        match remove_volume_tree(inner, volume).await {
            Ok(()) => {
                inner.remove_entry(volume);
                report.removed.push(volume);
            }
            Err(Halt::Kept(reason)) => {
                if reason == KeptReason::OtherVolume {
                    tracing::error!(%volume, "{reason}");
                }
                let path = inner.config.directory_of(volume);
                let count = move || bytes_of(&path, Instant::now() + SIZE_LIMIT);
                let bytes = blocking(count).await?.ok();
                report.kept.push(Kept {
                    volume,
                    reason,
                    bytes,
                });
            }
            Err(Halt::Ended(error)) => return Err(error),
        }
    }
    report.kept.sort_by_key(|kept| kept.volume);
    report.left.sort_by(|one, other| one.name.cmp(&other.name));
    Ok(report)
}

/// The volume's record, of whichever boot wrote it.
pub(crate) async fn record_of_any_boot(
    inner: &Inner,
    volume: Uuid,
) -> Result<Option<Record>, Error> {
    let path = inner.config.directory_of(volume);
    let read = blocking(move || match RecordDir::open(&path) {
        Ok(dir) => dir.read_of_any_boot(),
        Err(RecordError::NoDirectory) => Ok(None),
        Err(error) => Err(error),
    });
    let source = match read.await? {
        Ok(Some(record)) if record.volume_id != volume.to_string() => RecordError::OtherVolume,
        Ok(record) => return Ok(record),
        Err(source) => source,
    };
    Err(Error::Record { volume, source })
}

/// Whether the volume's directory holds anything besides the files of its
/// record: the record, a change of it that is pending, and the lock file.
pub(crate) async fn files_stand(inner: &Inner, volume: Uuid) -> Result<bool, Error> {
    let path = inner.config.directory_of(volume);
    let read = blocking(move || {
        for entry in std::fs::read_dir(path)? {
            let name = entry?.file_name();
            // The removal of the record takes the mark of a failed flush, or
            // refuses it by name.
            let own = [RECORD_FILE, PENDING_FILE, LOCK_FILE, FLUSH_FAILED_FILE];
            if !own.iter().any(|own| name == OsStr::new(own)) {
                return Ok(true);
            }
        }
        Ok(false)
    });
    let failed = |source: io::Error| Error::Record {
        volume,
        source: RecordError::Io(source),
    };
    read.await?.map_err(failed)
}

/// Removes what stays of a volume that has no record when its first write or
/// its removal ended early: the pending record, the lock file and the
/// directory. A directory with anything else in it stays, and the call says
/// that there is no record, or names the mark of a failed flush. The caller
/// holds the volume's lock, and the lock file is locked here too, so no
/// change of the record runs meanwhile. That lock is only tried: while
/// another holds it, the call is [`RecordError::Busy`] and removes nothing.
pub(crate) async fn remove_empty(inner: &Inner, volume: Uuid) -> Result<(), Error> {
    let path = inner.config.directory_of(volume);
    let (volumes, name) = (inner.config.volumes_root.clone(), volume.to_string());
    let read = blocking(move || {
        // Every look and every removal below goes through this handle, so
        // none of them reaches a filesystem that is mounted at the name.
        let Some(top) = open_unmounted(&volumes, &name)? else {
            return Ok(None);
        };
        // The type of the entry itself: no link is followed.
        let lock = match fstatat(&top, LOCK_FILE, AtFlags::AT_SYMLINK_NOFOLLOW) {
            Ok(found) if kind(&found) == SFlag::S_IFREG => {
                let flags = OFlag::O_RDWR | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC;
                let lock = File::from(openat(&top, LOCK_FILE, flags, Mode::empty())?);
                lock.try_lock()?;
                Some(lock)
            }
            Err(errno) if errno != Errno::ENOENT => return Err(errno.into()),
            _ => None,
        };
        let (mut other, mut mark) = (false, false);
        let mut entries = Dir::openat(&top, ".", DIRECTORY, Mode::empty())?;
        for entry in entries.iter() {
            let entry = entry?;
            let name = entry.file_name();
            if matches!(name.to_bytes(), b"." | b"..") {
                continue;
            }
            mark |= name.to_bytes() == FLUSH_FAILED_FILE.as_bytes();
            let own = [PENDING_FILE, LOCK_FILE]
                .iter()
                .any(|own| own.as_bytes() == name.to_bytes());
            let stat = fstatat(&top, name, AtFlags::AT_SYMLINK_NOFOLLOW)?;
            other |= !(own && kind(&stat) == SFlag::S_IFREG);
        }
        drop(entries);
        Ok(Some((other, mark, lock, Arc::new(top))))
    });
    let failed = |source: io::Error| match source.kind() {
        io::ErrorKind::WouldBlock => {
            let source = RecordError::Busy;
            Error::Record { volume, source }
        }
        _ => Error::Removal { volume, source },
    };
    let (_locked, top) = match read.await?.map_err(failed)? {
        None => return Ok(()),
        // A record was lost, maybe with writes. Only an operator ends that.
        Some((_, true, ..)) => {
            let source = RecordError::MarkWithoutRecord;
            return Err(Error::Record { volume, source });
        }
        Some((true, false, ..)) => return Err(Error::NoRecord { volume }),
        Some((false, false, lock, top)) => (lock, top),
    };
    let removed = async {
        let at = Arc::clone(&top);
        removal(inner, move || remove_file(&at, PENDING_FILE)).await?;
        // The pending record must be gone on disk before the lock file goes.
        sync_tree(inner, &top).await?;
        removal(inner, move || remove_file(&top, LOCK_FILE)).await?;
        removal(inner, move || std::fs::remove_dir(path)).await
    };
    ended(volume, removed.await)
}

/// Removes the tree of a volume whose record is marked deleted, for the call
/// that forgets it. When the call fails, the marked record stays.
pub(crate) async fn remove_deleted(inner: &Inner, volume: Uuid) -> Result<(), Error> {
    ended(volume, remove_volume_tree(inner, volume).await)
}

/// What a removal that a call asked for answers.
fn ended(volume: Uuid, removed: Result<(), Halt>) -> Result<(), Error> {
    match removed {
        Ok(()) => Ok(()),
        Err(Halt::Kept(reason)) => {
            let source = io::Error::other(reason.to_string());
            Err(Error::Removal { volume, source })
        }
        Err(Halt::Ended(error)) => Err(error),
    }
}

/// Removes one tree. The record goes after every other file of the volume,
/// so a removal that stops early leaves a marked record or a record of another
/// boot again, or a directory with no file of the volume.
async fn remove_volume_tree(inner: &Inner, volume: Uuid) -> Result<(), Halt> {
    // A record that cannot be read is not marked. The next read names why.
    let marked = record_of_any_boot(inner, volume).await;
    let deleted = matches!(marked, Ok(Some(record)) if record.deleted);
    if !deleted {
        let (volumes, boot_id) = (
            inner.config.volumes_root.clone(),
            inner.config.boot_id.clone(),
        );
        let read = blocking(move || read_record(&volumes, volume, &boot_id)).await?;
        if !matches!(read, Err(RecordError::OtherBoot)) {
            return Err(Halt::Kept(KeptReason::RecordChanged));
        }
    }
    match inner.gone(volume).await {
        Ok(()) => {}
        Err(error) => {
            let detail = match error {
                Error::Host { source, .. } => format!("the host could not say: {source}"),
                error => error.to_string(),
            };
            return Err(Halt::Kept(KeptReason::ProgramNotGone { detail }));
        }
    }
    let path = inner.config.directory_of(volume);
    // The path to the volumes may hold a link. No name below it is followed.
    let volumes = inner.config.volumes_root.clone();
    let flags = DIRECTORY.difference(OFlag::O_NOFOLLOW);
    let volumes = blocking(move || open(&volumes, flags, Mode::empty())).await?;
    let volumes = volumes.map_err(|errno| not_looked(&errno.into()))?;
    let volumes = Arc::new(File::from(volumes));
    let name = volume.to_string();
    // A filesystem mounted at the directory is not the volume's tree.
    let (above, at) = (Arc::clone(&volumes), path.clone());
    let mounted = blocking(move || {
        let at = open(&at, DIRECTORY, Mode::empty())?;
        Ok::<_, io::Error>(mount_of(&above)? != mount_of(&File::from(at))?)
    });
    if mounted.await?.map_err(|error| not_looked(&error))? {
        let detail = format!("{name} is a mount point");
        return Err(Halt::Kept(KeptReason::NotLooked { detail }));
    }
    let (above, below) = (Arc::clone(&volumes), name.clone());
    let looked = move || look(&above, below.as_ref(), &Limits::default());
    let looked = blocking(looked).await?.map_err(io::Error::other);
    looked.map_err(|error| not_looked(&error))?;
    #[cfg(test)]
    if let Some(hook) = inner.after_look() {
        let done = blocking(move || hook()).await?;
        done.map_err(|error| not_looked(&error))?;
    }
    let top = blocking(move || open_dir_same_mount(&volumes, name.as_ref())).await?;
    let top = top
        .map_err(io::Error::other)
        .map_err(|error| not_looked(&error))?;
    let top = Arc::new(top);
    if !deleted {
        let (at, record_at) = (Arc::clone(&top), path.clone());
        let why = blocking(move || keeps(volume, &record_at, &at)).await?;
        if let Some(why) = why.map_err(|error| not_looked(&error))? {
            return Err(Halt::Kept(why));
        }
    }
    // The mark must be on disk before the first file goes. A change that
    // marked the record can have ended before its own sync.
    if deleted {
        sync_tree(inner, &top).await?;
    }
    let at = Arc::clone(&top);
    let names = blocking(move || data_entries(&at)).await?;
    for name in names.map_err(|error| not_looked(&error))? {
        let top = Arc::clone(&top);
        removal(inner, move || remove_entry(&top, &name)).await?;
    }
    sync(&top).await?;
    let record = Arc::clone(&top);
    removal(inner, move || {
        remove_file(&record, RECORD_FILE)?;
        remove_file(&record, RECORD_DELETED_FILE)
    })
    .await?;
    sync(&top).await?;
    removal(inner, move || remove_file(&top, LOCK_FILE)).await?;
    removal(inner, move || std::fs::remove_dir(path)).await
}

/// An error before the first removal.
fn not_looked(error: &io::Error) -> Halt {
    let detail = error.to_string();
    Halt::Kept(KeptReason::NotLooked { detail })
}

/// Refuses a tree with a filesystem mounted on it or below it, before its
/// record is marked deleted: the removal would not enter it. Another failure
/// of the look below the top is left to the removal.
pub(crate) async fn refuse_mounted(inner: &Inner, volume: Uuid) -> Result<(), Error> {
    let (volumes, name) = (inner.config.volumes_root.clone(), volume.to_string());
    let looked = blocking(
        move || match mounts_in(&volumes, &name, &Limits::default())? {
            Err(error @ SameMountError::Mounted { .. }) => Err(io::Error::other(error)),
            _ => Ok(()),
        },
    );
    let looked: io::Result<()> = looked.await?;
    looked.map_err(|source| Error::Removal { volume, source })
}

/// The look of a rest before its mark. Nothing else looks after it, so only a
/// look that went through the whole tree says that nothing is mounted: any
/// failure of it is an error. `false` when it did not end by `until`.
pub(crate) async fn seen_unmounted(
    inner: &Inner,
    volume: Uuid,
    until: Option<tokio::time::Instant>,
) -> Result<bool, Error> {
    let (volumes, name) = (inner.config.volumes_root.clone(), volume.to_string());
    let limits = Limits {
        deadline: until.map(tokio::time::Instant::into_std),
        ..Limits::default()
    };
    #[cfg(test)]
    let at_look = {
        let hook = inner.at_look.lock();
        hook.unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    };
    let looked = blocking(move || {
        #[cfg(test)]
        if let Some(hook) = at_look {
            hook();
        }
        match mounts_in(&volumes, &name, &limits)? {
            Ok(()) => Ok(true),
            Err(SameMountError::Limit {
                limit: "deadline", ..
            }) => Ok(false),
            Err(error) => Err(io::Error::other(error)),
        }
    });
    // A look that hangs on the disk is left to run on its thread.
    let Some(looked) = within(until, looked).await else {
        return Ok(false);
    };
    let looked: io::Result<bool> = looked?;
    looked.map_err(|source| Error::Removal { volume, source })
}

/// What [`look`] says of the directory of the volume `name`. A name that is
/// not there holds no mount.
fn mounts_in(
    volumes: &Path,
    name: &str,
    limits: &Limits,
) -> io::Result<Result<(), SameMountError>> {
    if open_unmounted(volumes, name)?.is_none() {
        return Ok(Ok(()));
    }
    let flags = DIRECTORY.difference(OFlag::O_NOFOLLOW);
    let above = File::from(open(volumes, flags, Mode::empty())?);
    Ok(look(&above, name.as_ref(), limits).map(drop))
}

/// The directory of the volume `name`, opened, when no filesystem is mounted
/// on it. `None` when it is not there.
fn open_unmounted(volumes: &Path, name: &str) -> io::Result<Option<File>> {
    // The path to the volumes may hold a link. No name below it is followed.
    let flags = DIRECTORY.difference(OFlag::O_NOFOLLOW);
    let volumes = match open(volumes, flags, Mode::empty()) {
        Ok(volumes) => File::from(volumes),
        Err(Errno::ENOENT) => return Ok(None),
        Err(errno) => return Err(errno.into()),
    };
    let at = match openat(&volumes, name, DIRECTORY, Mode::empty()) {
        Ok(at) => File::from(at),
        Err(Errno::ENOENT) => return Ok(None),
        Err(errno) => return Err(errno.into()),
    };
    if mount_of(&volumes)? != mount_of(&at)? {
        return Err(io::Error::other(format!("{name} is a mount point")));
    }
    let top = open_dir_same_mount(&volumes, name.as_ref()).map_err(io::Error::other)?;
    Ok(Some(top))
}

/// The mount that the open directory is on.
fn mount_of(directory: &File) -> io::Result<u64> {
    let path = format!("/proc/self/fdinfo/{}", directory.as_raw_fd());
    let found = parse_fdinfo_mount_id(&std::fs::read_to_string(path)?);
    found.ok_or_else(|| io::Error::other("the mount of a directory cannot be read"))
}

/// Why the tree under `top` stays, when it may hold the only copy of a
/// layer.
fn keeps(volume: Uuid, path: &Path, top: &File) -> io::Result<Option<KeptReason>> {
    let dir = RecordDir::open(path).map_err(io::Error::other)?;
    let Some(record) = dir.read_of_any_boot().map_err(io::Error::other)? else {
        return Ok(Some(KeptReason::RecordGone));
    };
    // A record of another boot is read without its volume being asked for.
    if record.volume_id != volume.to_string() {
        return Ok(Some(KeptReason::OtherVolume));
    }
    let Ok(marked) = mark_found(path) else {
        return Ok(Some(KeptReason::MarkNotLooked));
    };
    if marked || record.phase == Phase::Failed(FailReason::FlushFailed) {
        return Ok(Some(KeptReason::FlushFailed));
    }
    if record.layers.iter().any(|layer| layer.key.is_none()) {
        return Ok(Some(KeptReason::LayerNoKey));
    }
    let local = record
        .layers
        .iter()
        .filter_map(|layer| layer.local.as_ref());
    let mut named: Vec<&str> = local.map(|local| local.file.as_str()).collect();
    named.extend([&*record.write.data, &*record.write.index]);
    // The record crate's own files.
    named.extend([RECORD_FILE, PENDING_FILE, LOCK_FILE, FLUSH_FAILED_FILE]);
    if holds_other_file(top, &named)? {
        return Ok(Some(KeptReason::UnnamedFile));
    }
    if !record.flush_known() {
        return Ok(Some(KeptReason::FlushNotKnown));
    }
    if !record.at_rest {
        return Ok(Some(KeptReason::WriteFileNotSealed));
    }
    // The tree holds the write file and every layer file, so it goes only
    // when the write file may.
    Ok(stays(&record, Named::WriteFile).map(|why| match why {
        Why::NoLayer => KeptReason::NoLayer,
        _ => KeptReason::LayerNotProvenStored,
    }))
}

/// The most directories below the top of a tree that a walk goes down.
const MAX_DEPTH: usize = 64;

/// What [`walk`] shows of each entry: how many directories below the top it
/// is in, its name and its status.
type Seen<'a> = dyn FnMut(usize, &CStr, &FileStat) -> io::Result<ControlFlow<()>> + 'a;

/// Shows every entry under `at` to `seen`, until it breaks. No symlink is
/// followed and no mount is entered. One handle is held for each level on the way down, and none for
/// a directory that waits, so a walk never holds more than [`MAX_DEPTH`]
/// of them and a few more. A tree that is deeper than that is an error.
fn walk(at: &File, depth: usize, seen: &mut Seen<'_>) -> io::Result<ControlFlow<()>> {
    let mut below = Vec::new();
    let mut directory = Dir::openat(at, ".", DIRECTORY, Mode::empty())?;
    for entry in directory.iter() {
        let entry = entry?;
        let name: &CStr = entry.file_name();
        if matches!(name.to_bytes(), b"." | b"..") {
            continue;
        }
        let stat = fstatat(at, name, AtFlags::AT_SYMLINK_NOFOLLOW)?;
        if seen(depth, name, &stat)?.is_break() {
            return Ok(ControlFlow::Break(()));
        }
        if kind(&stat) == SFlag::S_IFDIR {
            below.push(name.to_owned());
        }
    }
    drop(directory);
    for name in below {
        if depth >= MAX_DEPTH {
            let deep = format!("the tree is more than {MAX_DEPTH} directories deep");
            return Err(io::Error::other(deep));
        }
        let next = open_dir_same_mount(at, OsStr::from_bytes(name.to_bytes()));
        let next = next.map_err(io::Error::other)?;
        if walk(&next, depth + 1, seen)?.is_break() {
            return Ok(ControlFlow::Break(()));
        }
    }
    Ok(ControlFlow::Continue(()))
}

fn kind(stat: &FileStat) -> SFlag {
    SFlag::from_bits_truncate(stat.st_mode) & SFlag::S_IFMT
}

/// The disk space of the tree at `path`, in bytes. No symlink is followed,
/// and an entry with several names counts once. A count that has not ended
/// at `until` is an error.
fn bytes_of(path: &Path, until: Instant) -> io::Result<u64> {
    let top = File::from(open(path, DIRECTORY, Mode::empty())?);
    let mut counted = HashSet::new();
    let mut total = 0_u64;
    let mut count = |stat: &FileStat| {
        if counted.insert((stat.st_dev, stat.st_ino)) {
            let blocks = u64::try_from(stat.st_blocks).unwrap_or(0);
            total = total.saturating_add(blocks.saturating_mul(512));
        }
    };
    count(&fstat(&top)?);
    // It never breaks.
    let _ = walk(&top, 0, &mut |_, _, stat| {
        count(stat);
        if Instant::now() >= until {
            return Err(io::ErrorKind::TimedOut.into());
        }
        Ok(ControlFlow::Continue(()))
    })?;
    Ok(total)
}

/// Whether the tree under `top` holds a regular file that is not one of
/// `named` in `top` itself. No symlink is followed and no mount is entered:
/// a directory with a mount on it is an error.
fn holds_other_file(top: &File, named: &[&str]) -> io::Result<bool> {
    let found = walk(top, 0, &mut |depth, name, stat| {
        let listed = depth == 0 && named.iter().any(|n| n.as_bytes() == name.to_bytes());
        Ok(if kind(stat) == SFlag::S_IFREG && !listed {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        })
    })?;
    Ok(found.is_break())
}

/// Runs one removal as one step that writes: a close waits for it, and
/// after a close it does not run.
async fn removal<T: Send + 'static>(
    inner: &Inner,
    work: impl FnOnce() -> io::Result<T> + Send + 'static,
) -> Result<T, Halt> {
    let _gate = inner.writing().await?;
    #[cfg(test)]
    let hook = inner.hook();
    let done = blocking(move || {
        #[cfg(test)]
        if let Some(hook) = hook {
            hook()?;
        }
        work()
    });
    Ok(done.await??)
}

/// The sync of a volume's directory that must hold before the next removal.
async fn sync_tree(inner: &Inner, top: &Arc<File>) -> Result<(), Halt> {
    #[cfg(test)]
    if inner
        .fail_tree_sync
        .load(std::sync::atomic::Ordering::SeqCst)
    {
        return Err(io::Error::other("a test failed this sync").into());
    }
    #[cfg(not(test))]
    let _ = inner;
    sync(top).await
}

async fn sync(directory: &Arc<File>) -> Result<(), Halt> {
    let directory = Arc::clone(directory);
    Ok(blocking(move || directory.sync_all()).await??)
}

/// Removes a file of the record. One that is not there is `Ok`.
fn remove_file(top: &File, name: &str) -> io::Result<()> {
    match unlinkat(top, name, UnlinkatFlags::NoRemoveDir) {
        Ok(()) | Err(Errno::ENOENT) => Ok(()),
        Err(errno) => Err(errno.into()),
    }
}

/// The names in `top` but for the record, under either of its names, and the
/// lock file.
fn data_entries(top: &File) -> io::Result<Vec<OsString>> {
    let mut directory = Dir::openat(top, ".", DIRECTORY, Mode::empty())?;
    let mut names = Vec::new();
    for entry in directory.iter() {
        let entry = entry?;
        let name = entry.file_name().to_bytes();
        let kept = [RECORD_FILE, RECORD_DELETED_FILE, LOCK_FILE]
            .iter()
            .any(|k| k.as_bytes() == name);
        if !matches!(name, b"." | b"..") && !kept {
            names.push(OsStr::from_bytes(name).to_owned());
        }
    }
    Ok(names)
}

/// Removes one entry of `top`: a file or a symlink as itself, and a directory
/// with all below it.
fn remove_entry(top: &File, name: &OsStr) -> io::Result<()> {
    match unlinkat(top, name, UnlinkatFlags::NoRemoveDir) {
        Ok(()) | Err(Errno::ENOENT) => return Ok(()),
        Err(Errno::EISDIR) => {}
        Err(errno) => return Err(errno.into()),
    }
    let walked = remove_tree(top, name, &Limits::default(), &mut |_| Ok(Visit::Walk));
    walked.map(drop).map_err(io::Error::other)
}

#[cfg(test)]
mod tests;
