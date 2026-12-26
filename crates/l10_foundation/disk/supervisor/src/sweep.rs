//! The removal of the trees of another boot, which the start runs.
//!
//! A tree is the directory of one volume. Its record is of another boot
//! when the host has booted since the record was written: the device that
//! the record names is gone with that boot.
//!
//! A tree that may hold the only copy of data stays: its record is not at
//! rest or names a layer with no key, or it holds a regular file that its
//! record does not name. A tree whose record names another volume stays too,
//! and is logged as an error.

use std::ffi::CStr;
use std::fs::File;
use std::io;
use std::os::fd::AsRawFd as _;
use std::path::Path;
use std::sync::Arc;

use nix::dir::Dir;
use nix::errno::Errno;
use nix::fcntl::{AtFlags, OFlag, open, openat};
use nix::sys::stat::{Mode, SFlag, fstatat};
use nix::unistd::{UnlinkatFlags, unlinkat};
use pplx_space_disk_record::{LOCK_FILE, PENDING_FILE, RECORD_FILE, RecordDir, RecordError};
use pplx_space_procfs::fdinfo::parse_fdinfo_mount_id;
use uuid::Uuid;

use crate::Error;
use crate::scan::{Unreadable, read_record};
use crate::supervisor::{Inner, blocking};

/// The flags that open a directory and never a symlink to one.
const DIRECTORY: OFlag = OFlag::O_RDONLY
    .union(OFlag::O_DIRECTORY)
    .union(OFlag::O_NOFOLLOW)
    .union(OFlag::O_CLOEXEC);

/// What the start did with the volumes root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartReport {
    /// The volumes whose trees of another boot were removed.
    pub removed: Vec<Uuid>,
    /// The entries that stay although they are not a volume of this boot,
    /// or could not be told to be one, in the order of their names.
    pub left: Vec<Left>,
    /// How many volume directories have no record. They stay.
    pub no_record: usize,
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
    Left(String),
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
        Self::Left(format!("the tree could not be removed: {error}"))
    }
}

/// Removes every tree of another boot whose program is gone, one after the
/// other.
pub(crate) async fn sweep(inner: &Inner) -> Result<StartReport, Error> {
    let scan = Inner::scan(&inner.config).await?;
    let left = |entry: Unreadable| Left {
        name: entry.name,
        why: entry.why,
    };
    let mut report = StartReport {
        removed: Vec::new(),
        left: scan.unreadable.into_iter().map(left).collect(),
        no_record: scan.no_record,
    };
    for name in scan.stale {
        // The walk lists a record of another boot only under a volume's ID.
        let volume = Uuid::try_parse(&name).map_err(|error| Error::Task(error.to_string()))?;
        match remove_tree(inner, volume).await {
            Ok(()) => report.removed.push(volume),
            Err(Halt::Left(why)) => report.left.push(Left { name, why }),
            Err(Halt::Ended(error)) => return Err(error),
        }
    }
    report.left.sort_by(|one, other| one.name.cmp(&other.name));
    Ok(report)
}

/// Removes one tree. The record goes after every other file of the volume,
/// so a removal that stops early leaves a tree of another boot again, or a
/// directory with no file of the volume.
async fn remove_tree(inner: &Inner, volume: Uuid) -> Result<(), Halt> {
    let (root, boot_id) = (
        inner.config.volumes_root.clone(),
        inner.config.boot_id.clone(),
    );
    let read = blocking(move || read_record(&root, volume, &boot_id)).await?;
    if !matches!(read, Err(RecordError::OtherBoot)) {
        let why = "the record is no longer of another boot";
        return Err(Halt::Left(why.to_owned()));
    }
    match inner.gone(volume).await {
        Ok(()) => {}
        Err(Error::Host { source, .. }) => {
            return Err(Halt::Left(format!("the host could not say: {source}")));
        }
        Err(error) => return Err(Halt::Left(error.to_string())),
    }
    let path = inner.config.directory_of(volume);
    let top = path.clone();
    let top = blocking(move || open(&top, DIRECTORY, Mode::empty())).await?;
    let top = Arc::new(File::from(top.map_err(io::Error::from)?));
    // A filesystem mounted at the directory is not the volume's tree.
    let (root, at) = (inner.config.volumes_root.clone(), Arc::clone(&top));
    if blocking(move || Ok::<_, io::Error>(mount_of(&File::open(root)?)? != mount_of(&at)?))
        .await??
    {
        let why = "the volume's directory is a mount point";
        return Err(Halt::Left(why.to_owned()));
    }
    let (at, record_at) = (Arc::clone(&top), path.clone());
    if let Some(why) = blocking(move || keeps(volume, &record_at, &at)).await?? {
        if why == OTHER_VOLUME {
            tracing::error!(%volume, "{why}");
        }
        return Err(Halt::Left(why.to_owned()));
    }
    loop {
        let top = Arc::clone(&top);
        if !removal(inner, move || remove_one(&top)).await? {
            break;
        }
    }
    sync(&top).await?;
    let record = Arc::clone(&top);
    removal(inner, move || remove_file(&record, RECORD_FILE)).await?;
    sync(&top).await?;
    removal(inner, move || remove_file(&top, LOCK_FILE)).await?;
    removal(inner, move || std::fs::remove_dir(path)).await
}

/// The mount that the open directory is on.
fn mount_of(directory: &File) -> io::Result<u64> {
    let path = format!("/proc/self/fdinfo/{}", directory.as_raw_fd());
    let found = parse_fdinfo_mount_id(&std::fs::read_to_string(path)?);
    found.ok_or_else(|| io::Error::other("the mount of a directory cannot be read"))
}

/// Why a tree with the record of another volume stays.
const OTHER_VOLUME: &str = "the record names another volume";

/// Why the tree under `top` stays, when it is not known to be the tree of
/// `volume` or may hold the only copy of a layer.
fn keeps(volume: Uuid, path: &Path, top: &File) -> io::Result<Option<&'static str>> {
    let read = RecordDir::open(path).and_then(|dir| dir.read_of_any_boot());
    let Some(record) = read.map_err(io::Error::other)? else {
        return Ok(Some("the record is gone"));
    };
    // A record of another boot is read without its volume being asked for.
    if record.volume_id != volume.to_string() {
        return Ok(Some(OTHER_VOLUME));
    }
    // An earlier boot is no proof that the write file is in a layer.
    if !record.at_rest {
        return Ok(Some("the record is not at rest"));
    }
    if record.layers.iter().any(|layer| layer.key.is_none()) {
        return Ok(Some("a layer in the record has no key"));
    }
    let local = record
        .layers
        .iter()
        .filter_map(|layer| layer.local.as_ref());
    let mut named: Vec<&str> = local.map(|local| local.file.as_str()).collect();
    named.extend([&*record.write.data, &*record.write.index]);
    // The record crate's own files.
    named.extend([RECORD_FILE, PENDING_FILE, LOCK_FILE]);
    look_below(top, &named)
}

/// Why the tree under `top` stays for what is in it: something that is
/// mounted there, or a regular file that is not one of `named` in `top`
/// itself. No symlink is followed.
fn look_below(top: &File, named: &[&str]) -> io::Result<Option<&'static str>> {
    let mount = mount_of(top)?;
    let mut open = vec![(top.try_clone()?, named)];
    while let Some((at, named)) = open.pop() {
        let mut directory = Dir::openat(&at, ".", DIRECTORY, Mode::empty())?;
        for entry in directory.iter() {
            let entry = entry?;
            let name: &CStr = entry.file_name();
            if matches!(name.to_bytes(), b"." | b"..") {
                continue;
            }
            // A removal must not go into what is mounted here, also when
            // that holds no regular file.
            let here = OFlag::O_PATH | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC;
            if mount_of(&File::from(openat(&at, name, here, Mode::empty())?))? != mount {
                return Ok(Some("something is mounted in the volume's tree"));
            }
            let kind = fstatat(&at, name, AtFlags::AT_SYMLINK_NOFOLLOW)?.st_mode;
            match SFlag::from_bits_truncate(kind) & SFlag::S_IFMT {
                SFlag::S_IFDIR => {
                    let below = openat(&at, name, DIRECTORY, Mode::empty())?;
                    open.push((File::from(below), &[]));
                }
                SFlag::S_IFREG if !named.iter().any(|n| n.as_bytes() == name.to_bytes()) => {
                    return Ok(Some("the tree holds a file that the record does not name"));
                }
                _ => {}
            }
        }
    }
    Ok(None)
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

/// Removes one entry of the tree under `top`: a file, a symlink as itself,
/// or an empty directory. In a directory that is not empty it goes down and
/// removes one entry there. `false` means that `top` holds nothing but the
/// record and the lock file.
fn remove_one(top: &File) -> io::Result<bool> {
    let mut at = top.try_clone()?;
    let mut keep: &[&str] = &[RECORD_FILE, LOCK_FILE];
    loop {
        let mut directory = Dir::openat(&at, ".", DIRECTORY, Mode::empty())?;
        let mut found = None;
        for entry in directory.iter() {
            let entry = entry?;
            let name: &CStr = entry.file_name();
            let kept = |kept: &&str| kept.as_bytes() == name.to_bytes();
            if !matches!(name.to_bytes(), b"." | b"..") && !keep.iter().any(kept) {
                found = Some(name.to_owned());
                break;
            }
        }
        let Some(name) = found else {
            return Ok(false);
        };
        let name = name.as_c_str();
        match unlinkat(&at, name, UnlinkatFlags::NoRemoveDir) {
            Ok(()) => return Ok(true),
            Err(Errno::EISDIR) => {}
            Err(errno) => return Err(errno.into()),
        }
        match unlinkat(&at, name, UnlinkatFlags::RemoveDir) {
            Ok(()) => return Ok(true),
            Err(Errno::ENOTEMPTY) => {}
            Err(errno) => return Err(errno.into()),
        }
        at = File::from(openat(&at, name, DIRECTORY, Mode::empty())?);
        keep = &[];
    }
}

#[cfg(test)]
mod tests;
