//! The work of one fetch, on its own thread.

use std::collections::{HashMap, HashSet};
use std::fs::{self, File, OpenOptions, Permissions, TryLockError};
use std::future::Future;
use std::io::{self, Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError};
use std::thread;
use std::time::{Duration, SystemTime};

use nix::libc;
use nix::sys::statfs::{BTRFS_SUPER_MAGIC, FsType, statfs};
use nix::sys::statvfs::statvfs;
use pplx_space_disk_record::{
    Layer, MAX_NAME_BYTES, SIDE_FILE_PREFIX as SIDE, WriteFile, layer_file_name, may_name_file,
};
use sha2::{Digest, Sha256};
use tokio::time::Instant;
use uuid::Uuid;

use crate::mark::{self, Identity};
use crate::{
    Answer, Asked, Checked, Ended, FetchError, Fetched, LayerSource, Limits, Reason, SourceError,
    Stop,
};

/// Ends the name under which a file that is not taken is kept.
const WRONG: &str = ".wrong";
/// How often a side name is tried while another holds it for a moment.
const CLAIM_TRIES: u32 = 8;
/// The mode bit that lets the owner write.
const OWNER_WRITE: u32 = 0o200;
/// The sticky bit, which Linux ignores on a regular file. A file has it, with
/// the owner's write bit, only until it is marked. The file then also records
/// the mode that it is to have: the bit alone says nothing.
const WRITE_FOR_NOW: u32 = 0o1000;
/// The most bytes that are written between two looks at the stop flag.
const PIECE: usize = 1 << 20;
/// The most bytes that wait for a sync, so that no one sync is long.
const SYNC_EVERY: u64 = 32 << 20;
/// The first wait before a source that is not there is asked again. Each next
/// wait is twice as long, until new bytes come.
const AGAIN: Duration = Duration::from_millis(100);
/// The longest such wait.
const AGAIN_AT_MOST: Duration = Duration::from_secs(2);

/// The bytes that running fetches of this process are still to write, one
/// count for each key of [`count_key`]. They are not free for another fetch.
///
/// Each count has its own lock, which is held over the look at the disk: a
/// disk that hangs there holds back only the fetches of its own count.
/// The lock of the map is held only to get a count.
static PROMISED: LazyLock<Mutex<HashMap<CountKey, Arc<Mutex<u64>>>>> =
    LazyLock::new(Mutex::default);

/// What a count of [`PROMISED`] is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum CountKey {
    /// A file system that is not btrfs, by its device number.
    Device(u64),
    /// A btrfs file system, by its id. btrfs gives each subvolume a device
    /// number of its own while all of them share the free room.
    Btrfs(FsId),
}

/// The id of a btrfs file system.
type FsId = [u8; 16];

/// The key of the count for a folder with the device number `disk`, on a file
/// system of the type `kind`. `id` reads the id of a btrfs file system. A type
/// or an id that cannot be read is an error: a count under a guessed key could
/// promise the same room twice.
fn count_key(
    disk: u64,
    kind: io::Result<FsType>,
    id: impl FnOnce() -> io::Result<FsId>,
) -> io::Result<CountKey> {
    if kind? == BTRFS_SUPER_MAGIC {
        id().map(CountKey::Btrfs)
    } else {
        Ok(CountKey::Device(disk))
    }
}

/// The answer of `BTRFS_IOC_FS_INFO`, `struct btrfs_ioctl_fs_info_args`.
#[repr(C)]
struct BtrfsFsInfo {
    max_id: u64,
    num_devices: u64,
    fsid: FsId,
    rest: [u8; 992],
}

nix::ioctl_read!(btrfs_fs_info, 0x94, 31, BtrfsFsInfo);

/// The id of the btrfs file system of `folder`. The call needs no right
/// beyond opening the folder.
fn btrfs_id(folder: &Path) -> io::Result<FsId> {
    let folder = File::open(folder)?;
    let mut info = BtrfsFsInfo {
        max_id: 0,
        num_devices: 0,
        fsid: [0; 16],
        rest: [0; 992],
    };
    // SAFETY: the descriptor is open for the whole call, and `info` has the
    // size and layout that the request number says the kernel writes.
    unsafe { btrfs_fs_info(folder.as_raw_fd(), &raw mut info) }.map_err(io::Error::from)?;
    Ok(info.fsid)
}

/// The count under `key`.
fn count_of(key: CountKey) -> Arc<Mutex<u64>> {
    let mut counts = PROMISED.lock().unwrap_or_else(PoisonError::into_inner);
    Arc::clone(counts.entry(key).or_default())
}

fn lock(count: &Mutex<u64>) -> MutexGuard<'_, u64> {
    count.lock().unwrap_or_else(PoisonError::into_inner)
}

/// One fetch's part of a count in [`PROMISED`]. Its drop gives back what was
/// not written, also when the work ends by an error, a stop or a panic.
struct Promise {
    count: Arc<Mutex<u64>>,
    left: u64,
}

impl Promise {
    /// Promises `bytes` when they, the reserve and the other promises in the
    /// folder's count fit.
    fn take(folder: &Path, bytes: u64, reserve: u64) -> Result<Self, FetchError> {
        let disk = fs::metadata(folder)
            .map_err(|error| FetchError::Folder(error.kind()))?
            .dev();
        let kind = statfs(folder)
            .map(|found| found.filesystem_type())
            .map_err(io::Error::from);
        let key = count_key(disk, kind, || btrfs_id(folder))
            .map_err(|error| FetchError::Folder(error.kind()))?;
        Self::take_on(key, bytes, reserve, || {
            let room = statvfs(folder).map_err(io::Error::from)?;
            Ok(room.blocks_available().saturating_mul(room.fragment_size()))
        })
    }

    /// [`Self::take`], with the key of the count and `free` as the look at
    /// the disk.
    fn take_on(
        key: CountKey,
        bytes: u64,
        reserve: u64,
        free: impl FnOnce() -> io::Result<u64>,
    ) -> Result<Self, FetchError> {
        let count = count_of(key);
        // Held over the look at the disk: no two fetches take the same room.
        let mut promised = lock(&count);
        let others = *promised;
        let free = free().map_err(|error| FetchError::Folder(error.kind()))?;
        let need = bytes.saturating_add(reserve).saturating_add(others);
        if need > free {
            return Err(FetchError::NoRoom {
                need,
                promised: others,
                free,
            });
        }
        *promised = others.saturating_add(bytes);
        drop(promised);
        Ok(Self { count, left: bytes })
    }

    /// Bytes on the disk are no longer free, so they are no longer promised.
    /// Called after the write: between the two they count twice, never not
    /// at all.
    fn give_back(&mut self, bytes: u64) {
        let bytes = bytes.min(self.left);
        self.left = self.left.saturating_sub(bytes);
        let mut promised = lock(&self.count);
        *promised = promised.saturating_sub(bytes);
    }
}

impl Drop for Promise {
    fn drop(&mut self) {
        self.give_back(self.left);
    }
}

/// No limit of time is taken as longer: a longer one could leave the range of
/// the clock.
const LONGEST: Duration = Duration::from_secs(365 * 24 * 3600);

/// One layer's file.
struct Wanted<'a> {
    layer: &'a Layer,
    file: String,
    digests: Vec<&'a str>,
}

impl Wanted<'_> {
    fn error(&self, reason: Reason) -> FetchError {
        FetchError::Layer {
            layer: self.layer.id,
            file: self.file.clone(),
            reason,
        }
    }

    /// The record's own file on this host, not yet in the store.
    fn own_unstored(&self) -> bool {
        self.layer.local.is_some() && !self.layer.stored
    }

    fn fetched(&self, checked: Checked) -> Fetched {
        Fetched {
            layer: self.layer.id,
            file: self.file.clone(),
            digest: self.digests.first().map(|&digest| digest.to_owned()),
            checked,
        }
    }
}

pub(crate) fn run(
    ended: &Ended,
    asked: &Asked,
    source: &dyn LayerSource,
    limits: Limits,
) -> Answer {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| FetchError::Folder(error.kind()))?;
    let answer = runtime.block_on(async {
        let work = fetch_all(&ended.volume, asked, source, limits, &ended.stop);
        tokio::select! {
            biased;
            () = ended.stop.notify.notified() => Err(FetchError::Stopped),
            answer = work => answer,
        }
    });
    // The end of the thread waits for no blocking task of the source.
    runtime.shutdown_background();
    answer
}

/// All names are checked before any file is read or written. Returns also
/// every name that the list and the write file hold, in lower case.
fn wanted<'a>(
    layers: &'a [Layer],
    write: &WriteFile,
) -> Result<(Vec<Wanted<'a>>, HashSet<String>), FetchError> {
    let (mut names, mut ids) = (HashSet::new(), HashSet::new());
    for name in [&write.data, &write.index] {
        if !name.is_ascii()
            || !may_name_file(name, None)
            || !names.insert(name.to_ascii_lowercase())
        {
            return Err(FetchError::Layer {
                layer: write.id,
                file: name.clone(),
                reason: Reason::BadName,
            });
        }
    }
    let mut wanted = Vec::new();
    for layer in layers {
        let local = layer.local.as_ref();
        let digests = [
            local.and_then(|local| local.digest.as_deref()),
            layer.object.as_ref().map(|object| object.sha256.as_str()),
        ];
        let one = Wanted {
            layer,
            file: local.map_or_else(|| layer_file_name(layer.id), |l| l.file.clone()),
            digests: digests.into_iter().flatten().collect(),
        };
        // Beyond ASCII, two spellings that a directory folds to one are not
        // told apart here.
        if !one.file.is_ascii() || !may_name_file(&one.file, Some(layer.id)) {
            return Err(one.error(Reason::BadName));
        }
        if !names.insert(one.file.to_ascii_lowercase()) || !ids.insert(layer.id) {
            return Err(one.error(Reason::NameTwice));
        }
        wanted.push(one);
    }
    Ok((wanted, names))
}

async fn fetch_all(
    volume: &str,
    asked: &Asked,
    source: &dyn LayerSource,
    limits: Limits,
    stop: &Stop,
) -> Answer {
    let end = Instant::now() + limits.total.min(LONGEST);
    let (wanted, names) = wanted(&asked.layers, &asked.write)?;
    let folder = asked.folder.as_path();
    sweep(folder, &names);

    let mut missing = Vec::new();
    let mut present = Vec::new();
    // A layer that is fetched is hashed by this call.
    let mut checked = vec![Checked::Digest; wanted.len()];
    for (one, checked) in wanted.iter().zip(&mut checked) {
        // Without a digest a file is taken only when it is the host's own
        // sealed file, which nothing has a digest of before it is stored.
        if one.digests.is_empty() && !one.own_unstored() {
            return Err(one.error(Reason::NoDigest));
        }
        match fs::symlink_metadata(folder.join(&one.file)) {
            Ok(found) if !found.is_file() => return Err(one.error(Reason::NotRegular)),
            // With a digest the right bytes can be fetched and checked; the
            // wrong file is kept beside them.
            Ok(found) if found.len() != one.layer.size => {
                if one.digests.is_empty() {
                    return Err(one.error(Reason::WrongSize));
                }
                missing.push(one);
            }
            Ok(_) if one.digests.is_empty() => *checked = Checked::SizeOnly,
            Ok(_) => present.push((one, checked)),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                if one.digests.is_empty() {
                    return Err(one.error(Reason::NoDigest));
                }
                missing.push(one);
            }
            Err(error) => return Err(one.error(local(error))),
        }
    }
    // Read only when nothing above has refused the list.
    // These are bytes to check, not missing ones: they do not count for the
    // limit. Each file that is done keeps its mark, so a later call goes on.
    for (one, checked) in present {
        let path = folder.join(&one.file);
        let held = check_again(&path, one, limits.reserve_bytes, stop, end, &mut || ());
        match held.map_err(|reason| one.error(reason))? {
            Held::NoRoom(refused) => return Err(refused),
            Held::Marked => *checked = Checked::Marked,
            Held::Hashed => {}
            Held::Wrong => missing.push(one),
        }
    }

    let bytes = size_of(&missing);
    within(bytes, limits)?;
    if !missing.is_empty() {
        let mut promise = Promise::take(folder, bytes, limits.reserve_bytes)?;
        // A file that is there is kept by a hard link. Where the folder takes
        // none, say so before the long read.
        let there = |one: &&&Wanted<'_>| fs::symlink_metadata(folder.join(&one.file)).is_ok();
        if let Some(one) = missing.iter().find(there) {
            try_link(folder, one).map_err(|reason| one.error(reason))?;
        }
        for one in missing {
            fetch_one(
                volume,
                folder,
                &names,
                one,
                source,
                limits,
                end,
                stop,
                &mut promise,
            )
            .await
            .map_err(|reason| one.error(reason))?;
        }
    }
    // Before every answer of success: a call that was killed, or whose sync
    // failed, may have left a rename that is not on the disk.
    sync_folder(folder).map_err(|error| FetchError::Folder(error.kind()))?;
    Ok(wanted
        .iter()
        .zip(checked)
        .map(|(one, checked)| one.fetched(checked))
        .collect())
}

fn size_of(files: &[&Wanted<'_>]) -> u64 {
    files
        .iter()
        .fold(0u64, |sum, one| sum.saturating_add(one.layer.size))
}

fn within(bytes: u64, limits: Limits) -> Result<(), FetchError> {
    if bytes > limits.max_missing_bytes {
        return Err(FetchError::OverLimit {
            missing: bytes,
            limit: limits.max_missing_bytes,
        });
    }
    Ok(())
}

/// What a file that is there, of the right size, turned out to be.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Held {
    /// Its mark holds: not read.
    Marked,
    /// Hashed now and right. Where the file system takes a mark, a new file
    /// with these bytes has the name and the mark.
    Hashed,
    /// Hashed now, with other bytes than the digest.
    Wrong,
    /// Not written anew: no room for the new file. It stays as it was.
    NoRoom(FetchError),
}

/// [`check`], once more when the file changed under it. Another process that
/// hashes the same file replaces or marks it.
fn check_again(
    path: &Path,
    one: &Wanted<'_>,
    reserve: u64,
    stop: &Stop,
    end: Instant,
    each: &mut dyn FnMut(),
) -> Result<Held, Reason> {
    match check(path, one, reserve, stop, end, each) {
        Err(Reason::Changed) => check(path, one, reserve, stop, end, each),
        held => held,
    }
}

/// Hashes a file that carries no mark that holds. Such a file is never marked
/// itself: a sync of it that failed, in this process or one before, may have
/// left bytes that only memory holds, and a later sync of it can still answer
/// Ok. What is read is written to a new file, which is synced, given the name
/// and only then marked. A file that changes under the hash is left as it is.
/// `each` runs after each piece.
fn check(
    path: &Path,
    one: &Wanted<'_>,
    reserve: u64,
    stop: &Stop,
    end: Instant,
    each: &mut dyn FnMut(),
) -> Result<Held, Reason> {
    let mut file = open_there(path).map_err(local)?;
    let before = Identity::of(&file).map_err(local)?;
    if !before.regular {
        return Err(Reason::NotRegular);
    }
    if before.size != one.layer.size {
        return Err(Reason::Changed);
    }
    let mode = file.metadata().map_err(local)?.permissions().mode() & 0o7777;
    // A file that still has the write bit of an earlier call is written anew,
    // also with a mark that holds: it then gets the mode that it had.
    let had = mark::recorded_mode(&file)
        .filter(|&had| had & OWNER_WRITE == 0 && mode == had | OWNER_WRITE | WRITE_FOR_NOW);
    if had.is_none() && mark::holds(&file, &before, &one.digests) {
        return Ok(Held::Marked);
    }
    let folder = path.parent().ok_or(Reason::BadName)?;
    let side = claim(folder.join(format!("{SIDE}{}", one.layer.id)))?;
    // Without a mark the new file would be written again at every call, so
    // there the file is only hashed.
    let mut copy = takes_mark(&side.file).map_err(local)?.then_some(&side.file);
    // The room for this one file, before its first byte is written.
    let mut room = None;
    if copy.is_some() {
        match Promise::take(folder, one.layer.size, reserve) {
            Ok(promise) => room = Some(promise),
            Err(refused) => return Ok(Held::NoRoom(refused)),
        }
    }
    let mut digest = Sha256::new();
    let mut piece = vec![0; PIECE];
    let mut unsynced = 0u64;
    loop {
        if stop.stopped() || Instant::now() >= end {
            return Err(Reason::TimedOut);
        }
        let read = match file.read(&mut piece) {
            Ok(0) => break,
            Ok(read) => read,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(local(error)),
        };
        let bytes = piece.get(..read).unwrap_or_default();
        // Read and written here: a copy by the kernel may share the blocks of
        // the old file, also those that are not on the disk.
        if let Some(new) = copy.as_mut() {
            new.write_all(bytes).map_err(local)?;
            let length = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
            if let Some(promise) = room.as_mut() {
                promise.give_back(length);
            }
            unsynced = unsynced.saturating_add(length);
            if unsynced >= SYNC_EVERY {
                new.sync_data().map_err(local)?;
                unsynced = 0;
            }
        }
        digest.update(bytes);
        each();
    }
    let digest = hex::encode(digest.finalize());
    if Identity::of(&file).map_err(local)? != before || !same_file(path, &file) {
        return Err(Reason::Changed);
    }
    if one.digests.iter().any(|&wanted| wanted != digest) {
        return Ok(Held::Wrong);
    }
    if copy.is_none() {
        tracing::warn!(path = %path.display(), "no mark: the file is hashed again next time");
        return Ok(Held::Hashed);
    }
    // The mode goes to the disk with the bytes. A mode without the owner's
    // write bit takes no attribute, so that bit goes only after the mark.
    let wanted = had.unwrap_or(mode);
    let writable = if wanted & OWNER_WRITE == 0 {
        wanted | OWNER_WRITE | WRITE_FOR_NOW
    } else {
        wanted
    };
    side.file
        .set_permissions(Permissions::from_mode(writable))
        .map_err(local)?;
    if writable != wanted {
        mark::record_mode(&side.file, wanted).map_err(local)?;
    }
    let identity = Identity::of(&side.file).map_err(local)?;
    side.file.sync_all().map_err(local)?;
    if stop.stopped() {
        return Err(Reason::TimedOut);
    }
    give_name(&side.path, &side.file, path, folder)?;
    let last = (writable != wanted).then(|| Permissions::from_mode(wanted));
    mark(path, &side.file, &identity, &digest, last)?;
    Ok(Held::Hashed)
}

/// Whether the folder's file system takes a mark: tried on an empty side file.
/// Only "not supported" says that it does not. A full disk, an I/O error or a
/// read-only file system says nothing about that, and ends the call.
fn takes_mark(file: &File) -> io::Result<bool> {
    let tried = Identity::of(file).and_then(|identity| {
        mark::set(file, &identity, "")?;
        mark::remove(file)
    });
    match tried {
        Ok(()) => Ok(true),
        Err(error) if error.raw_os_error() == Some(libc::EOPNOTSUPP) => Ok(false),
        Err(error) => Err(error),
    }
}

/// Gives a synced side file the name, and puts the name on the disk.
fn give_name(side: &Path, written: &File, name: &Path, folder: &Path) -> Result<(), Reason> {
    // Only the file that was written here gets the name.
    if !same_file(side, written) {
        return Err(Reason::Busy);
    }
    fs::rename(side, name).map_err(local)?;
    sync_folder(folder).map_err(local)
}

/// Opens what is at a layer's name, never through a link.
fn open_there(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
}

/// Marks a file whose bytes and name are on the disk already, and puts the
/// mark there too. A failed sync of the mark ends the call. A file that takes
/// no mark is hashed again next time. `last` is a mode that is set after the
/// mark and synced with it.
fn mark(
    path: &Path,
    file: &File,
    identity: &Identity,
    digest: &str,
    last: Option<Permissions>,
) -> Result<(), Reason> {
    let set = mark::set(file, identity, digest);
    if let Err(error) = &set {
        tracing::warn!(path = %path.display(), %error, "no mark: the file is hashed again next time");
        if last.is_none() {
            return Ok(());
        }
    }
    let synced = last
        .map_or(Ok(()), |mode| file.set_permissions(mode))
        .and_then(|()| file.sync_all());
    if let Err(error) = synced {
        if set.is_ok() {
            take_mark_off(path, file);
        }
        return Err(local(error));
    }
    Ok(())
}

/// Takes a mark that was not synced off again. Where it cannot be removed, the
/// time of the last write is moved, which voids it. The file stays: it may be
/// the only copy of the layer.
fn take_mark_off(path: &Path, file: &File) {
    let removed = mark::remove(file);
    let Err(error) = removed else { return };
    if let Err(second) = file.set_modified(SystemTime::UNIX_EPOCH) {
        tracing::warn!(path = %path.display(), %error, %second, "a mark that was not synced stays");
    }
}

/// A side file that this fetch writes, locked for as long as it does. The
/// lock is how a fetch of this or another process knows that the file is in
/// use. It is removed when the work on it ends, also when the work is dropped
/// at a wait. After the rename there is nothing of this file under the name.
struct Side {
    path: PathBuf,
    file: File,
}

impl Drop for Side {
    fn drop(&mut self) {
        // The next fetch of this volume removes what stays.
        if same_file(&self.path, &self.file) {
            let _ = fs::remove_file(&self.path);
        }
    }
}

/// Whether `path` still names the file that is open as `file`.
fn same_file(path: &Path, file: &File) -> bool {
    match (fs::symlink_metadata(path), file.metadata()) {
        (Ok(there), Ok(open)) => (there.dev(), there.ino()) == (open.dev(), open.ino()),
        _ => false,
    }
}

/// Removes what a fetch that ended left at a side name. A file that a live
/// fetch holds locked stays, and the answer is [`Reason::Busy`].
fn clear(path: &Path) -> Result<(), Reason> {
    let found = match fs::symlink_metadata(path) {
        Ok(found) => found,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(local(error)),
    };
    // A link or the like is taken away itself and never followed.
    let held = if found.is_file() {
        let file = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path);
        let file = match file {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(local(error)),
        };
        match file.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => return Err(Reason::Busy),
            Err(TryLockError::Error(error)) => return Err(local(error)),
        }
        // The name was given to another file in between.
        if !same_file(path, &file) {
            return Ok(());
        }
        Some(file)
    } else {
        None
    };
    let removed = fs::remove_file(path);
    drop(held);
    match removed {
        Ok(()) => {
            tracing::info!(path = %path.display(), "removed a side file that a fetch left");
            Ok(())
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(local(error)),
    }
}

/// A new, empty, locked side file under `path`.
fn claim(path: PathBuf) -> Result<Side, Reason> {
    claim_with(path, File::try_lock)
}

fn claim_with(
    path: PathBuf,
    lock: impl Fn(&File) -> Result<(), TryLockError>,
) -> Result<Side, Reason> {
    let mut busy = Reason::Busy;
    for _ in 0..CLAIM_TRIES {
        match clear(&path) {
            Ok(()) => {}
            Err(Reason::Busy) => {
                thread::sleep(Duration::from_millis(5));
                continue;
            }
            Err(reason) => return Err(reason),
        }
        // Closed to others before the first byte: the bytes may be those of
        // a file that only its owner reads.
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path);
        let file = match file {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(local(error)),
        };
        match lock(&file) {
            // Another fetch may have removed the file before the lock.
            Ok(()) if same_file(&path, &file) => return Ok(Side { path, file }),
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => thread::sleep(Duration::from_millis(5)),
            Err(TryLockError::Error(error)) => {
                // The folder takes no lock: the empty file does not stay.
                if same_file(&path, &file) {
                    let _ = fs::remove_file(&path);
                }
                busy = local(error);
                break;
            }
        }
    }
    Err(busy)
}

/// Removes the side files that ended fetches left in the folder, also those of
/// layers that the list no longer has. Only a regular file whose name is
/// [`SIDE`] and a layer ID is one, and no name in `held` is. A failure is
/// logged and stops no fetch.
fn sweep(folder: &Path, held: &HashSet<String>) {
    let entries = match fs::read_dir(folder) {
        Ok(entries) => entries,
        Err(error) => {
            tracing::warn!(folder = %folder.display(), %error, "no look for side files");
            return;
        }
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let ours = name
            .to_str()
            .filter(|name| !held.contains(&name.to_ascii_lowercase()))
            .and_then(|name| name.strip_prefix(SIDE))
            .is_some_and(|id| Uuid::parse_str(id).is_ok_and(|uuid| uuid.to_string() == id));
        if !ours || !entry.file_type().is_ok_and(|kind| kind.is_file()) {
            continue;
        }
        match clear(&entry.path()) {
            Ok(()) | Err(Reason::Busy) => {}
            Err(reason) => {
                tracing::warn!(path = %entry.path().display(), %reason, "a side file stays");
            }
        }
    }
}

/// Gives the checked side file the layer's name. A file that is there and
/// carries no mark of these bytes gets a second name first, so nothing is
/// destroyed: a hard link never replaces a file.
fn place(
    side: &Path,
    written: &File,
    folder: &Path,
    names: &HashSet<String>,
    one: &Wanted<'_>,
) -> Result<(), Reason> {
    let name = folder.join(&one.file);
    match fs::symlink_metadata(&name) {
        Ok(found) if !found.is_file() => return Err(Reason::NotRegular),
        Ok(_) if !is_marked(&name, one) => keep(folder, names, &one.file)?,
        Ok(_) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(local(error)),
    }
    give_name(side, written, &name, folder)
}

fn is_marked(path: &Path, one: &Wanted<'_>) -> bool {
    open_there(path).is_ok_and(|file| {
        Identity::of(&file).is_ok_and(|identity| {
            identity.size == one.layer.size && mark::holds(&file, &identity, &one.digests)
        })
    })
}

/// Links the file under the first free `.wrong` name.
fn keep(folder: &Path, names: &HashSet<String>, file: &str) -> Result<(), Reason> {
    let name = folder.join(file);
    let there = File::open(&name).map_err(local)?;
    let mut next = 0u32;
    let kept = loop {
        let other = kept_name(file, next);
        next = next
            .checked_add(1)
            .ok_or(Reason::Io(io::ErrorKind::AlreadyExists))?;
        if names.contains(&other.to_ascii_lowercase()) {
            continue;
        }
        let kept = folder.join(&other);
        match link(&name, &kept) {
            Ok(()) => break kept,
            // A fetch that was killed, or failed, after this step made the
            // link. A stop does not cut in here.
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                if same_file(&kept, &there) {
                    break kept;
                }
            }
            Err(error) => return Err(local(error)),
        }
    };
    sync_folder(folder).map_err(local)?;
    tracing::warn!(
        file = %name.display(),
        kept = %kept.display(),
        "a layer file that is not taken is kept under another name"
    );
    Ok(())
}

/// The `next`th name to keep `file` under. A long name is cut so that the
/// whole stays within [`MAX_NAME_BYTES`].
fn kept_name(file: &str, next: u32) -> String {
    let end = match next {
        0 => WRONG.to_owned(),
        n => format!("{WRONG}-{n}"),
    };
    let mut cut = file.len().min(MAX_NAME_BYTES.saturating_sub(end.len()));
    while !file.is_char_boundary(cut) {
        cut = cut.saturating_sub(1);
    }
    format!("{}{end}", file.get(..cut).unwrap_or_default())
}

fn sync_folder(folder: &Path) -> io::Result<()> {
    File::open(folder)?.sync_all()?;
    Ok(())
}

fn link(from: &Path, to: &Path) -> io::Result<()> {
    fs::hard_link(from, to)
}

/// Links the file of `one` under its side name and takes that name away again.
fn try_link(folder: &Path, one: &Wanted<'_>) -> Result<(), Reason> {
    try_link_with(folder, one, &mut || ())
}

/// `between` runs between the look at the side name and its removal.
fn try_link_with(folder: &Path, one: &Wanted<'_>, between: &mut dyn FnMut()) -> Result<(), Reason> {
    let side = folder.join(format!("{SIDE}{}", one.layer.id));
    clear(&side)?;
    let name = folder.join(&one.file);
    let file = open_there(&name).map_err(local)?;
    // Held until the link is gone. Whoever takes a side name away locks the
    // file under it first, so none takes the link and puts its own file there.
    lock_there(&file)?;
    match link(&name, &side) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => return Err(Reason::Busy),
        Err(error) => return Err(local(error)),
    }
    if same_file(&side, &file) {
        between();
        fs::remove_file(&side).map_err(local)?;
    }
    Ok(())
}

/// Locks a file that is there. Another holds it for a moment at most, or a
/// fetch is writing it.
fn lock_there(file: &File) -> Result<(), Reason> {
    for _ in 0..CLAIM_TRIES {
        match file.try_lock() {
            Ok(()) => return Ok(()),
            Err(TryLockError::WouldBlock) => thread::sleep(Duration::from_millis(5)),
            Err(TryLockError::Error(error)) => return Err(local(error)),
        }
    }
    Err(Reason::Busy)
}

fn local(error: io::Error) -> Reason {
    Reason::Io(error.kind())
}

/// The limits of the wait for the next byte of one file.
struct Clock {
    progress: Duration,
    last: Instant,
    end: Instant,
}

impl Clock {
    /// The reason that the time is up, if it is.
    fn over(&self) -> Option<Reason> {
        let now = Instant::now();
        if now >= self.end {
            Some(Reason::TimedOut)
        } else if now.duration_since(self.last) >= self.progress {
            Some(Reason::NoProgress)
        } else {
            None
        }
    }

    async fn wait<T>(&self, work: impl Future<Output = T>) -> Result<T, Reason> {
        let quiet = self.last + self.progress;
        let (until, reason) = if self.end <= quiet {
            (self.end, Reason::TimedOut)
        } else {
            (quiet, Reason::NoProgress)
        };
        tokio::time::timeout_at(until, work)
            .await
            .map_err(|_| reason)
    }
}

#[expect(clippy::too_many_arguments, reason = "one call, each its own thing")]
async fn fetch_one(
    volume: &str,
    folder: &Path,
    names: &HashSet<String>,
    one: &Wanted<'_>,
    source: &dyn LayerSource,
    limits: Limits,
    end: Instant,
    stop: &Stop,
    promise: &mut Promise,
) -> Result<(), Reason> {
    // What a killed process left is removed, and never written through.
    let side = claim(folder.join(format!("{SIDE}{}", one.layer.id)))?;
    let mut file = &side.file;
    let size = one.layer.size;
    let mut digest = Sha256::new();
    let mut count = 0u64;
    let mut unsynced = 0u64;
    let mut stream = None;
    let mut pause = AGAIN;
    let mut clock = Clock {
        progress: limits.progress.min(LONGEST),
        last: Instant::now(),
        end,
    };
    loop {
        // A source that is always ready never lets a timer or the stop run.
        if stop.stopped() {
            return Err(Reason::TimedOut);
        }
        if let Some(reason) = clock.over() {
            return Err(reason);
        }
        let next = match stream.as_mut() {
            None => {
                let left = size.saturating_sub(count);
                let read = source.read(volume, one.layer, count, left);
                clock.wait(read).await?.map(|read| {
                    stream = Some(read);
                    Some(bytes::Bytes::new())
                })
            }
            Some(stream) => clock.wait(stream.next()).await?,
        };
        let chunk = match next {
            Ok(Some(chunk)) => chunk,
            Ok(None) => break,
            Err(SourceError::Failed) => return Err(Reason::Source),
            Err(SourceError::Unavailable) => {
                // The source is still working: only the limit of the whole
                // fetch ends this wait, and the time is not quiet time.
                stream = None;
                tokio::time::timeout_at(end, tokio::time::sleep(pause))
                    .await
                    .map_err(|_| Reason::TimedOut)?;
                pause = pause.saturating_mul(2).min(AGAIN_AT_MOST);
                clock.last = Instant::now();
                continue;
            }
        };
        if chunk.is_empty() {
            tokio::task::yield_now().await;
            continue;
        }
        let length = u64::try_from(chunk.len()).unwrap_or(u64::MAX);
        if length > size.saturating_sub(count) {
            return Err(Reason::LongStream);
        }
        for piece in chunk.chunks(PIECE) {
            if stop.stopped() || Instant::now() >= end {
                return Err(Reason::TimedOut);
            }
            file.write_all(piece).map_err(local)?;
            promise.give_back(u64::try_from(piece.len()).unwrap_or(u64::MAX));
            digest.update(piece);
            unsynced = unsynced.saturating_add(u64::try_from(piece.len()).unwrap_or(u64::MAX));
            if unsynced >= SYNC_EVERY {
                file.sync_data().map_err(local)?;
                unsynced = 0;
            }
        }
        count = count.saturating_add(length);
        clock.last = Instant::now();
        pause = AGAIN;
    }
    if count != size {
        return Err(Reason::ShortStream);
    }
    let digest = hex::encode(digest.finalize());
    if one.digests.iter().any(|&wanted| wanted != digest) {
        return Err(Reason::WrongDigest);
    }
    let identity = Identity::of(file).map_err(local)?;
    side.file.sync_all().map_err(local)?;
    if stop.stopped() {
        return Err(Reason::TimedOut);
    }
    place(&side.path, &side.file, folder, names, one)?;
    // Only now, when the bytes and the name are on the disk.
    let name = folder.join(&one.file);
    mark(&name, &side.file, &identity, &digest, None)
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc::{RecvTimeoutError, Sender, channel};
    use std::thread::JoinHandle;

    use nix::sys::statfs::EXT4_SUPER_MAGIC;

    use super::*;

    const LONG: Duration = Duration::from_secs(10);

    /// A take on `disk`, of a file system with 100 free bytes, whose look at
    /// the disk does not return until the sender is used.
    fn stalled(disk: u64, bytes: u64) -> (Sender<()>, JoinHandle<Result<Promise, FetchError>>) {
        let (looking, looks) = channel();
        let (release, released) = channel::<()>();
        let taking = thread::spawn(move || {
            Promise::take_on(CountKey::Device(disk), bytes, 0, || {
                let _ = looking.send(());
                let _ = released.recv();
                Ok(100)
            })
        });
        looks
            .recv_timeout(LONG)
            .expect("the look at the disk began");
        (release, taking)
    }

    #[test]
    fn a_disk_that_hangs_holds_back_no_fetch_of_another_disk() {
        // Device numbers that no file system of this process has.
        let (hung, other) = (u64::MAX, u64::MAX - 1);
        let mut held =
            Promise::take_on(CountKey::Device(other), 10, 0, || Ok(100)).expect("10 of 100 bytes");
        let (release, taking) = stalled(hung, 60);
        let (done, ended) = channel();
        let working = thread::spawn(move || {
            held.give_back(10);
            let taken = Promise::take_on(CountKey::Device(other), 100, 0, || Ok(100));
            let _ = done.send(taken.map(drop));
        });
        let ended = ended.recv_timeout(LONG);
        release.send(()).expect("the stalled take waits");
        working.join().expect("the other disk's thread");
        drop(taking.join().expect("the stalled thread"));
        assert_eq!(ended, Ok(Ok(())));
    }

    #[test]
    fn two_fetches_of_one_disk_do_not_take_the_same_room() {
        let disk = u64::MAX - 2;
        let (release, taking) = stalled(disk, 60);
        let (done, ended) = channel();
        let second = thread::spawn(move || {
            let taken = Promise::take_on(CountKey::Device(disk), 60, 0, || Ok(100));
            let _ = done.send(taken.map(drop));
        });
        // It waits for the first one's look and promise.
        let early = ended.recv_timeout(Duration::from_millis(200));
        assert_eq!(early, Err(RecvTimeoutError::Timeout));
        release.send(()).expect("the stalled take waits");
        let refused = FetchError::NoRoom {
            need: 120,
            promised: 60,
            free: 100,
        };
        assert_eq!(ended.recv_timeout(LONG), Ok(Err(refused)));
        second.join().expect("the second thread");
        drop(taking.join().expect("the first thread"));
    }

    #[test]
    fn btrfs_folders_of_two_device_numbers_share_one_count() {
        let btrfs = BTRFS_SUPER_MAGIC;
        let ext4 = EXT4_SUPER_MAGIC;
        // Device numbers and an id that no file system of this process has.
        let (one, two) = (u64::MAX - 10, u64::MAX - 11);
        let id = [0xa1; 16];
        let take = |disk, kind| {
            let key = count_key(disk, Ok(kind), || Ok(id)).expect("a key");
            Promise::take_on(key, 60, 0, || Ok(100))
        };
        let refused = Err(FetchError::NoRoom {
            need: 120,
            promised: 60,
            free: 100,
        });
        let first = take(one, btrfs).expect("60 of 100 bytes");
        assert_eq!(take(two, btrfs).map(drop), refused);
        // Another type keeps a count for each device number.
        let other = take(two, ext4).expect("its own count");
        assert_eq!(take(one, ext4).map(drop), Ok(()));
        drop((first, other));
    }

    #[test]
    fn two_btrfs_file_systems_keep_a_count_each() {
        let key = |id| count_key(7, Ok(BTRFS_SUPER_MAGIC), || Ok(id)).expect("a key");
        assert_ne!(key([1; 16]), key([2; 16]));
    }

    #[test]
    fn a_file_system_type_or_id_that_cannot_be_read_is_an_error() {
        let unread = || io::Error::from(io::ErrorKind::PermissionDenied);
        let kind = count_key(7, Err(unread()), || Ok([1; 16]));
        let id = count_key(7, Ok(BTRFS_SUPER_MAGIC), || Err(unread()));
        for found in [kind, id] {
            assert_eq!(
                found.map_err(|error| error.kind()),
                Err(io::ErrorKind::PermissionDenied)
            );
        }
    }
}
