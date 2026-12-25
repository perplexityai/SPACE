//! The points of a drive: clones of the drive's file, kept beside it.
//!
//! A point holds the drive's file as it was when the point was taken. The
//! caller takes a point when it saves a guest, and puts the point back to
//! take the drive back to that save. A point is a clone: it shares the
//! blocks of the file until one of the two is written. No call here copies
//! a byte. On a file system that cannot clone, a take and a put back fail,
//! with the error of the file system, and leave no file behind.
//!
//! The point `<name>` is the file `point-<name>~<identity>.img` in the
//! drive's directory. A name is the caller's: 1 to [`POINT_NAME_MAX_BYTES`]
//! bytes, of ASCII letters, digits, `-`, `_` and `.` only, and not `.` or
//! `..`. The limit is 212 bytes because a file name holds 255 bytes. Every
//! call that is given a longer name refuses it with
//! [`DriveError::PointNameTooLong`], and another name that no point has
//! with [`DriveError::Unsafe`], before it touches the host. No name is cut
//! or changed. A caller that joins two names into one keeps the whole
//! within the limit. The names that the sandbox manager makes today are
//! far under it: 25 bytes for a checkpoint with memory
//! (`f-manual-<time>`), and 64 bytes for its longest snapshot name.
//!
//! A name can be used again after its point is dropped, so a name alone
//! does not say which point a caller means. Each take gives its point an
//! identity: one text, which the caller keeps and hands back as it is. It
//! is 128 random bits from the OS, so two takes do not get the same one
//! but by a chance too small to count. It is in the file name, so it is
//! durable with the point, and both appear in one step. A put back and a
//! drop are given the identity, and refuse a name whose point has another
//! one with [`DriveError::OtherPoint`].
//!
//! A clone is made at [`POINT_TEMPORARY_NAME`] and synced there. Then it
//! takes its name, and the directory is synced. So the name of a point, and
//! the name of the drive's file after a put back, lead to a whole clone
//! that is durable. The temporary name is one for all: the caller holds
//! the drive's lock.
//!
//! A take and a put back each raise the drive's save counter by one. The
//! take returns the number from before its raise: the point holds the file
//! of that number. The put back returns the number after its raise: the
//! file that it made has that number.
//!
//! The caller's duties:
//!
//! - Hold the drive's lock for each call here, as for `create`. Each call
//!   refuses a lock that is not the drive's or is not in its place.
//! - Take a point while no guest writes to the file.
//! - Let no guest run on the file while it puts a point back, and attach
//!   the file again from its path after that: the file is a new one.
//! - Keep the number and the identity that [`FileDrive::take_point`]
//!   returns with the save that the point belongs to.
//! - Write the number that [`FileDrive::put_point_back`] returns into its
//!   record of the save, durably, before it loads the save.
//! - Give the hypervisor's user access to the file again after a put back.
//!   The new file is made for the user of this process only.
//! - Drop the points of a drive before it retires the drive.
//!   [`FileDrive::retire`] refuses a drive that has one.

use std::fs::File;
use std::io::{self, Read as _};
use std::path::Path;

use nix::errno::Errno;
use nix::fcntl::{OFlag, openat, renameat};
use nix::sys::stat::Mode;
#[cfg(target_os = "linux")]
use nix::sys::statfs::{BTRFS_SUPER_MAGIC, fstatfs};
use pplx_space_nofollow_fs::contained_copy::require_single_link_regular_file;
use rustix::fs::Dir;
#[cfg(target_os = "linux")]
use rustix::fs::{IFlags, ioctl_getflags, ioctl_setflags};

use super::counter::write_counter;
use super::{
    DISK_FILE_NAME, DriveLock, FileDrive, NAME_MAX_BYTES, open_error, remove_name, sync_directory,
    sync_file, walk_error,
};
use crate::DriveError;

/// The name a clone has until it takes the name of a point or of the
/// drive's file. No point has it: the file name of a point starts with
/// `point-`. It is the backend's, as those names are. Each take and each
/// put back first removes a file that an earlier call left at it, and a
/// `retire` and a `discard` remove it with the drive.
pub const POINT_TEMPORARY_NAME: &str = "point.new";

/// What the file name of a point starts with.
const POINT_FILE_PREFIX: &str = "point-";

/// What the file name of a point ends with.
const POINT_FILE_SUFFIX: &str = ".img";

/// What parts the name from the identity in the file name of a point. No
/// name of a point holds it.
const IDENTITY_SEPARATOR: char = '~';

/// The length of an identity: 128 bits as hexadecimal digits.
const IDENTITY_DIGITS: usize = 32;

/// The longest name of a point, in bytes: 212. The file name of such a
/// point is as long as the file systems in use take.
pub const POINT_NAME_MAX_BYTES: usize = NAME_MAX_BYTES
    - POINT_FILE_PREFIX.len()
    - IDENTITY_SEPARATOR.len_utf8()
    - IDENTITY_DIGITS
    - POINT_FILE_SUFFIX.len();

/// A point as [`FileDrive::points`] lists it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Point {
    pub name: String,
    /// What [`FileDrive::take_point`] returned for this point. `None` for
    /// a file `point-<name>.img`, which is not the drive's own point: no
    /// call can put it back or drop it.
    pub identity: Option<String>,
}

impl FileDrive {
    /// Takes the point `name`: a clone of the drive's file as it is now.
    /// It raises the drive's save counter by one and returns the number
    /// from before the raise and the new point's identity, once the point
    /// and the raise are durable.
    ///
    /// The steps, in this order, each durable before the next:
    ///
    /// 1. The save counter is read. Nothing is written yet.
    /// 2. The clone is made at [`POINT_TEMPORARY_NAME`], where a file that
    ///    an earlier call left is removed first, and synced. It takes the
    ///    point's name, and the directory is synced.
    /// 3. The save counter is raised by one, as
    ///    [`FileDrive::raise_save_counter`] raises it.
    ///
    /// The point holds the file of the number that the call returns. The
    /// file that a guest runs on after the call has the next number, so
    /// the save of that number is not loaded on it. The drive's file is
    /// not changed.
    ///
    /// `lock` is the drive's lock, held by the caller: see
    /// [`FileDrive::lock`].
    ///
    /// A name that has a point, of any identity, is refused, and that
    /// point stays as it is: nothing here can tell whether it holds what
    /// the file holds now.
    ///
    /// A take that fails or is cut short answers no identity, and can have
    /// left a point. Before the caller repeats it, it lists the points and
    /// drops the one under the name only when no record of the caller
    /// holds its identity. It does so under a lock of its own that keeps
    /// its other operations on the sandbox out, from before the list until
    /// after the drop.
    ///
    /// Fails, with nothing changed and nothing raised:
    ///
    /// - with [`DriveError::PointNameTooLong`] when `name` is too long;
    /// - with [`DriveError::Unsafe`] when `name` is not the name of a
    ///   point, when a symbolic link is on the way, or when the drive's
    ///   file is not a regular file with one name;
    /// - with [`DriveError::Missing`] when the root, the drive's
    ///   directory, its file or its counter is absent or the drive is
    ///   retired;
    /// - with [`DriveError::Io`] when `lock` is not this drive's, and of
    ///   the kind `AlreadyExists` when the name has a point;
    /// - with [`DriveError::Io`], with the error of the OS, when the OS
    ///   gives no bits for the identity;
    /// - as [`FileDrive::raise_save_counter`] does for a counter that
    ///   cannot be read or is at the last number.
    ///
    /// Fails with [`DriveError::Io`] when a step fails:
    ///
    /// - The clone, on a file system that cannot clone, its sync or the
    ///   rename: no point is there and nothing is raised. The temporary
    ///   name is removed. A removal that fails is logged: what stays
    ///   there goes with the next take or put back, but for a directory.
    /// - The sync of the directory: the point is there and is not known
    ///   to be durable, and nothing is raised.
    /// - The raise: the point is there and is durable, and the counter is
    ///   the old number or the new one.
    ///
    /// After the last two a repeat is refused, since the name has a point:
    /// the caller drops the point, as above, and takes it again.
    pub fn take_point(
        &self,
        lock: &mut DriveLock,
        name: &str,
    ) -> Result<(u64, String), DriveError> {
        require_point_name(name)?;
        let directory = self.directory_under(lock)?;
        let file = self.open_in(&directory, DISK_FILE_NAME)?;
        let saved = self.read_counter(&directory)?;
        let next = saved.checked_add(1).ok_or_else(last_number)?;
        if !identities_of(&directory, name)?.is_empty() {
            return Err(DriveError::Io(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "the name has a point",
            )));
        }
        let identity = new_identity().map_err(DriveError::Io)?;
        let point = point_file_name(name, &identity);
        put_clone(&self.directory, &directory, &file, &point)?;
        write_counter(&directory, next)?;
        Ok((saved, identity))
    }

    /// Puts the point `name` of `identity` back: the drive's file is then
    /// a new clone of the point. It raises the drive's save counter by one and returns
    /// the new number once the file is durable. The point stays, and can
    /// be put back again.
    ///
    /// The steps, in this order, each durable before the next:
    ///
    /// 1. The save counter is raised by one.
    /// 2. A clone of the point is made at [`POINT_TEMPORARY_NAME`], where
    ///    a file that an earlier call left is removed first, and synced.
    ///    It takes the name of the drive's file, and the directory is
    ///    synced.
    /// 3. The caller writes the number that the call returns into its
    ///    record of the save. The call itself does not.
    ///
    /// The raise is first, so a call that stops after it leaves the old
    /// file under a number that no save holds, and no save is loaded on
    /// it. A call that fails or is cut short is repeated: the repeat does
    /// every step again and returns a higher number.
    ///
    /// The file is a new one after this call. The handle lets go of the
    /// file that `prepare` pinned before the first step, so no descriptor
    /// from before the call is used after it: `pinned` answers
    /// [`DriveError::NotPrepared`] until the next `prepare`, which pins
    /// the new file. Another handle that pinned the old file gets
    /// [`DriveError::Replaced`] from `check`.
    ///
    /// The new file is made for the user of this process only, as `create`
    /// makes the drive's file. Access that the caller gave to the old file
    /// is gone with it: the caller gives the hypervisor's user access to
    /// the new file again.
    ///
    /// `lock` is the drive's lock, held by the caller: see
    /// [`FileDrive::lock`].
    ///
    /// Fails, with nothing changed and the pin kept:
    ///
    /// - with [`DriveError::Unsafe`] when `name` is not the name of a
    ///   point, when `identity` is empty, when a symbolic link is on the
    ///   way, or when the drive's file or the point is not a regular file
    ///   with one name;
    /// - with [`DriveError::OtherPoint`] when the name has a point of
    ///   another identity, and with [`DriveError::PointNameTooLong`] when
    ///   `name` is too long;
    /// - with [`DriveError::Io`] before it touches the host when the drive
    ///   was named read-only, and when `lock` is not this drive's;
    /// - with [`DriveError::Missing`] when the root, the drive's
    ///   directory, its file, its counter or the point is absent, or the
    ///   drive is retired;
    /// - as [`FileDrive::raise_save_counter`] does for a counter that
    ///   cannot be read or is at the last number.
    ///
    /// Fails with [`DriveError::Io`] when a step fails: the write of the
    /// counter, the clone, on a file system that cannot clone, a sync or
    /// the rename. The counter is then the old number or the new one, and
    /// the file is the old one. The temporary name is removed, and a
    /// removal that fails is logged: a file that stays there goes with
    /// the next take or put back. A directory at that name stops the call
    /// and stays. When the
    /// last sync fails, the file is the new one and is not known to be
    /// durable. In each case the handle has no pin.
    pub fn put_point_back(
        &mut self,
        lock: &mut DriveLock,
        name: &str,
        identity: &str,
    ) -> Result<u64, DriveError> {
        require_point(name, identity)?;
        self.refuse_read_only()?;
        let directory = self.directory_under(lock)?;
        drop(self.open_in(&directory, DISK_FILE_NAME)?);
        if !holds_point(&directory, name, identity)? {
            return Err(DriveError::Missing);
        }
        let point = self.open_in(&directory, &point_file_name(name, identity))?;
        let before = self.read_counter(&directory)?;
        let raised = before.checked_add(1).ok_or_else(last_number)?;
        // The file that it pinned is not the drive's file after the
        // rename. Before the first step, so that a call that stops part
        // of the way leaves no pin either.
        self.pin = None;
        write_counter(&directory, raised)?;
        put_clone(&self.directory, &directory, &point, DISK_FILE_NAME)?;
        Ok(raised)
    }

    /// Removes the point `name` of `identity` and returns once that is
    /// durable. The drive's file, its counter and its other points are not
    /// touched. A name whose point has another identity is refused with
    /// [`DriveError::OtherPoint`], and that point stays: the one that the
    /// caller means is not there. The directory is synced before that
    /// answer, since a drop before this one can have removed the caller's
    /// point and stopped before its sync. So the answer says that the
    /// removal is durable, and a sync that fails is the answer in its
    /// place.
    ///
    /// A caller drops an identity that it got from
    /// [`FileDrive::points`], not from its own records, only as
    /// [`FileDrive::take_point`] tells for a take with no answer, or at the
    /// end of the sandbox: then it lists the points and drops each, under
    /// its own lock that keeps every other operation on the sandbox out.
    ///
    /// A point that is not there is no failure: the call passes, and syncs
    /// the directory then too, since a call before it can have removed the
    /// point and stopped before its sync. It passes as well, and touches
    /// nothing, when the drive's directory is absent or the drive is
    /// retired: no point is there.
    ///
    /// `lock` is the drive's lock, held by the caller: see
    /// [`FileDrive::lock`].
    ///
    /// Fails with [`DriveError::Unsafe`] when `name` is not the name of a
    /// point, `identity` is empty or a symbolic link is on the way, with
    /// [`DriveError::Missing`]
    /// when the root is absent, with [`DriveError::PointNameTooLong`] when
    /// `name` is too long, and with [`DriveError::Io`] when `lock` is
    /// not this drive's, a sync of the directory fails or a directory is
    /// at the point's file name, which stays.
    pub fn drop_point(
        &self,
        lock: &mut DriveLock,
        name: &str,
        identity: &str,
    ) -> Result<(), DriveError> {
        require_point(name, identity)?;
        let directory = match self.directory_under(lock) {
            // No drive, so no point, when there is a root.
            Err(DriveError::Missing) => {
                return File::open(&self.root).map(drop).map_err(open_error);
            }
            directory => directory?,
        };
        let held = holds_point(&directory, name, identity);
        if matches!(held, Ok(true)) {
            remove_name(&directory, &point_file_name(name, identity))?;
        }
        if matches!(held, Ok(_) | Err(DriveError::OtherPoint)) {
            sync_directory(&directory).map_err(DriveError::Io)?;
        }
        held.map(drop)
    }

    /// Lists the drive's points, each with its identity, in the order of
    /// their names. A name has one point, but for a file that was put
    /// there by another hand: then each is listed. A file
    /// `point-<name>.img` is listed with no identity, as not the drive's
    /// own: it is not put back or removed by a drop, and `retire` and
    /// `discard` refuse the drive that holds it, as for any name they are
    /// not told.
    ///
    /// A name is on the list when the drive's directory holds the file
    /// name of that point. The drive's file, its counter, the temporary
    /// names and the names that the caller keeps there are never on it,
    /// and neither is a file name that starts and ends as a point's does
    /// and holds what is not the name of a point.
    ///
    /// `lock` is the drive's lock, held by the caller: see
    /// [`FileDrive::lock`]. Under it no take, put back or drop runs, so
    /// each name on the list leads to a whole point.
    ///
    /// Fails with [`DriveError::Missing`] when the root or the drive's
    /// directory is absent or the drive is retired, with
    /// [`DriveError::Unsafe`] when a symbolic link is on the way, and with
    /// [`DriveError::Io`] when `lock` is not this drive's.
    pub fn points(&self, lock: &mut DriveLock) -> Result<Vec<Point>, DriveError> {
        read_points(&self.directory_under(lock)?)
    }

    /// The start of a call on points. Refuses a lock that is not this
    /// drive's or is not in its place, and a retired drive, and opens the
    /// drive's directory with the walk from the root.
    fn directory_under(&self, lock: &DriveLock) -> Result<File, DriveError> {
        self.require_lock(lock)?;
        self.refuse_retired()?;
        self.open_directory()
    }

    /// Opens `name` in `directory`, the drive's directory, to read it: the
    /// drive's file or a point. From the directory's descriptor, so that
    /// the file is in the directory that the call works in. Refuses what
    /// is not a regular file with one name.
    fn open_in(&self, directory: &File, name: &str) -> Result<File, DriveError> {
        // With no wait for the other end of a pipe.
        let flags = OFlag::O_RDONLY | OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK | OFlag::O_CLOEXEC;
        let file = openat(directory, name, flags, Mode::empty())
            .map(File::from)
            .map_err(|errno| match errno {
                // The name is a symbolic link.
                Errno::ELOOP => DriveError::Unsafe,
                errno => open_error(errno.into()),
            })?;
        let path = self.directory.join(name);
        let checked = require_single_link_regular_file(&self.root, &path, &file);
        checked.map_err(walk_error)?;
        Ok(file)
    }
}

/// Whether `name` is a name that a point can have.
fn is_point_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= POINT_NAME_MAX_BYTES
        && name != "."
        && name != ".."
        && name.bytes().all(is_point_name_byte)
}

fn is_point_name_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.')
}

/// Refuses a name that no point has.
fn require_point_name(name: &str) -> Result<(), DriveError> {
    if name.len() > POINT_NAME_MAX_BYTES {
        return Err(DriveError::PointNameTooLong(name.len()));
    }
    if !is_point_name(name) {
        return Err(DriveError::Unsafe);
    }
    Ok(())
}

/// Refuses a name that no point has, and no identity.
fn require_point(name: &str, identity: &str) -> Result<(), DriveError> {
    require_point_name(name)?;
    if identity.is_empty() {
        return Err(DriveError::Unsafe);
    }
    Ok(())
}

/// A new identity: 128 bits from the OS, as hexadecimal digits.
fn new_identity() -> io::Result<String> {
    #[cfg(test)]
    {
        if FAIL_NEXT_IDENTITY.take() {
            return Err(io::Error::other("no bits for the identity"));
        }
    }
    let mut bits = [0; 16];
    File::open("/dev/urandom")?.read_exact(&mut bits)?;
    Ok(format!("{:032x}", u128::from_ne_bytes(bits)))
}

/// The file name of the point `name` of `identity`.
fn point_file_name(name: &str, identity: &str) -> String {
    format!("{POINT_FILE_PREFIX}{name}{IDENTITY_SEPARATOR}{identity}{POINT_FILE_SUFFIX}")
}

/// The point, the drive's own or not, that has the file name `file_name`.
/// `None` for every other name in a drive's directory.
fn point_of(file_name: &str) -> Option<Point> {
    let stem = file_name
        .strip_prefix(POINT_FILE_PREFIX)?
        .strip_suffix(POINT_FILE_SUFFIX)?;
    let (name, identity) = match stem.split_once(IDENTITY_SEPARATOR) {
        Some((name, identity)) => (name, Some(identity)),
        None => (stem, None),
    };
    let well_formed = identity.is_none_or(|identity| {
        identity.len() == IDENTITY_DIGITS && identity.bytes().all(|byte| byte.is_ascii_hexdigit())
    });
    (is_point_name(name) && well_formed).then(|| Point {
        name: name.to_owned(),
        identity: identity.map(str::to_owned),
    })
}

/// The points in `directory`, in the order of their names, whatever is at
/// each file name.
fn read_points(directory: &File) -> Result<Vec<Point>, DriveError> {
    let mut points = Vec::new();
    let entries = Dir::read_from(directory).map_err(|errno| DriveError::Io(errno.into()))?;
    for entry in entries {
        let entry = entry.map_err(|errno| DriveError::Io(errno.into()))?;
        if let Some(point) = entry.file_name().to_str().ok().and_then(point_of) {
            points.push(point);
        }
    }
    points.sort_by(|one, other| (&one.name, &one.identity).cmp(&(&other.name, &other.identity)));
    Ok(points)
}

/// The identities of the points `name` in `directory`: one or none, but
/// for a file that another hand put there.
fn identities_of(directory: &File, name: &str) -> Result<Vec<String>, DriveError> {
    let points = read_points(directory)?.into_iter();
    let of_the_name = points.filter(|point| point.name == name);
    Ok(of_the_name.filter_map(|point| point.identity).collect())
}

/// Whether `directory` holds the point `name` of `identity`. A name whose
/// points all have another identity is refused.
fn holds_point(directory: &File, name: &str, identity: &str) -> Result<bool, DriveError> {
    let identities = identities_of(directory, name)?;
    if identities.iter().any(|held| held == identity) {
        return Ok(true);
    }
    if identities.is_empty() {
        Ok(false)
    } else {
        Err(DriveError::OtherPoint)
    }
}

/// What a raise answers for a counter that has no next number.
fn last_number() -> DriveError {
    DriveError::Io(io::Error::other("the save counter is at its last number"))
}

/// Puts a clone of `source` at `name` in `directory`, in the place of
/// what is there, and returns once it is durable.
///
/// The clone is made at [`POINT_TEMPORARY_NAME`] (0600), after a file that
/// an earlier call left there is removed. It is synced before it takes
/// `name`, and `directory` is synced after. When a step before that last
/// sync fails, `name` is as it was and the temporary name is removed; a
/// removal that fails is logged with `drive`, the path of the drive's
/// directory. The caller holds the drive's lock: the temporary name is one
/// for all.
fn put_clone(drive: &Path, directory: &File, source: &File, name: &str) -> Result<(), DriveError> {
    remove_name(directory, POINT_TEMPORARY_NAME)?;
    let flags =
        OFlag::O_WRONLY | OFlag::O_CREAT | OFlag::O_EXCL | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC;
    let mode = Mode::S_IRUSR | Mode::S_IWUSR;
    let clone = openat(directory, POINT_TEMPORARY_NAME, flags, mode)
        .map(File::from)
        .map_err(|errno| DriveError::Io(errno.into()))?;
    let placed = fill_and_name(directory, source, &clone, name);
    if placed.is_err() {
        // The failure of the step is the answer, and not that of this
        // removal, which is logged: a file that stays goes with the next
        // take or put back.
        if let Err(error) = remove_name(directory, POINT_TEMPORARY_NAME) {
            tracing::warn!(
                drive = %drive.display(),
                error = ?error,
                "failed to remove the temporary file of a clone"
            );
        }
    }
    placed?;
    sync_directory(directory).map_err(DriveError::Io)
}

/// Makes `clone`, the empty file at [`POINT_TEMPORARY_NAME`] in
/// `directory`, a clone of `source`, syncs it and gives it `name`. The
/// file before the name: a name that is there leads to a whole clone.
fn fill_and_name(
    directory: &File,
    source: &File,
    clone: &File,
    name: &str,
) -> Result<(), DriveError> {
    clone_file(source, clone).map_err(DriveError::Io)?;
    sync_file(clone).map_err(DriveError::Io)?;
    renameat(directory, POINT_TEMPORARY_NAME, directory, name)
        .map_err(|errno| DriveError::Io(errno.into()))
}

/// What stands in for the clone in a test.
#[cfg(test)]
pub(super) type CloneInATest = fn(&File, &File) -> io::Result<()>;

#[cfg(test)]
thread_local! {
    /// Set by a test: the next identity is not made, as when the OS gives
    /// no bits.
    pub(super) static FAIL_NEXT_IDENTITY: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    /// Set by a test: what [`clone_file`] runs on this thread in the place
    /// of the clone, with the file to clone and the empty file. A test
    /// refuses the clone with it, as a file system that cannot clone does,
    /// or fills the file in its own way, so that the steps around the
    /// clone are tested on a file system that cannot clone.
    pub(super) static CLONE_IN_A_TEST: std::cell::Cell<Option<CloneInATest>> =
        const { std::cell::Cell::new(None) };
}

/// Makes `clone`, an empty file, a clone of `source`: the two share their
/// blocks from then on, and no byte is copied. Every failure is the
/// answer, and nothing is tried in its place. A file system that cannot
/// clone fails here, with an error of its own choice.
fn clone_file(source: &File, clone: &File) -> io::Result<()> {
    #[cfg(test)]
    {
        if let Some(stand_in) = CLONE_IN_A_TEST.get() {
            return stand_in(source, clone);
        }
    }
    // A file is cloned only into a file of the same kind: copied on
    // write, or not. The empty file has the kind that its directory gave
    // it, so it is first given the kind of the source, in both ways.
    pplx_space_reflink::preserve_nocow(source, clone)?;
    #[cfg(target_os = "linux")]
    copy_on_write_as_the_source(source, clone)?;
    share_blocks(source, clone)
}

/// Makes `clone`, an empty file, copied on write when `source` is: a
/// directory that gives new files the other kind would otherwise make each
/// clone of the source fail. Only on btrfs, where the two kinds are. On
/// another file system nothing is asked of the files.
#[cfg(target_os = "linux")]
fn copy_on_write_as_the_source(source: &File, clone: &File) -> io::Result<()> {
    if fstatfs(source)?.filesystem_type() != BTRFS_SUPER_MAGIC
        || fstatfs(clone)?.filesystem_type() != BTRFS_SUPER_MAGIC
    {
        return Ok(());
    }
    let Some(flags) = flags_for_the_clone(ioctl_getflags(source)?, ioctl_getflags(clone)?) else {
        return Ok(());
    };
    ioctl_setflags(clone, flags)?;
    if ioctl_getflags(clone)?.contains(IFlags::NOCOW) {
        return Err(io::Error::other("btrfs kept the nocow flag"));
    }
    Ok(())
}

/// The flags that the empty clone must get, from the flags of the source
/// and its own: its own without the no copy-on-write flag, when it has it
/// and the source has not. `None` when nothing is to do. A source that has
/// the flag is matched by `preserve_nocow`.
#[cfg(target_os = "linux")]
pub(super) fn flags_for_the_clone(source: IFlags, clone: IFlags) -> Option<IFlags> {
    (!source.contains(IFlags::NOCOW) && clone.contains(IFlags::NOCOW))
        .then(|| clone.difference(IFlags::NOCOW))
}

/// The clone itself: one call of the OS, which copies nothing.
#[cfg(target_os = "linux")]
fn share_blocks(source: &File, clone: &File) -> io::Result<()> {
    rustix::fs::ioctl_ficlone(clone, source).map_err(io::Error::from)
}

/// No clone is known here for another OS.
#[cfg(not(target_os = "linux"))]
fn share_blocks(_source: &File, _clone: &File) -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "a clone of a file needs Linux",
    ))
}
