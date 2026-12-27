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
//! the drive's lock. A put back whose pending mark is set keeps its clone
//! there until the rename.
//!
//! A take and a put back each raise the drive's save counter by one. The
//! take returns the number from before its raise: the point holds the file
//! of that number. The put back returns the number after its raise: the
//! file that it made has that number.
//!
//! A put back is the request of a name, an identity and `saved`, the
//! number of the save counter that the caller read before it. It replaces
//! the drive's file once, however often it is asked. Two extended
//! attributes of the drive's file say how far it is. A clone takes none
//! of them from its source.
//!
//! - The pending mark, `user.space.put_back_pending`: put on the file,
//!   and synced, before the raise. While it is there the put back is not
//!   finished, and [`DriveBackend::prepare`](crate::DriveBackend::prepare),
//!   `pinned`, `check`, [`FileDrive::take_point`],
//!   [`FileDrive::raise_save_counter`],
//!   [`FileDrive::check_save_counter`], a put back of another request and
//!   a drop of its point refuse with [`DriveError::PutBackPending`].
//!   Only the same request finishes it.
//!   [`FileDrive::pending_put_back`] tells which it is.
//! - The done mark, `user.space.put_back`: put on the clone, and synced
//!   with it, before the clone takes the file's name. So one rename takes
//!   the pending mark away and brings this one.
//!
//! The pending mark counts only on a drive that has a point of its own or
//! the clone at [`POINT_TEMPORARY_NAME`]. Without both, `prepare`,
//! `pinned`, `check` and the two counter calls answer as if it were not
//! there. A take still refuses it.
//!
//! The marks are trusted. Setting a user attribute takes write permission
//! on the file, checked on the file itself and not on how a descriptor was
//! opened. By the file's permissions alone, whoever can forge a mark can
//! also change the drive's data. A confinement that stops writes of data
//! and not of attributes, as Landlock does, does not stop a forged mark.
//!
//! A mark is `<saved> <identity> <name>`. Whoever can write the file can
//! set these attributes, so a mark of another form or length is refused
//! with [`DriveError::BadPutBackMark`] and never read as done. A file
//! system that keeps no user attributes holds no mark: there a put back
//! fails at its pending mark, with nothing changed, and every other call
//! is as it is on a drive that has no mark.
//!
//! A build from before the marks does not read them: it serves the file
//! and raises the counter while a put back is pending, and replaces the
//! file again on a repeat. So the first caller of these calls needs a
//! gate beside its rule for a rollback: no such build runs on the drives
//! of a host again, or, before one does, the caller repeats each recorded
//! put back that has had no success until it has one. That no pending
//! mark is there is not enough: the rename takes the mark away before the
//! sync of the directory has passed.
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
//! - Read the save counter and record it durably, with the name and the
//!   identity, before it calls [`FileDrive::put_point_back`] with them.
//!   Repeat a put back that gave no answer with the same three. A new
//!   number asks for another put back.
//! - Write the number that [`FileDrive::put_point_back`] returns into its
//!   record of the save, durably, before it loads the save.
//! - Keep for this process the right to read and write the drive's file
//!   when it gives the hypervisor's user access to it.
//! - Flush the drive, with success, before it takes a point with another
//!   handle than the one that the guest was attached with.
//! - Give the hypervisor's user access to the file again after a put back.
//!   The new file is made for the user of this process only.
//! - Drop the points of a drive before it retires the drive.
//!   [`FileDrive::retire`] refuses a drive that has one.

use std::fs::File;
use std::io::{self, Read as _};
use std::os::unix::fs::MetadataExt as _;
use std::path::Path;

use nix::errno::Errno;
use nix::fcntl::{OFlag, openat, renameat};
use nix::sys::stat::Mode;
#[cfg(target_os = "linux")]
use nix::sys::statfs::{BTRFS_SUPER_MAGIC, fstatfs};
use pplx_space_nofollow_fs::contained_copy::require_single_link_regular_file;
use rustix::fs::{AtFlags, Dir, FileType, statat};
#[cfg(target_os = "linux")]
use rustix::fs::{IFlags, ioctl_getflags, ioctl_setflags};

use super::counter::write_counter;
use super::{
    DISK_FILE_NAME, DriveLock, FileDrive, NAME_MAX_BYTES, Pin, open_error, remove_name,
    sync_directory, sync_file, walk_error,
};
use crate::DriveError;

/// The name a clone has until it takes the name of a point or of the
/// drive's file. No point has it: the file name of a point starts with
/// `point-`. It is the backend's, as those names are. Each take and each
/// put back first removes a file that an earlier call left at it, but for
/// the clone that a pending put back keeps for its repeat. A `retire` and a
/// `discard` remove it with the drive.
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

/// The attribute of a drive's file that says which put back made it.
pub(super) const DONE_ATTRIBUTE: &str = "user.space.put_back";

/// The attribute of a drive's file that says which put back is replacing
/// it.
pub(super) const PENDING_ATTRIBUTE: &str = "user.space.put_back_pending";

/// The longest mark: twenty digits, an identity, a name and two spaces.
const MARK_MAX_BYTES: usize = 20 + 1 + IDENTITY_DIGITS + 1 + POINT_NAME_MAX_BYTES;

/// A put back as it was asked for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PutBack {
    pub name: String,
    pub identity: String,
    /// The save counter from before the put back.
    pub saved: u64,
}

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
    /// A flush that failed is final, and a point must not hold what may be
    /// lost: with the pin of this handle marked so, the take fails. A
    /// caller that takes with another handle flushes the drive with
    /// success first.
    ///
    /// Fails, with nothing changed and nothing raised:
    ///
    /// - with [`DriveError::FlushFailed`] after a failed flush of this
    ///   handle's pin, until `release`;
    /// - with [`DriveError::PutBackPending`] while a put back is pending,
    ///   and with [`DriveError::BadPutBackMark`] for a bad pending mark;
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
        if self.pin.as_ref().is_some_and(|pin| pin.flush_failed) {
            return Err(DriveError::FlushFailed);
        }
        let directory = self.directory_under(lock)?;
        let file = self.open_in(&directory, DISK_FILE_NAME)?;
        refuse_pending(&file)?;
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
        prepare_clone(&self.directory, &directory, &file, None)?;
        let placed = place_clone(&directory, &point);
        if placed.is_err() {
            remove_temporary(&self.directory, &directory);
        }
        placed?;
        write_counter(&directory, next)?;
        Ok((saved, identity))
    }

    /// Puts the point `name` of `identity` back: the drive's file is then
    /// a new clone of the point, and the drive's save counter is
    /// `saved + 1`, which the call returns once both are durable. The
    /// point stays, and can be put back again, with a new `saved`.
    ///
    /// `saved` is the save counter that the caller read and recorded
    /// durably before the call. The same `name`, `identity` and `saved`
    /// are the same request: it replaces the file once. A caller that got
    /// no answer repeats it.
    ///
    /// What the call finds decides what it does:
    ///
    /// 1. The pending mark of this request: an earlier call was cut short.
    ///    It is finished, with the counter at `saved` or `saved + 1`.
    /// 2. The done mark of this request and the counter at `saved + 1`:
    ///    it is done. The directory is synced, since the earlier call can
    ///    have stopped before that, and `saved + 1` is returned. No byte,
    ///    mark or number changes, and the point need not be there. A pin
    ///    of another file than the drive's is let go.
    /// 3. No pending mark and the counter at `saved`: a new put back.
    ///
    /// The steps of 1 and 3, in this order:
    ///
    /// 1. A clone of the point is made at [`POINT_TEMPORARY_NAME`], where a
    ///    file that an earlier call left is removed first. It gets the done
    ///    mark and is synced, and the directory is synced. A full file
    ///    system or one that cannot clone stops the call here, with the
    ///    drive as it was. Under the pending mark of this request, a file
    ///    there with the done mark of the same name, identity and `saved`
    ///    is used as it is, and no clone is made.
    /// 2. The pending mark is put on the drive's file, and the file synced.
    /// 3. The save counter is written as `saved + 1`, durably.
    /// 4. The clone takes the name of the drive's file, and the directory
    ///    is synced.
    /// 5. The caller writes the number that the call returns into its
    ///    record of the save. The call itself does not.
    ///
    /// The handle lets go of the file that `prepare` pinned before the
    /// first step, so no descriptor from before the call is used after
    /// it: `pinned` answers [`DriveError::NotPrepared`] until the next
    /// `prepare`, which pins the new file. Another handle that pinned the
    /// old file gets [`DriveError::PutBackPending`] while the put back is
    /// pending, and [`DriveError::Replaced`] after it.
    ///
    /// The new file is made for the user of this process only, as `create`
    /// makes the drive's file. Access that the caller gave to the old file
    /// is gone with it: the caller gives the hypervisor's user access to
    /// the new file again.
    ///
    /// `lock` is the drive's lock, held by the caller: see
    /// [`FileDrive::lock`].
    ///
    /// Limits, which no call here lifts:
    ///
    /// - A pending put back ends only when it is finished: there is no
    ///   abort. When it cannot be, as with a full file system or a point
    ///   that another hand removed, the drive is not served. While its
    ///   point is there, the point cannot be dropped, so the drive cannot
    ///   be retired. When the point is gone, the drive can be retired.
    /// - Whoever can write the drive's file can set its marks. A pending
    ///   mark with a wrong number or for a point that is not there is
    ///   never finished. A bad done mark blocks every later put back, and a
    ///   bad pending mark blocks `prepare`, the takes, the raises and the
    ///   put backs.
    /// - This process must keep the right to write the drive's file after
    ///   it gives the hypervisor's user access to it. Without that right
    ///   the pending mark is refused, and nothing is changed.
    ///
    /// Fails, with nothing changed and the pin kept:
    ///
    /// - with [`DriveError::Unsafe`] when `name` is not the name of a
    ///   point, when `identity` is empty, when a symbolic link is on the
    ///   way, or when the drive's file or the point is not a regular file
    ///   with one name;
    /// - with [`DriveError::PutBackPending`] when another request is
    ///   pending;
    /// - with [`DriveError::BadPutBackMark`] for a bad mark;
    /// - with [`DriveError::Replaced`] when the counter is not one that
    ///   the three cases above name: a take, a raise or another put back
    ///   came after `saved` was read;
    /// - with [`DriveError::OtherPoint`] when the name has a point of
    ///   another identity, and with [`DriveError::PointNameTooLong`] when
    ///   `name` is too long;
    /// - with [`DriveError::Io`] before it touches the host when the drive
    ///   was named read-only, and when `lock` is not this drive's; when a
    ///   mark cannot be read; and when `saved` is the last number;
    /// - with [`DriveError::Missing`] when the root, the drive's
    ///   directory, its file, its counter or the point is absent, or the
    ///   drive is retired.
    ///
    /// Fails with [`DriveError::Io`] when a step fails, and the handle
    /// then has no pin. A clone that cannot be made, marked or synced, and
    /// a pending mark that the file system does not take, leave the drive
    /// as it was. After the pending mark, the put back is pending until
    /// the rename, with the old file and the counter at `saved` or
    /// `saved + 1`; a repeat finishes it. Once the pending mark is set, the
    /// clone stays at the temporary name through every failed step, and the
    /// repeat uses it. The repeat still writes the save counter, so it
    /// needs room on the file system for a small new file. A repeat that
    /// finds no such clone makes one, and if it cannot, the mark stays.
    /// Before the pending mark, a failed step removes the temporary name; a
    /// removal that fails is logged, and a file that stays there goes with
    /// the next take or put back. A directory at that name stops the call
    /// and stays. When the last sync fails, the file is the new one and is
    /// not known to be durable; a repeat syncs it.
    pub fn put_point_back(
        &mut self,
        lock: &mut DriveLock,
        name: &str,
        identity: &str,
        saved: u64,
    ) -> Result<u64, DriveError> {
        require_point(name, identity)?;
        self.refuse_read_only()?;
        let directory = self.directory_under(lock)?;
        let file = self.open_in(&directory, DISK_FILE_NAME)?;
        let raised = saved.checked_add(1).ok_or_else(last_number)?;
        let asked = PutBack {
            name: name.to_owned(),
            identity: identity.to_owned(),
            saved,
        };
        let pending = read_mark(&file, PENDING_ATTRIBUTE)?;
        match &pending {
            Some(pending) if *pending != asked => return Err(DriveError::PutBackPending),
            Some(_) => {}
            None if read_mark(&file, DONE_ATTRIBUTE)?.as_ref() == Some(&asked) => {
                if self.read_counter(&directory)? != raised {
                    return Err(DriveError::Replaced);
                }
                self.let_go_of_another_file(&file)?;
                sync_directory(&directory).map_err(DriveError::Io)?;
                return Ok(raised);
            }
            None => {}
        }
        let counter = self.read_counter(&directory)?;
        let cut_short = pending.is_some() && counter == raised;
        if counter != saved && !cut_short {
            return Err(DriveError::Replaced);
        }
        if !holds_point(&directory, name, identity)? {
            return Err(DriveError::Missing);
        }
        let point = self.open_in(&directory, &point_file_name(name, identity))?;
        // The file that it pinned is not the drive's file after the
        // rename. Before the first step, so that a call that stops part
        // of the way leaves no pin either.
        self.pin = None;
        // The clone before the mark: a clone that fails blocks nothing.
        // Under a pending mark, the clone that an earlier call of this
        // request made is used: it takes no room for a second one.
        if pending.is_none() || !self.keeps_clone_of(&directory, &asked)? {
            prepare_clone(&self.directory, &directory, &point, Some(&asked))?;
        }
        // The clone's name is durable before the mark that needs it. A
        // mark that is not set leaves the clone with no use.
        let marked = sync_directory(&directory)
            // Again when the mark is there: its sync can have failed.
            .and_then(|()| set_mark(&file, PENDING_ATTRIBUTE, &asked))
            .map_err(DriveError::Io);
        if marked.is_err() && pending.is_none() {
            remove_temporary(&self.directory, &directory);
        }
        marked?;
        // From here on no failed step removes the clone, also not a failed
        // sync of the mark: the mark is set.
        sync_file(&file).map_err(DriveError::Io)?;
        write_counter(&directory, raised)?;
        place_clone(&directory, DISK_FILE_NAME)?;
        Ok(raised)
    }

    /// Whether the file at [`POINT_TEMPORARY_NAME`] is a whole clone for
    /// `asked`: it has the done mark of `asked`, which is set after the
    /// clone is made. It is synced again here.
    fn keeps_clone_of(&self, directory: &File, asked: &PutBack) -> Result<bool, DriveError> {
        let clone = match self.open_in(directory, POINT_TEMPORARY_NAME) {
            Err(DriveError::Missing | DriveError::Unsafe) => return Ok(false),
            clone => clone?,
        };
        match read_mark(&clone, DONE_ATTRIBUTE) {
            Ok(Some(mark)) if mark == *asked => {}
            Ok(_) | Err(DriveError::BadPutBackMark) => return Ok(false),
            Err(error) => return Err(error),
        }
        sync_file(&clone).map_err(DriveError::Io)?;
        Ok(true)
    }

    /// The put back that is pending on the drive, so that a caller that
    /// lost its record can finish it: it calls
    /// [`FileDrive::put_point_back`] with the three. `None` when none is,
    /// also when the drive has no file. `None` does not say that the last
    /// put back is durable: only a success of that put back says so.
    ///
    /// The mark is read from the drive's file, which whoever can write the
    /// file can set. `lock` is the drive's lock, held by the caller: see
    /// [`FileDrive::lock`].
    ///
    /// Fails as [`FileDrive::points`] does, with
    /// [`DriveError::BadPutBackMark`] for a bad mark and with
    /// [`DriveError::Io`] when the mark cannot be read.
    pub fn pending_put_back(&self, lock: &mut DriveLock) -> Result<Option<PutBack>, DriveError> {
        self.pending_in(&self.directory_under(lock)?)
    }

    /// The pending mark of the drive's file in `directory`.
    pub(super) fn pending_in(&self, directory: &File) -> Result<Option<PutBack>, DriveError> {
        match self.open_in(directory, DISK_FILE_NAME) {
            Err(DriveError::Missing) => Ok(None),
            file => read_mark(&file?, PENDING_ATTRIBUTE),
        }
    }

    /// Whether points are in use for the drive of `directory`: it holds a
    /// point of the drive's own, or the clone that a put back keeps. Only
    /// then do its pending marks count. A drive without them is served as
    /// it was before there were points, whatever attributes its file has.
    fn uses_points(&self, directory: &File) -> Result<bool, DriveError> {
        if read_points(directory)?.iter().any(|p| p.identity.is_some()) {
            return Ok(true);
        }
        match statat(directory, POINT_TEMPORARY_NAME, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(_) => Ok(true),
            Err(rustix::io::Errno::NOENT) => Ok(false),
            Err(errno) => Err(DriveError::Io(errno.into())),
        }
    }

    /// As [`refuse_pending`] for `file`, the drive's file, when points are
    /// in use for the drive, and `Ok` when they are not.
    pub(super) fn refuse_pending_file(&self, file: &File) -> Result<(), DriveError> {
        let answer = refuse_pending(file);
        if answer.is_ok() {
            return answer;
        }
        match self.open_directory() {
            Ok(directory) if self.uses_points(&directory)? => answer,
            Ok(_) | Err(DriveError::Missing) => Ok(()),
            Err(error) => Err(error),
        }
    }

    /// Refuses the pinned file for its pending mark. A file that has lost
    /// its name keeps the mark of the put back that replaced it. A marked
    /// file must still be the one at the drive's path: the points that say
    /// whether its mark counts are looked for there.
    pub(super) fn refuse_pending_pin(&self, pin: &Pin) -> Result<(), DriveError> {
        match refuse_pending(&pin.file) {
            Ok(()) => return Ok(()),
            Err(DriveError::PutBackPending)
                if pin.file.metadata().map_err(DriveError::Io)?.nlink() == 0 =>
            {
                return Err(DriveError::Replaced);
            }
            Err(_) => {}
        }
        self.found_at_path(pin)?;
        self.refuse_pending_file(&pin.file)
    }

    /// Refuses a drive in `directory` whose put back is pending, without a
    /// look at the drive's file when points are not in use.
    pub(super) fn refuse_pending_drive(&self, directory: &File) -> Result<(), DriveError> {
        if self.uses_points(directory)? && self.pending_in(directory)?.is_some() {
            return Err(DriveError::PutBackPending);
        }
        Ok(())
    }

    /// Lets go of the pin when it is not of `file`, the drive's file.
    fn let_go_of_another_file(&mut self, file: &File) -> Result<(), DriveError> {
        let found = file.metadata().map_err(DriveError::Io)?;
        let of_it = |pin: &Pin| (pin.device, pin.inode) == (found.dev(), found.ino());
        if !self.pin.as_ref().is_none_or(of_it) {
            self.pin = None;
        }
        Ok(())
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
    /// The point that a pending put back names is not removed, since the
    /// put back needs it to finish: the drop fails with
    /// [`DriveError::PutBackPending`]. The caller finishes the put back
    /// first. A bad pending mark names no point.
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
            match self.pending_in(&directory) {
                Ok(Some(pending)) if pending.name == name && pending.identity == identity => {
                    return Err(DriveError::PutBackPending);
                }
                Ok(_) | Err(DriveError::BadPutBackMark) => {}
                Err(error) => return Err(error),
            }
            remove_name(&directory, &point_file_name(name, identity))?;
        }
        if matches!(held, Ok(_) | Err(DriveError::OtherPoint)) {
            sync_directory(&directory).map_err(DriveError::Io)?;
        }
        held.map(drop)
    }

    /// Lists the drive's points, each with its identity, in the order of
    /// their names. Only a regular file is listed. A name has one point, but for a file that was put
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
        let directory = self.directory_under(lock)?;
        let mut listed = Vec::new();
        for point in read_points(&directory)? {
            let file_name = match &point.identity {
                Some(identity) => point_file_name(&point.name, identity),
                None => format!("{POINT_FILE_PREFIX}{}{POINT_FILE_SUFFIX}", point.name),
            };
            let found = statat(&directory, file_name.as_str(), AtFlags::SYMLINK_NOFOLLOW)
                .map_err(|errno| DriveError::Io(errno.into()))?;
            if FileType::from_raw_mode(found.st_mode) == FileType::RegularFile {
                listed.push(point);
            }
        }
        Ok(listed)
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

/// Whether `identity` has the form of one that a take gives.
fn is_identity(identity: &str) -> bool {
    identity.len() == IDENTITY_DIGITS && identity.bytes().all(|byte| byte.is_ascii_hexdigit())
}

/// The text of the mark of `put_back`.
fn mark_text(put_back: &PutBack) -> String {
    let PutBack {
        name,
        identity,
        saved,
    } = put_back;
    format!("{saved} {identity} {name}")
}

/// The put back in `text` when `text` is exactly what [`mark_text`] gives
/// for one that can be asked for.
fn parse_mark(text: &[u8]) -> Option<PutBack> {
    let text = std::str::from_utf8(text).ok()?;
    let mut parts = text.splitn(3, ' ');
    let put_back = PutBack {
        saved: parts.next()?.parse().ok()?,
        identity: parts.next()?.to_owned(),
        name: parts.next()?.to_owned(),
    };
    let well_formed = put_back.saved < u64::MAX
        && is_identity(&put_back.identity)
        && is_point_name(&put_back.name)
        && mark_text(&put_back) == text;
    well_formed.then_some(put_back)
}

/// The mark in the attribute `attribute` of `file`. `None` when the file
/// has no such attribute, and when its file system keeps no attributes,
/// since nothing can have set one there. Every other failure to read it is
/// an error.
pub(super) fn read_mark(file: &File, attribute: &str) -> Result<Option<PutBack>, DriveError> {
    let mut text = [0; MARK_MAX_BYTES];
    match get_attribute(file, attribute, &mut text) {
        Ok(None) => Ok(None),
        Ok(Some(length)) => text
            .get(..length)
            .and_then(parse_mark)
            .map(Some)
            .ok_or(DriveError::BadPutBackMark),
        // Longer than any mark.
        Err(error) if error.raw_os_error() == Some(Errno::ERANGE as i32) => {
            Err(DriveError::BadPutBackMark)
        }
        Err(error) if keeps_no_attributes(&error) => Ok(None),
        Err(error) => Err(DriveError::Io(error)),
    }
}

/// Whether `error` says that the file system keeps no such attributes. The
/// two numbers are one on Linux and two on macOS.
fn keeps_no_attributes(error: &io::Error) -> bool {
    let code = error.raw_os_error();
    code == Some(Errno::EOPNOTSUPP as i32) || code == Some(Errno::ENOTSUP as i32)
}

/// Fails with [`DriveError::PutBackPending`] when `file`, a drive's file,
/// has a pending mark, and as [`read_mark`] does.
pub(super) fn refuse_pending(file: &File) -> Result<(), DriveError> {
    match read_mark(file, PENDING_ATTRIBUTE)? {
        Some(_) => Err(DriveError::PutBackPending),
        None => Ok(()),
    }
}

/// Puts the mark of `put_back` in the attribute `attribute` of `file`.
/// The caller syncs the file.
fn set_mark(file: &File, attribute: &str, put_back: &PutBack) -> io::Result<()> {
    #[cfg(test)]
    {
        if NO_ATTRIBUTES.get() || REFUSED_ATTRIBUTE.get() == Some(attribute) {
            return Err(io::Error::from_raw_os_error(Errno::EOPNOTSUPP as i32));
        }
    }
    set_attribute(file, attribute, mark_text(put_back).as_bytes())
}

/// The length of the attribute `attribute` of `file`, which is put into
/// `value`, or `None` when the file has none.
fn get_attribute(file: &File, attribute: &str, value: &mut [u8]) -> io::Result<Option<usize>> {
    #[cfg(test)]
    {
        if NO_ATTRIBUTES.get() {
            return Err(io::Error::from_raw_os_error(Errno::EOPNOTSUPP as i32));
        }
        if let Some(errno) = FAILED_READ.get() {
            return Err(io::Error::from_raw_os_error(errno as i32));
        }
    }
    os_get_attribute(file, attribute, value)
}

/// What the OS answers for a file that does not have an attribute.
#[cfg(target_os = "linux")]
pub(super) const NO_ATTRIBUTE: Errno = Errno::ENODATA;
#[cfg(target_os = "macos")]
pub(super) const NO_ATTRIBUTE: Errno = Errno::ENOATTR;

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn os_get_attribute(file: &File, attribute: &str, value: &mut [u8]) -> io::Result<Option<usize>> {
    match rustix::fs::fgetxattr(file, attribute, value) {
        Ok(length) => Ok(Some(length)),
        Err(errno) if errno.raw_os_error() == NO_ATTRIBUTE as i32 => Ok(None),
        Err(errno) => Err(errno.into()),
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn set_attribute(file: &File, attribute: &str, value: &[u8]) -> io::Result<()> {
    rustix::fs::fsetxattr(file, attribute, value, rustix::fs::XattrFlags::empty())
        .map_err(io::Error::from)
}

/// No attribute is set on another OS, so none is there.
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn os_get_attribute(_: &File, _: &str, _: &mut [u8]) -> io::Result<Option<usize>> {
    Ok(None)
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn set_attribute(_: &File, _: &str, _: &[u8]) -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "a mark of a put back needs Linux or macOS",
    ))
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
    let well_formed = identity.is_none_or(is_identity);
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

/// Makes a clone of `source` at [`POINT_TEMPORARY_NAME`] (0600) in
/// `directory`, after a file that an earlier call left there is removed. It
/// gets the done mark of `mark`, when there is one, and is synced. On a
/// failure the temporary name is removed, as [`remove_temporary`] does. The
/// caller holds the drive's lock: the temporary name is one for all.
fn prepare_clone(
    drive: &Path,
    directory: &File,
    source: &File,
    mark: Option<&PutBack>,
) -> Result<(), DriveError> {
    remove_name(directory, POINT_TEMPORARY_NAME)?;
    let flags =
        OFlag::O_WRONLY | OFlag::O_CREAT | OFlag::O_EXCL | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC;
    let mode = Mode::S_IRUSR | Mode::S_IWUSR;
    let clone = openat(directory, POINT_TEMPORARY_NAME, flags, mode)
        .map(File::from)
        .map_err(|errno| DriveError::Io(errno.into()))?;
    let filled = fill_clone(source, &clone, mark);
    if filled.is_err() {
        remove_temporary(drive, directory);
    }
    filled
}

/// Makes `clone`, an empty file, a clone of `source`, marks it and syncs it.
fn fill_clone(source: &File, clone: &File, mark: Option<&PutBack>) -> Result<(), DriveError> {
    clone_file(source, clone).map_err(DriveError::Io)?;
    if let Some(mark) = mark {
        set_mark(clone, DONE_ATTRIBUTE, mark).map_err(DriveError::Io)?;
    }
    sync_file(clone).map_err(DriveError::Io)
}

/// Gives the clone that [`prepare_clone`] made the name `name`, in the
/// place of what is there, and returns once that is durable. The file is
/// synced before it has the name: a name that is there leads to a whole
/// clone. When the rename fails, `name` is as it was, and the caller says
/// what becomes of the temporary name.
fn place_clone(directory: &File, name: &str) -> Result<(), DriveError> {
    #[cfg(test)]
    if let Some(hook) = BEFORE_RENAME.take() {
        hook().map_err(DriveError::Io)?;
    }
    renameat(directory, POINT_TEMPORARY_NAME, directory, name)
        .map_err(|errno| DriveError::Io(errno.into()))?;
    sync_directory(directory).map_err(DriveError::Io)
}

/// Removes the temporary name after a step failed. The failure of the step
/// is the answer, and not that of this removal, which is logged with
/// `drive`, the path of the drive's directory: a file that stays goes with
/// the next take or put back.
fn remove_temporary(drive: &Path, directory: &File) {
    if let Err(error) = remove_name(directory, POINT_TEMPORARY_NAME) {
        tracing::warn!(
            drive = %drive.display(),
            error = ?error,
            "failed to remove the temporary file of a clone"
        );
    }
}

/// What stands in for the clone in a test.
#[cfg(test)]
pub(super) type CloneInATest = fn(&File, &File) -> io::Result<()>;

/// What a test runs before the rename of a clone.
#[cfg(test)]
pub(super) type BeforeRename = fn() -> io::Result<()>;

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
    /// Set by a test: each read and set of an attribute on this thread
    /// fails, as on a file system that keeps none.
    pub(super) static NO_ATTRIBUTES: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    /// Set by a test: what runs once on this thread before the next rename
    /// of a clone. An error stands for a rename that failed.
    pub(super) static BEFORE_RENAME: std::cell::Cell<Option<BeforeRename>> =
        const { std::cell::Cell::new(None) };
    /// Set by a test: what each read of an attribute on this thread fails
    /// with.
    pub(super) static FAILED_READ: std::cell::Cell<Option<Errno>> =
        const { std::cell::Cell::new(None) };
    /// Set by a test: the attribute that cannot be set on this thread.
    pub(super) static REFUSED_ATTRIBUTE: std::cell::Cell<Option<&'static str>> =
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
