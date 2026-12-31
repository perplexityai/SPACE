//! The end of a device, from another process than the one that serves it. Not
//! from upstream.
//!
//! A process that serves a device and sends `STOP_DEV` for it can hang for
//! ever: `STOP_DEV` waits for the requests that are in flight, and a process
//! that is killed inside its own stop is not reaped. So the stop and the
//! delete come from a second process, which holds no request. When its stop
//! waits, the server is killed and not the sender.
//!
//! A delete holds a lock of the driver that every add and every delete of the
//! node takes, and it stops the device while it holds it (`ublk_ctrl_del_dev`,
//! `ublk_remove`; read, not run). A delete that waits for a request would hold
//! up every volume of the node, `DEL_DEV_ASYNC` too. So it is sent only after
//! a `STOP_DEV` that was answered while the server was shown gone: the state
//! is then dead, and no later stop, also not the one inside the delete, waits
//! for a request (`ublk_stop_dev`; read, not run).

mod answer;
mod reading;

use std::fs::{File, OpenOptions};
use std::io;
use std::mem::ManuallyDrop;
use std::num::{NonZeroI32, NonZeroU64};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use pplx_space_ublk_uapi as ublk_sys;
use tokio::time::{Instant, sleep, timeout_at};

use crate::claim::{ClaimFile, SERVES, Sent, is_byte_locked, let_go};
use crate::claim_place::ClaimPlace;
use crate::ctrl::{CTRL_PATH, deadline, open_ctrl_file};
use crate::served;
use crate::server_lock::{ServerLockError, check_same_file, lock_path, try_lock};
use crate::{
    CtrlError, CtrlLimits, CtrlOp, CtrlPort, RingCtrlPort, UVMUblkCtrl, UVMUblkCtrlBuilder,
    UringCmdRing,
};
use answer::errno;
pub use answer::{DeviceEnd, EndDeviceError, KillReason};
use reading::disk_size;
pub use reading::{DeviceRead, DeviceState, DiskSize, read_device};

/// The pause between two tries of a lock, and between two reads of a device.
const PAUSE: Duration = Duration::from_millis(20);

/// Stops and deletes the device `dev_id` of the volume at `write_file`, whose
/// owner tag is `owner_tag`, within `limit` for all steps together.
///
/// Run it in a process of its own, made by `exec`, that ends when it has told
/// the answer. The order for a device is:
///
/// 1. The server drains and syncs, and calls
///    [`UVMUblkDev::wait_stop_and_close`](crate::UVMUblkDev::wait_stop_and_close).
///    It exits after the stop, not before. Or it is dead.
/// 2. This call, from another process. It sends `STOP_DEV`, waits until the
///    server is shown gone, and deletes the device.
/// 3. At [`DeviceEnd::KillServer`], and at [`DeviceEnd::Stuck`] that asks for
///    it, the caller kills the server once, waits with
///    a limit until it is reaped, and calls again from a new process. It reads
///    each answer from then on through [`DeviceEnd::after_kill`].
///
/// A device that waits for a recovery is not ended:
/// [`DeviceEnd::WaitsForRecovery`], see [`give_up_device`]. It is one that has
/// recovery and whose server exited or was killed before a stop.
///
/// [`DeviceEnd::Gone`] does not say that every write reached the file: a dead
/// device reads the same after a server that ended too soon. The end was clean
/// only if the server drained and synced, and exited well after
/// [`wait_stop_and_close`](crate::UVMUblkDev::wait_stop_and_close) gave it a
/// good end of each queue.
///
/// Never wait for the end of the process of this call without a limit. A
/// `STOP_DEV` that waits in the driver can keep that process from ending, and
/// `SIGKILL` does not end it. So the process writes its answer before it exits,
/// and the caller takes the answer from the pipe and not from the exit. A later
/// call then finds the claim held and answers with nothing sent, so no second
/// process gets stuck behind the first.
///
/// The caller must not hold the server lock, also not to prepare a recovery:
/// a holder that is no server is taken for one. A live device is then stopped,
/// and the answer asks for the kill of the holder.
///
/// The server is shown gone by its lock, which this call then holds until it
/// ends. A lock that is held does not show that the server works: a killed
/// server that is not reaped holds it too. Of the device only the owner tag is
/// read, never its disk: a disk of size 0 says nothing here. The write file is
/// not opened and may be missing. Its folder must be there. If the folder is
/// lost too, make an empty one at its path.
///
/// `claim_dir` is the folder that the server gave to
/// [`ServerLock::take`](crate::ServerLock::take), with the same rules. The
/// server recorded it. With another folder, or another path of the write file,
/// this is [`EndDeviceError::ClaimElsewhere`] and nothing is sent. The claim
/// file in it must stay for as long as the machine runs: once it is removed,
/// this is [`EndDeviceError::ClaimMissing`] until a restart. This call makes no
/// file. It writes nothing in the folder of the write file, and its notes have their
/// room since the server took its lock. So it needs no free space.
///
/// One call at a time works on a volume. It takes a claim, a `flock` on
/// a file in `claim_dir`, which holds across processes. While a command
/// of a call has no known end, its process keeps the claim, also when the call
/// has answered or was dropped, until the process has ended. So nothing is
/// sent beside a `STOP_DEV` that still waits, and a delete follows only when
/// every stop has ended. A delete is noted in that file before it is sent, and
/// no second one is sent for the same device, also not by a later process.
///
/// No device at the number is [`DeviceEnd::Gone`]. One with another tag that is
/// not 0 is [`DeviceEnd::OtherOwner`], and is not touched. The tag 0 is refused.
///
/// A server that told a queue failure is [`KillReason::FailureTold`] with
/// nothing sent, not even a read. A failure that is told while `STOP_DEV`
/// already waits, or between the last look and the send, is not covered.
///
/// With no lock file the number is only read. No device there is
/// [`DeviceEnd::Gone`], and one of another owner [`DeviceEnd::OtherOwner`]: a
/// server makes that file before it adds a device, so no server of the volume
/// had come so far. A device of this owner is
/// [`EndDeviceError::NoServerLockFile`], and nothing is sent that changes it. Two
/// servers are not seen in this case, and could add the device after the answer:
/// one whose lock file was removed while it lives, and one of a target that
/// never writes, which holds no lock.
///
/// It is the same with a lock file in which no server of this boot recorded its
/// claim file, but the error is [`EndDeviceError::NoClaimRecord`], and the
/// server must be shown gone before `Gone` and `OtherOwner`. In both cases a
/// call with no claim file takes no claim, so two of them can read at a time.
///
/// The limit ends the wait of this process and takes no command back. The
/// runtime must have a timer.
///
/// An error never says that the device is gone: [`EndDeviceError`] says what it
/// means, and when a new call helps.
///
/// # The server that the caller knows
///
/// `server_pid` is the process id of the server in the caller's record, as the
/// first pid namespace of the machine shows it: the driver takes no other at a
/// start and at the end of a recovery. A device with recovery that reads live
/// with another server is [`DeviceEnd::OtherServer`], and nothing is sent: a
/// successor serves it; or a new server holds the lock to recover it, while the
/// driver has not yet seen that the old one ended; or the record is old. The
/// read just before the stop decides. With `None` this is not checked.
/// [`give_up_device`] takes the same id and checks it in the same way.
///
/// For a device with no recovery the pid says nothing, and is not checked: no
/// server can take it over, and its owner tag names it.
///
/// # A note of each stop
///
/// A `STOP_DEV` that hangs never ends, nor does its process, and a second one
/// behind it hangs too. The claim keeps a later call from sending one while the
/// first process is there. For more than that the caller keeps a note of its
/// own: this call runs `before_stop` right before each `STOP_DEV`, after every
/// check, and sends no stop when that is an error
/// ([`EndDeviceError::BeforeStop`]). There the caller writes and syncs that a
/// stop was sent, and in which boot. It blocks the thread, and a server that
/// ends while it runs is not seen: a hook does no more than that.
///
/// [`DeviceEnd::Stuck`] is the one answer after which a stop may be out. At each
/// other answer and at each error this call sent no stop, or each one that it
/// sent was answered, a refusal too. So the caller takes out the note of this
/// call then. At `Stuck` it stays, and when the process of this call gave no
/// answer or one that is not read. A note that was there before the call goes
/// out only at [`DeviceEnd::Gone`] and [`DeviceEnd::StoppedNotFreed`], and at
/// [`DeviceEnd::OtherOwner`] once the caller has looked as it says there: the
/// other answers say nothing of the earlier stop. A caller that finds a note of the
/// same boot calls [`end_device_after_stop`] and neither this nor
/// [`give_up_device`].
///
/// A process that ends between the note and the stop leaves a note of a stop
/// that was never sent. Nothing tells the two apart, so the device then stands
/// until the machine restarts, unless it is dead.
#[expect(
    clippy::too_many_arguments,
    reason = "the ring, the device's write file, claim directory, id, owner and server, the hook run before the stop, and the time limit"
)]
pub async fn end_device<R: UringCmdRing>(
    ring: R,
    write_file: &Path,
    claim_dir: &Path,
    dev_id: u32,
    owner_tag: NonZeroU64,
    server_pid: Option<NonZeroI32>,
    mut before_stop: impl FnMut() -> io::Result<()> + Send,
    limit: Duration,
) -> Result<DeviceEnd, EndDeviceError> {
    let volume = (write_file, claim_dir, owner_tag);
    end_device_at(
        Path::new(CTRL_PATH),
        ring,
        dev_id,
        volume,
        Road::End { server_pid },
        &mut before_stop,
        limit,
    )
    .await
}

/// [`end_device`] for a caller whose note says that a `STOP_DEV` was sent for
/// this device, with the same owner tag and in this boot, with no known answer.
///
/// While the device is not dead that stop can be at work. So this call sends no
/// stop and no delete then: it reads until the device is dead, and at the limit
/// it is [`DeviceEnd::Stuck`]. A device that waits for a recovery is no
/// exception. The size of the disk is logged and decides nothing: it is 0 in one
/// stop that hangs, and not yet in another. When the device is dead, this goes
/// on as [`end_device`]. An error means the same as there.
pub async fn end_device_after_stop<R: UringCmdRing>(
    ring: R,
    write_file: &Path,
    claim_dir: &Path,
    dev_id: u32,
    owner_tag: NonZeroU64,
    mut before_stop: impl FnMut() -> io::Result<()> + Send,
    limit: Duration,
) -> Result<DeviceEnd, EndDeviceError> {
    let volume = (write_file, claim_dir, owner_tag);
    end_device_at(
        Path::new(CTRL_PATH),
        ring,
        dev_id,
        volume,
        Road::AfterStop,
        &mut before_stop,
        limit,
    )
    .await
}

/// [`end_device`], also for a device that waits for a recovery. **Data is
/// lost:** the driver holds the writes that no server answered, and the stop
/// fails them.
///
/// Only for an explicit end of the volume: its removal, or a decided return to
/// an earlier saved state. If the device has served, the caller has noted where
/// it lasts, before the call, that this volume was never sealed, so that nobody
/// takes the write file for a whole one. This call asks for no note and checks
/// none. A device that never served (its add was refused, its first start or
/// its `mkfs` failed) has nothing to seal and needs no note. No sweep, cleanup
/// or restart calls this, and none calls it because [`end_device`] answered
/// [`DeviceEnd::WaitsForRecovery`].
///
/// With a note of a stop the caller calls [`end_device_after_stop`] and not
/// this.
///
/// The caller must not hold the server lock here either. This call would stop a
/// device that waits, and then wait for the lock.
///
/// `server_pid` is that of [`end_device`]: a live device with recovery and
/// another server gets no stop here either.
///
/// It gives up nothing else: every other rule, answer and error is that of
/// [`end_device`], [`DeviceEnd::Stuck`] too.
#[expect(
    clippy::too_many_arguments,
    reason = "the same inputs as end_device: the ring, the device's identity, the hook run before the stop, and the time limit"
)]
pub async fn give_up_device<R: UringCmdRing>(
    ring: R,
    write_file: &Path,
    claim_dir: &Path,
    dev_id: u32,
    owner_tag: NonZeroU64,
    server_pid: Option<NonZeroI32>,
    mut before_stop: impl FnMut() -> io::Result<()> + Send,
    limit: Duration,
) -> Result<DeviceEnd, EndDeviceError> {
    let volume = (write_file, claim_dir, owner_tag);
    end_device_at(
        Path::new(CTRL_PATH),
        ring,
        dev_id,
        volume,
        Road::GiveUp { server_pid },
        &mut before_stop,
        limit,
    )
    .await
}

/// Which of the three calls this is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Road {
    /// [`end_device`]. `server_pid` is the server that the caller knows.
    End { server_pid: Option<NonZeroI32> },
    /// [`end_device_after_stop`].
    AfterStop,
    /// [`give_up_device`], with the same `server_pid`.
    GiveUp { server_pid: Option<NonZeroI32> },
}

/// What the caller does right before each stop.
pub(crate) type BeforeStop<'a> = &'a mut (dyn FnMut() -> io::Result<()> + Send);

/// [`end_device`] through the control device at `ctrl_path`.
async fn end_device_at<R: UringCmdRing>(
    ctrl_path: &Path,
    ring: R,
    dev_id: u32,
    volume: (&Path, &Path, NonZeroU64),
    road: Road,
    before_stop: BeforeStop<'_>,
    limit: Duration,
) -> Result<DeviceEnd, EndDeviceError> {
    // Before anything else, also when the control device does not open.
    if served::numbers().is_served(dev_id) {
        return Err(EndDeviceError::ServedHere { dev_id });
    }
    let file = open_ctrl_file(ctrl_path).map_err(|error| EndDeviceError::ControlOpen {
        errno: errno(&error.source),
        path: error.path,
    })?;
    let mut ctrl = UVMUblkCtrlBuilder::new()
        .dev_id(dev_id)
        .with_port(RingCtrlPort::new(file, ring), CtrlLimits::new(limit));
    end_with(&mut ctrl, volume, road, before_stop, limit).await
}

/// The steps of the call that `road` names, on the control handle `ctrl` of the
/// number.
pub(crate) async fn end_with<P: CtrlPort>(
    ctrl: &mut UVMUblkCtrl<P>,
    (write_file, claim_dir, owner): (&Path, &Path, NonZeroU64),
    road: Road,
    before_stop: BeforeStop<'_>,
    limit: Duration,
) -> Result<DeviceEnd, EndDeviceError> {
    let deadline = deadline(limit);
    let dev_id = ctrl.dev_info().dev_id;
    if ctrl.numbers.is_served(dev_id) {
        return Err(EndDeviceError::ServedHere { dev_id });
    }
    let files = match Files::open(write_file, claim_dir) {
        Ok(files) => files,
        // A path that names nothing is the caller's mistake, not a disk that
        // fails.
        Err(
            error @ (EndDeviceError::WriteFile { errno, .. }
            | EndDeviceError::ServerLockFile { errno, .. }),
        ) if errno != libc::ENOENT => {
            let call = Call {
                dev_id,
                ctrl,
                owner: owner.get(),
                road,
                before_stop,
                deadline,
                files: None,
                out: false,
                stopped: false,
            };
            return call.with_no_files(error).await;
        }
        Err(error) => return Err(error),
    };
    if let Some(ended) = files.claim(dev_id, deadline).await? {
        return Ok(ended);
    }
    let mut call = Call {
        dev_id,
        ctrl,
        owner: owner.get(),
        road,
        before_stop,
        deadline,
        files: Some(files),
        out: false,
        stopped: false,
    };
    if let Some(ended) = call.with_no_record().await? {
        return Ok(ended);
    }
    if road == Road::AfterStop
        && let Some(ended) = call.until_an_earlier_stop_ends().await?
    {
        return Ok(ended);
    }
    if let Some(ended) = call.until_the_server_is_gone().await? {
        return Ok(ended);
    }
    call.delete().await
}

/// The lock file of the server and the place of the claim file.
fn places(write_file: &Path, claim_dir: &Path) -> Result<(PathBuf, ClaimPlace), EndDeviceError> {
    let write_file = canonical(write_file)?;
    let place = ClaimPlace::of(&write_file, claim_dir);
    let place = place.map_err(|error| EndDeviceError::ClaimDir {
        path: claim_dir.to_path_buf(),
        errno: errno(&error),
    })?;
    Ok((lock_path(&write_file), place))
}

/// The canonical path of `write_file`, which may be missing: the path that its
/// server derived the names of the other files from.
fn canonical(write_file: &Path) -> Result<PathBuf, EndDeviceError> {
    let failed = |error: io::Error| EndDeviceError::WriteFile {
        path: write_file.to_path_buf(),
        errno: errno(&error),
    };
    if let Ok(path) = write_file.canonicalize() {
        return Ok(path);
    }
    let mut path = write_file.to_path_buf();
    // As many links as the kernel follows.
    for _ in 0..40 {
        let name = path
            .file_name()
            .ok_or_else(|| failed(io::Error::from_raw_os_error(libc::EINVAL)))?;
        let folder = match path.parent() {
            Some(folder) if !folder.as_os_str().is_empty() => folder,
            _ => Path::new("."),
        };
        let folder = folder.canonicalize().map_err(failed)?;
        let named = folder.join(name);
        match std::fs::read_link(&named) {
            Ok(target) => path = folder.join(target),
            // Not a link, or not there: this is the name.
            Err(_) => return Ok(named),
        }
    }
    Err(failed(io::Error::from_raw_os_error(libc::ELOOP)))
}

/// Opens the lock file of a server, if there is one. It is not made here: a new
/// file would lock well while a server lives that holds one which was removed.
///
/// The end writes nothing into it, so a disk that takes no write does not keep
/// the device: the file is then opened for reading, which a lock needs no more
/// than. Any other refusal of the open for writing stands.
fn open_server_lock(path: &Path) -> Result<Option<File>, EndDeviceError> {
    open_server_lock_by(path, &|path, write| {
        OpenOptions::new()
            .read(true)
            .write(write)
            .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK)
            .open(path)
    })
}

fn open_server_lock_by(
    path: &Path,
    open: &dyn Fn(&Path, bool) -> io::Result<File>,
) -> Result<Option<File>, EndDeviceError> {
    let refused = |error: &io::Error| EndDeviceError::ServerLockFile {
        path: path.to_path_buf(),
        errno: errno(error),
    };
    let error = match open(path, true) {
        Ok(file) => return Ok(Some(file)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => error,
    };
    let disk = matches!(
        error.raw_os_error(),
        Some(libc::EROFS | libc::EIO | libc::EUCLEAN | libc::EBADMSG)
    );
    match disk.then(|| open(path, false)) {
        Some(Ok(file)) if file.metadata().is_ok_and(|found| found.is_file()) => Ok(Some(file)),
        _ => Err(refused(&error)),
    }
}

/// The lock file of the server and the claim file, open.
struct Files {
    /// `None` when there is no lock file.
    server: Option<File>,
    server_path: PathBuf,
    /// `None` when it is not there and no server of this boot recorded it. A
    /// call does not make it, and only reads then.
    claim: Option<ClaimFile>,
    place: ClaimPlace,
}

impl Drop for Files {
    /// The claim lets go of its own locks after this one.
    fn drop(&mut self) {
        if let Some(server) = &self.server {
            let_go(server, &[]);
        }
    }
}

/// Whether the lock file `server` at `path` names `place` as the claim file of
/// this boot. `false` is a file with no record of this boot.
fn is_recorded(
    server: Option<&File>,
    path: &Path,
    place: &ClaimPlace,
) -> Result<bool, EndDeviceError> {
    let recorded = server.map(ClaimPlace::recorded_in).transpose();
    let recorded = recorded.map_err(|error| EndDeviceError::ServerLockFile {
        path: path.to_path_buf(),
        errno: errno(&error),
    })?;
    match recorded.flatten() {
        None => Ok(false),
        Some(recorded) if recorded.is_same(place) => Ok(true),
        Some(recorded) => Err(EndDeviceError::ClaimElsewhere {
            path: recorded.path().to_path_buf(),
        }),
    }
}

impl Files {
    fn open(write_file: &Path, claim_dir: &Path) -> Result<Self, EndDeviceError> {
        let (server_path, place) = places(write_file, claim_dir)?;
        let server = open_server_lock(&server_path)?;
        let mut files = Self {
            server,
            server_path,
            claim: None,
            place,
        };
        // Asked again once the claim is held.
        let recorded = files.is_recorded()?;
        match files.open_claim() {
            Err(EndDeviceError::ClaimMissing { .. }) if !recorded => {}
            opened => opened?,
        }
        Ok(files)
    }

    fn is_recorded(&self) -> Result<bool, EndDeviceError> {
        is_recorded(self.server.as_ref(), &self.server_path, &self.place)
    }

    fn open_claim(&mut self) -> Result<(), EndDeviceError> {
        let claim = ClaimFile::open_there(self.place.path());
        self.claim = Some(claim.map_err(|error| match error.kind() {
            io::ErrorKind::NotFound => self.claim_missing(),
            _ => self.claim_failed(&error),
        })?);
        Ok(())
    }

    fn claim_missing(&self) -> EndDeviceError {
        EndDeviceError::ClaimMissing {
            path: self.place.path().to_path_buf(),
        }
    }

    /// The claim file. Every step that changes the device needs it.
    fn claim_file(&self) -> Result<&ClaimFile, EndDeviceError> {
        self.claim.as_ref().ok_or_else(|| self.claim_missing())
    }

    fn claim_failed(&self, error: &io::Error) -> EndDeviceError {
        let path = self.place.path().to_path_buf();
        match error.kind() {
            io::ErrorKind::InvalidData => EndDeviceError::ClaimDamaged { path },
            _ => EndDeviceError::Claim {
                path,
                errno: errno(error),
            },
        }
    }

    fn server_failed(&self, error: &io::Error) -> EndDeviceError {
        EndDeviceError::ServerLockFile {
            path: self.server_path.clone(),
            errno: errno(error),
        }
    }

    fn server(&self) -> Result<&File, EndDeviceError> {
        let missing = || EndDeviceError::NoServerLockFile {
            path: self.server_path.clone(),
        };
        self.server.as_ref().ok_or_else(missing)
    }

    /// The answer for a `STOP_DEV` that is out. Without a server there is
    /// nobody to kill. A check that fails does not hide the stop: the server is
    /// not shown gone then.
    fn stuck(&self, dev_id: u32) -> DeviceEnd {
        let told = self.claim.as_ref().map(ClaimFile::is_server_gone);
        let gone = match (&self.server, told) {
            (None, _) => Ok(true),
            (Some(_), None | Some(Ok(false))) => self.is_server_gone(),
            (Some(_), Some(known)) => known.map_err(|error| self.claim_failed(&error)),
        };
        let gone = gone.unwrap_or_else(|error| {
            tracing::error!(dev_id, %error, "a stop is out, and the server is not checked");
            false
        });
        DeviceEnd::Stuck {
            dev_id,
            kill_server: !gone,
        }
    }

    /// Takes the claim, if the file is there, or says why it was not got by the
    /// deadline.
    async fn claim(
        &self,
        dev_id: u32,
        deadline: Instant,
    ) -> Result<Option<DeviceEnd>, EndDeviceError> {
        let Some(claim) = &self.claim else {
            return Ok(None);
        };
        while !is_taken(claim.file()).map_err(|error| self.claim_failed(&error))? {
            let left = deadline.saturating_duration_since(Instant::now());
            if !left.is_zero() {
                sleep(PAUSE.min(left)).await;
                continue;
            }
            let stop_out = claim.is_stop_out();
            let stop_out = stop_out.map_err(|error| self.claim_failed(&error))?;
            // A lock that is got here is let go when `self` is dropped.
            return Ok(Some(if stop_out {
                self.stuck(dev_id)
            } else {
                DeviceEnd::Busy
            }));
        }
        self.check_claim()?;
        Ok(None)
    }

    /// Whether the claim file of this call is the one at its path.
    fn check_claim(&self) -> Result<(), EndDeviceError> {
        let checked = same_file(self.claim_file()?.file(), self.place.path());
        checked.map_err(|error| match error {
            EndDeviceError::ServerLockFile { path, errno } => EndDeviceError::Claim { path, errno },
            error => error,
        })
    }

    /// Takes the lock of the server if its process has ended.
    fn is_server_gone(&self) -> Result<bool, EndDeviceError> {
        let server = self.server()?;
        let gone = is_taken(server).map_err(|error| self.server_failed(&error))?;
        if gone {
            same_file(server, &self.server_path)?;
        }
        Ok(gone)
    }

    /// Whether the server, which holds its lock, told a queue failure.
    fn is_failure_told(&self) -> Result<bool, EndDeviceError> {
        let serves = is_byte_locked(self.server()?, SERVES);
        serves
            .map(|serves| !serves)
            .map_err(|error| self.server_failed(&error))
    }
}

/// Takes the `flock` of `file`, if no other open file has it.
pub(crate) fn is_taken(file: &File) -> io::Result<bool> {
    loop {
        match try_lock(file) {
            Ok(()) => return Ok(true),
            Err(error) => match error.raw_os_error() {
                Some(libc::EINTR) => {}
                Some(libc::EWOULDBLOCK) => return Ok(false),
                _ => return Err(error),
            },
        }
    }
}

fn same_file(file: &File, path: &Path) -> Result<(), EndDeviceError> {
    let path = path.to_path_buf();
    check_same_file(file, &path).map_err(|error| match error {
        ServerLockError::Stat { source, .. } => EndDeviceError::ServerLockFile {
            path,
            errno: errno(&source),
        },
        _ => EndDeviceError::Replaced { path },
    })
}

/// One call that holds the claim.
struct Call<'a, P> {
    ctrl: &'a mut UVMUblkCtrl<P>,
    dev_id: u32,
    owner: u64,
    road: Road,
    before_stop: BeforeStop<'a>,
    deadline: Instant,
    /// Always there but in [`Call::with_no_files`]; only the drop takes them.
    files: Option<Files>,
    /// A command was sent and its end is not known.
    out: bool,
    /// A `STOP_DEV` of this call was answered well.
    stopped: bool,
}

impl<P> Drop for Call<'_, P> {
    /// The claim, and the lock of a server that is gone, stay until the
    /// process has ended while a command is out: a later call must not take a
    /// free claim for the end of it.
    fn drop(&mut self) {
        let files = self.files.take();
        if self.out {
            tracing::error!(
                dev_id = self.dev_id,
                "a command has no known end: the claim stays with this process"
            );
            let _kept = ManuallyDrop::new(files);
        }
    }
}

/// What a read of the number gave.
enum Found {
    Ours(State),
    NoDevice,
    /// A device of another owner, with its tag. Nothing is sent to it.
    OtherOwner(NonZeroU64),
    /// The read has no known end, or was not sent in time.
    NotKnown,
}

/// The state of the device that a read gave.
#[derive(Clone, Copy, PartialEq, Eq)]
enum State {
    Dead,
    /// Live, and with no recovery: it ends when its server ends.
    Live,
    /// Live, and it waits for a recovery when its server has ended.
    LiveWithRecovery,
    /// Live, with recovery, and its server is not the one that the caller
    /// knows: a successor may serve it.
    OtherServer,
    /// It waits for a recovery: `UBLK_S_DEV_QUIESCED`, and
    /// `UBLK_S_DEV_FAIL_IO`, whose requests fail at once and which a server can
    /// recover too. So does each state that this crate does not know.
    Waits,
}

impl State {
    fn of(info: &ublk_sys::ublksrv_ctrl_dev_info, road: Road) -> Self {
        let another_server = match road {
            Road::End { server_pid } | Road::GiveUp { server_pid } => {
                server_pid.is_some_and(|pid| pid.get() != info.ublksrv_pid)
            }
            Road::AfterStop => false,
        };
        let recovery = info.flags & u64::from(ublk_sys::UBLK_F_USER_RECOVERY) != 0;
        if is_dead(info) {
            Self::Dead
        } else if info.state != ublk_sys::UBLK_S_DEV_LIVE as u16 {
            Self::Waits
        } else if recovery && another_server {
            Self::OtherServer
        } else if recovery {
            Self::LiveWithRecovery
        } else {
            Self::Live
        }
    }
}

/// Whether no request can be open and no stop waits: `UBLK_S_DEV_DEAD`, the
/// state before a start and after a stop that ended.
pub(crate) fn is_dead(info: &ublk_sys::ublksrv_ctrl_dev_info) -> bool {
    info.state == ublk_sys::UBLK_S_DEV_DEAD as u16
}

/// The answer for [`Ended::HeldBack`].
fn stop_held_back() -> EndDeviceError {
    EndDeviceError::NotSent {
        op: CtrlOp::StopDev,
        errno: None,
    }
}

/// How a command ended that changes the device.
enum Ended {
    Well,
    NoDevice,
    /// The deadline was over, and nothing was sent.
    TooLate,
    /// The deadline passed while the step before the stop ran, which ended
    /// well. No stop was sent.
    HeldBack,
    /// By the deadline there was no answer, or it was lost.
    NoAnswer,
}

impl<P: CtrlPort> Call<'_, P> {
    fn files(&self) -> &Files {
        self.files.as_ref().expect("only the drop takes the files")
    }

    fn is_late(&self) -> bool {
        Instant::now() >= self.deadline
    }

    async fn pause(&self) {
        let left = self.deadline.saturating_duration_since(Instant::now());
        sleep(PAUSE.min(left)).await;
    }

    /// Whether the server that holds its lock told a failure. A server that is
    /// taking its lock, or ends, holds the lock for a moment with no mark, so
    /// it is asked twice. `None` is a server that is gone.
    async fn failure_told(&self) -> Result<Option<bool>, EndDeviceError> {
        for wait in [true, false] {
            if self.files().is_server_gone()? {
                return Ok(None);
            }
            if !self.files().is_failure_told()? {
                return Ok(Some(false));
            }
            if wait {
                sleep(PAUSE).await;
            }
        }
        Ok(Some(true))
    }

    /// This call holds the lock of the server: told to the calls that wait.
    fn server_is_gone(&self) -> Result<(), EndDeviceError> {
        let files = self.files();
        let told = files.claim_file()?.server_is_gone();
        told.map_err(|error| files.claim_failed(&error))
    }

    fn sent(&self) -> Result<Option<Sent>, EndDeviceError> {
        let files = self.files();
        let sent = files.claim_file()?.sent(self.dev_id, self.owner);
        sent.map_err(|error| files.claim_failed(&error))
    }

    fn note(&self, sent: Sent) -> Result<(), EndDeviceError> {
        let files = self.files();
        let noted = files.claim_file()?.note(self.dev_id, self.owner, sent);
        noted.map_err(|error| files.claim_failed(&error))
    }

    fn clear(&self) -> Result<(), EndDeviceError> {
        let files = self.files();
        // With no file there is no note.
        let Some(claim) = &files.claim else {
            return Ok(());
        };
        let cleared = claim.clear(self.dev_id, self.owner);
        cleared.map_err(|error| files.claim_failed(&error))
    }

    /// There is a record: the claim that it names, taken. The file was perhaps
    /// not there when this call opened its files, or was removed and made again
    /// by the server that wrote the record.
    async fn with_the_record(&mut self) -> Result<Option<DeviceEnd>, EndDeviceError> {
        if let Some(files) = self.files.as_mut()
            && files.claim.is_none()
        {
            files.open_claim()?;
            let ended = files.claim(self.dev_id, self.deadline).await?;
            if ended.is_some() {
                return Ok(ended);
            }
            files.is_recorded()?;
        }
        self.files().check_claim()?;
        Ok(None)
    }

    /// When no server of this boot recorded its claim file, or there is no lock
    /// file: whether the device is there. `None` when there is a record, also
    /// when a server made it during the read, and then this call has the claim.
    /// It cannot change from here on: a server that records another place takes
    /// the claim of this one first.
    ///
    /// A server makes the record before it adds a device, and nothing here
    /// removes it. So with none after a read that found no device, no server
    /// of the volume had come as far as that.
    async fn with_no_record(&mut self) -> Result<Option<DeviceEnd>, EndDeviceError> {
        if self.files().is_recorded()? {
            return self.with_the_record().await;
        }
        let found = self.look().await?;
        loop {
            if self.files().server.is_none() {
                let server = open_server_lock(&self.files().server_path)?;
                if let Some(files) = self.files.as_mut() {
                    files.server = server;
                }
            }
            // The lock before the record: who holds it could still write one.
            let files = self.files();
            let gone = files.server.is_none() || files.is_server_gone()?;
            if files.is_recorded()? {
                return self.with_the_record().await;
            }
            match found {
                Found::NotKnown => return Ok(Some(DeviceEnd::NotKnown)),
                Found::Ours(_) => {
                    files.server()?;
                    let path = files.server_path.clone();
                    return Err(EndDeviceError::NoClaimRecord { path });
                }
                Found::NoDevice if gone => return Ok(Some(self.gone())),
                Found::OtherOwner(tag) if gone => return Ok(Some(self.other_owner(tag))),
                Found::NoDevice | Found::OtherOwner(_) if self.is_late() => {
                    return Ok(Some(DeviceEnd::KillServer(KillReason::ServerLives)));
                }
                Found::NoDevice | Found::OtherOwner(_) => self.pause().await,
            }
        }
    }

    /// The volume's folder or the server lock in it does not open, as on a
    /// disk that fails or is read-only. A device that is over must still be
    /// seen to be: the number is read once. Nothing that changes the device is
    /// sent, and `failed` is the answer for a device of this owner.
    async fn with_no_files(mut self, failed: EndDeviceError) -> Result<DeviceEnd, EndDeviceError> {
        match self.look().await? {
            Found::NoDevice => Ok(DeviceEnd::GoneUnlocked),
            Found::OtherOwner(owner_tag) => Ok(DeviceEnd::OtherOwner {
                dev_id: self.dev_id,
                owner_tag,
            }),
            Found::Ours(_) => Err(failed),
            Found::NotKnown => Ok(DeviceEnd::NotKnown),
        }
    }

    /// The caller's note says that a stop was sent. Until the device is dead
    /// that stop can be at work. `Some` ends the call.
    async fn until_an_earlier_stop_ends(&mut self) -> Result<Option<DeviceEnd>, EndDeviceError> {
        if self.failure_told().await? == Some(true) {
            return Ok(Some(DeviceEnd::KillServer(KillReason::FailureTold)));
        }
        loop {
            match self.look().await? {
                Found::NotKnown if self.is_late() && !self.out => {}
                Found::NotKnown => return Ok(Some(DeviceEnd::NotKnown)),
                Found::NoDevice | Found::OtherOwner(_) | Found::Ours(State::Dead) => {
                    return Ok(None);
                }
                Found::Ours(_) => {}
            }
            if self.is_late() {
                return Ok(Some(self.earlier_stop()));
            }
            self.pause().await;
        }
    }

    /// The answer while an earlier stop may be at work. The size of the disk is
    /// for the log only: it can be 0 or not while a stop hangs.
    fn earlier_stop(&self) -> DeviceEnd {
        let disk = disk_size(self.dev_id);
        tracing::error!(
            dev_id = self.dev_id,
            ?disk,
            "a stop that was sent earlier has not ended"
        );
        self.files().stuck(self.dev_id)
    }

    /// The answer for a device in `state` that must not be stopped: it waits
    /// for a recovery, or a stop was sent earlier and it is not dead. Asked for
    /// the read just before each stop.
    ///
    /// The driver sees the end of a server some time after its lock is free. A
    /// device with recovery reads live until then.
    fn not_to_stop(&self, state: State, server_gone: bool) -> Option<DeviceEnd> {
        let waits = match state {
            State::Dead => return None,
            State::OtherServer | State::Waits => true,
            State::LiveWithRecovery => server_gone,
            State::Live => false,
        };
        let dev_id = self.dev_id;
        match self.road {
            Road::AfterStop => Some(self.earlier_stop()),
            Road::End { .. } | Road::GiveUp { .. } if state == State::OtherServer => {
                Some(DeviceEnd::OtherServer { dev_id })
            }
            Road::End { .. } if waits => Some(DeviceEnd::WaitsForRecovery { dev_id }),
            Road::End { .. } | Road::GiveUp { .. } => None,
        }
    }

    /// Until this call holds the lock of the server: stops the device while the
    /// server lives. `Some` ends the call.
    async fn until_the_server_is_gone(&mut self) -> Result<Option<DeviceEnd>, EndDeviceError> {
        let kill = |why| Ok(Some(DeviceEnd::KillServer(why)));
        // Before the first command, a read too.
        match self.failure_told().await? {
            None => return Ok(None),
            Some(true) => return kill(KillReason::FailureTold),
            Some(false) => {}
        }
        // A device whose delete was sent has been stopped.
        if self.sent()?.is_none() {
            let mut found = self.look().await?;
            // Only the hook of the caller comes between the last read and the
            // stop.
            while matches!(found, Found::Ours(_))
                && (self.files().is_server_gone()? || self.files().is_failure_told()?)
            {
                match self.failure_told().await? {
                    None => return Ok(None),
                    Some(true) => return kill(KillReason::FailureTold),
                    Some(false) => found = self.look().await?,
                }
            }
            match found {
                Found::NotKnown => return Ok(Some(DeviceEnd::NotKnown)),
                // The answer waits until the server is gone.
                Found::NoDevice | Found::OtherOwner(_) => {}
                Found::Ours(state) => {
                    if let Some(ended) = self.not_to_stop(state, false) {
                        return Ok(Some(ended));
                    }
                    match self.stop().await? {
                        Ended::Well | Ended::NoDevice => {}
                        Ended::TooLate => return kill(KillReason::ServerLives),
                        Ended::HeldBack => return Err(stop_held_back()),
                        Ended::NoAnswer => {
                            let stuck = self.files().stuck(self.dev_id);
                            if stuck == stuck.after_kill()
                                && let Err(error) = self.server_is_gone()
                            {
                                tracing::error!(%error, "a later call may ask for a kill");
                            }
                            return Ok(Some(stuck));
                        }
                    }
                }
            }
        }
        loop {
            match self.failure_told().await? {
                None => return Ok(None),
                Some(true) => return kill(KillReason::FailureTold),
                Some(false) if self.is_late() => return kill(KillReason::ServerLives),
                Some(false) => self.pause().await,
            }
        }
    }

    /// With the lock of the server held: nobody adds, starts or recovers a
    /// device of this volume.
    async fn delete(&mut self) -> Result<DeviceEnd, EndDeviceError> {
        let sent = self.sent()?;
        let state = match self.look().await? {
            Found::NotKnown => return Ok(DeviceEnd::NotKnown),
            Found::NoDevice => return Ok(self.gone()),
            Found::OtherOwner(tag) => return Ok(self.other_owner(tag)),
            Found::Ours(state) => state,
        };
        match sent {
            Some(Sent::Accepted) => return self.until_gone().await,
            // It may have been accepted, so it is not sent again.
            Some(Sent::Sent) => return Ok(DeviceEnd::NotKnown),
            None => {}
        }
        // Stopped by this call and not dead: nobody knows what holds it.
        if self.stopped && state != State::Dead {
            return Ok(DeviceEnd::NotKnown);
        }
        if let Some(ended) = self.not_to_stop(state, true) {
            return Ok(ended);
        }
        // The stop that proves the end of every request: also after one that
        // ended while the server lived.
        self.server_is_gone()?;
        match self.stop().await? {
            Ended::Well => {}
            Ended::NoDevice => return Ok(self.gone()),
            Ended::TooLate => return Ok(DeviceEnd::NotKnown),
            // An earlier stop of this call went out.
            Ended::HeldBack if self.stopped => return Ok(DeviceEnd::NotKnown),
            Ended::HeldBack => return Err(stop_held_back()),
            Ended::NoAnswer => return Ok(self.files().stuck(self.dev_id)),
        }
        // Read again just before the delete. In any other state the stop
        // inside the delete could wait, with the lock of the whole driver
        // held. The code holds this rule itself, and does not count on a stop
        // that waits because an earlier one does.
        match self.look().await? {
            Found::NotKnown => return Ok(DeviceEnd::NotKnown),
            Found::NoDevice => return Ok(self.gone()),
            Found::OtherOwner(tag) => return Ok(self.other_owner(tag)),
            Found::Ours(State::Dead) if !self.is_late() => {}
            Found::Ours(_) => return Ok(DeviceEnd::NotKnown),
        }
        // Before the send: a process that ends here leaves the note.
        self.note(Sent::Sent)?;
        // The note is a write, which can take long. Nothing was sent, so it is
        // taken out again. When that fails the note stays, and no delete is
        // sent for this device until the machine has restarted.
        if self.is_late() {
            self.clear()?;
            return Ok(DeviceEnd::NotKnown);
        }
        self.out = true;
        let deleted = timeout_at(self.deadline, self.ctrl.del_dev_async()).await;
        match self.ended(deleted) {
            Ok(Ended::Well) => self.note(Sent::Accepted)?,
            Ok(Ended::NoDevice) => return Ok(self.gone()),
            Ok(Ended::TooLate | Ended::HeldBack | Ended::NoAnswer) => {
                return Ok(DeviceEnd::NotKnown);
            }
            Err(refused) => {
                self.clear()?;
                return Err(refused);
            }
        }
        self.until_gone().await
    }

    /// Reads the number until the device is not there or the deadline passes.
    async fn until_gone(&mut self) -> Result<DeviceEnd, EndDeviceError> {
        loop {
            if self.is_late() {
                return Ok(DeviceEnd::StoppedNotFreed);
            }
            match self.look().await? {
                Found::NoDevice => return Ok(self.gone()),
                Found::OtherOwner(tag) => return Ok(self.other_owner(tag)),
                Found::NotKnown => return Ok(DeviceEnd::NotKnown),
                Found::Ours(_) => self.pause().await,
            }
        }
    }

    fn gone(&self) -> DeviceEnd {
        self.clear_of_the_gone();
        DeviceEnd::Gone
    }

    fn other_owner(&self, owner_tag: NonZeroU64) -> DeviceEnd {
        self.clear_of_the_gone();
        DeviceEnd::OtherOwner {
            dev_id: self.dev_id,
            owner_tag,
        }
    }

    /// The device is not at the number, so what was noted of it goes out. A
    /// note that stays is for a number that a later server takes out when it
    /// adds it again.
    fn clear_of_the_gone(&self) {
        if let Err(error) = self.clear() {
            tracing::warn!(dev_id = self.dev_id, %error, "the note of a delete stays");
        }
    }

    /// Reads the owner tag of the number.
    async fn look(&mut self) -> Result<Found, EndDeviceError> {
        if self.is_late() {
            return Ok(Found::NotKnown);
        }
        self.out = true;
        let read = timeout_at(self.deadline, self.ctrl.read_device()).await;
        let found = match read {
            Err(_) | Ok(Err(CtrlError::Lost { .. })) => return Ok(Found::NotKnown),
            Ok(Ok(None)) => Ok(Found::NoDevice),
            Ok(Ok(Some(info))) => match NonZeroU64::new(info.ublksrv_flags) {
                None => Err(EndDeviceError::NoOwnerTag {
                    dev_id: self.dev_id,
                }),
                Some(tag) if tag.get() == self.owner => {
                    Ok(Found::Ours(State::of(&info, self.road)))
                }
                Some(tag) => Ok(Found::OtherOwner(tag)),
            },
            Ok(Err(error)) => Err(failed(&error, CtrlOp::GetDevInfo)),
        };
        self.out = false;
        found
    }

    /// The hook of the caller, and then `STOP_DEV`, with nothing in between.
    async fn stop(&mut self) -> Result<Ended, EndDeviceError> {
        if self.is_late() {
            return Ok(Ended::TooLate);
        }
        let files = self.files();
        let noted = files.claim_file()?.stop_goes_out();
        noted.map_err(|error| files.claim_failed(&error))?;
        let may_go = (self.before_stop)().map_err(|error| EndDeviceError::BeforeStop {
            errno: errno(&error),
        });
        // The hook can take longer than what was left.
        if may_go.is_err() || self.is_late() {
            self.stop_ended()?;
            // The caller has noted a stop by now, so it has to be told that
            // none went out.
            return may_go.map(|()| Ended::HeldBack);
        }
        self.out = true;
        let stopped = timeout_at(self.deadline, self.ctrl.stop_dev()).await;
        let ended = self.ended(stopped);
        self.stopped |= matches!(ended, Ok(Ended::Well));
        if !self.out {
            self.stop_ended()?;
        }
        ended
    }

    fn stop_ended(&self) -> Result<(), EndDeviceError> {
        let files = self.files();
        let noted = files.claim_file()?.stop_ended();
        noted.map_err(|error| files.claim_failed(&error))
    }

    /// How the command ended that `self.out` stands for.
    fn ended(
        &mut self,
        ended: Result<Result<(), CtrlError>, tokio::time::error::Elapsed>,
    ) -> Result<Ended, EndDeviceError> {
        let ended = match ended {
            Err(_) => return Ok(Ended::NoAnswer),
            Ok(Err(CtrlError::Lost { .. })) => return Ok(Ended::NoAnswer),
            Ok(ended) => ended,
        };
        self.out = false;
        match ended {
            Ok(()) => Ok(Ended::Well),
            Err(CtrlError::NoAsyncDelete { dev_id }) => {
                Err(EndDeviceError::NoAsyncDelete { dev_id })
            }
            Err(error @ CtrlError::Request { .. }) if error.errno() == Some(libc::ENODEV) => {
                Ok(Ended::NoDevice)
            }
            Err(error) => Err(failed(&error, CtrlOp::StopDev)),
        }
    }
}

/// A command that was refused, or not sent. `op` names it when the error does
/// not.
fn failed(error: &CtrlError, op: CtrlOp) -> EndDeviceError {
    match error {
        CtrlError::Request { op, source } => EndDeviceError::Refused {
            op: *op,
            errno: errno(source),
        },
        CtrlError::Submit { op, source } => EndDeviceError::NotSent {
            op: *op,
            errno: source.raw_os_error(),
        },
        CtrlError::ServedHere { dev_id, .. } => EndDeviceError::ServedHere { dev_id: *dev_id },
        CtrlError::NoDevice { op } => EndDeviceError::NotSent {
            op: *op,
            errno: None,
        },
        error => EndDeviceError::NotSent {
            op,
            errno: error.errno(),
        },
    }
}

#[cfg(test)]
mod added_tests;
