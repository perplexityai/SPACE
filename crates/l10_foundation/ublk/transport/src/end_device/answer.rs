//! What [`end_device`](super::end_device) answers.

use std::io;
use std::num::NonZeroU64;
use std::path::PathBuf;

use crate::CtrlOp;

/// What a call of [`end_device`](super::end_device) knows of the device.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub enum DeviceEnd {
    /// No device is at the number, and the server is gone.
    Gone,
    /// No device is at the number, and the server lock of the volume could not
    /// be opened, so nothing shows that no server is about to add one. Take it
    /// for [`DeviceEnd::Gone`] only where no server of the volume can add a
    /// device: it has ended, or has already added the device that was asked about.
    GoneUnlocked,
    /// The number `dev_id` has a device of another owner, whose tag is
    /// `owner_tag`, and the server of the caller's volume is gone, unless the
    /// server lock could not be opened: then nothing shows it. Nothing was
    /// sent to that device. The number is not free, and a new call answers the
    /// same while that device is there.
    ///
    /// Do not take this for [`DeviceEnd::Gone`] before you have looked: check
    /// that the number and the tag of the call are those that the device was
    /// added with. If one of them is wrong, this says nothing of the caller's
    /// device, which may be there with a stop at work, and each note stays.
    ///
    /// If both are right, the caller's device is over as at `Gone`, and with it
    /// each stop and delete of it, so the caller takes out its notes as there.
    /// The driver gives a number to a new device only when the last holder of
    /// the old one is gone, and a command that runs is such a holder
    /// (`ublk_get_device_from_id`, `ublk_cdev_rel`; read, not run).
    OtherOwner { dev_id: u32, owner_tag: NonZeroU64 },
    /// The driver accepted the delete, and someone still holds the disk open.
    /// No new open works. The number is not free. Call again: the delete is
    /// not sent a second time.
    StoppedNotFreed,
    /// Kill the server of the device and wait, with a limit, until it is
    /// reaped. Then call again from a new process. The delete was not sent.
    ///
    /// A device with recovery whose server is killed before its stop ended is
    /// [`DeviceEnd::WaitsForRecovery`] at the next call.
    ///
    /// The kill is asked for once. A killed server that is not reaped still
    /// holds its lock and cannot be told from one that works, so a later call
    /// answers the same: read it through [`DeviceEnd::after_kill`].
    KillServer(KillReason),
    /// `STOP_DEV` for the device `dev_id` was sent and has not ended: this call
    /// waited its limit for it, or lost its answer, or another process still
    /// has one out, or the caller's note of one stands and the device is not
    /// dead ([`end_device_after_stop`](super::end_device_after_stop)).
    /// No delete was sent, and none is sent by a later call before a
    /// `STOP_DEV` is answered. There is no way to force one: a delete would
    /// wait too, and hold up each add and delete of the machine.
    ///
    /// Keep the number, and give it and the volume to nobody. With
    /// `kill_server` the server is not shown gone: kill it once, and not the
    /// process that sent the stop, wait for it with a limit, and call again
    /// from a new process. The stop ends when the driver has the requests of
    /// the server back. Without it nothing is left to do but to call again
    /// later. A call sends no second stop while the first is out.
    Stuck { dev_id: u32, kill_server: bool },
    /// The device `dev_id` waits for a server that recovers it, or will when
    /// the driver has seen that its server ended. The driver keeps the writes
    /// that were not answered for that server, and a stop would fail them: the
    /// data would be lost. So this call sent no stop and no delete. Also a live
    /// device with recovery whose server is not the one that the caller named.
    ///
    /// Recover the device. Only an explicit end of the volume gives them up:
    /// [`give_up_device`](super::give_up_device).
    WaitsForRecovery { dev_id: u32 },
    /// The device `dev_id` has recovery and reads live with another server
    /// than the one that the caller named. A successor may serve it, or the
    /// caller's record is old. No stop and no delete was sent, by
    /// [`give_up_device`](super::give_up_device) neither. Read the server of
    /// the volume again, and call again with it.
    OtherServer { dev_id: u32 },
    /// Another call holds the claim of the volume. This one sent nothing.
    /// Call again.
    Busy,
    /// A step did not end by the limit, or its end was lost, and the server is
    /// not what holds it up; or the device was not dead after a stop that was
    /// answered. The volume stays held. Let the process of the
    /// call end and call again from a new one; do not kill a server for it.
    NotKnown,
}

impl DeviceEnd {
    /// The answer of a call that was made after the server was killed. The
    /// kill was all that could be done for the server, so
    /// [`DeviceEnd::KillServer`] is [`DeviceEnd::NotKnown`] then: its process
    /// was not reaped, and the volume stays held, at the worst until the
    /// machine restarts. [`DeviceEnd::Stuck`] stays, and asks for no kill.
    /// Each other answer stays as it is.
    pub fn after_kill(self) -> Self {
        match self {
            Self::KillServer(_) => Self::NotKnown,
            Self::Stuck { dev_id, .. } => Self::Stuck {
                dev_id,
                kill_server: false,
            },
            ended => ended,
        }
    }
}

/// Why the server has to be killed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KillReason {
    /// The server told a queue failure, so nothing was sent.
    FailureTold,
    /// The stop ended, or there was nothing to stop, and the server process
    /// was still there at the limit.
    ServerLives,
}

/// Why [`end_device`](super::end_device), or one of the two calls like it,
/// stopped with no answer. What it sent before has ended.
///
/// Read each of these as "not known", and never as gone: the device may still
/// be there, stopped or not, and the volume stays held. When the note before the
/// delete fails, for one, `STOP_DEV` was answered, and the call is
/// [`EndDeviceError::Claim`] with a stopped device that is still there.
///
/// Call again, from a new process: only [`DeviceEnd::Gone`] says that the
/// device is gone, and [`DeviceEnd::OtherOwner`] under its condition. A call does not get further while the cause stands. These
/// causes do not pass by themselves:
///
/// - [`EndDeviceError::WriteFile`]: the path is wrong, or its folder is lost.
/// - [`EndDeviceError::ClaimDir`] and [`EndDeviceError::ClaimElsewhere`]: the
///   folder of the call is not the one of the server, or not a good one.
/// - [`EndDeviceError::NoServerLockFile`] and [`EndDeviceError::NoClaimRecord`]:
///   see there who may go on.
/// - [`EndDeviceError::ClaimMissing`]: only a restart of the machine helps.
/// - [`EndDeviceError::ClaimDamaged`]: this crate does not repair the file.
/// - [`EndDeviceError::NoOwnerTag`]: the device at the number is not one that
///   this crate added.
/// - [`EndDeviceError::ServedHere`]: only another process can end the device.
/// - [`EndDeviceError::NoAsyncDelete`]: this driver never deletes the device.
/// - An errno that says so, such as `EPERM`, or `ENOENT` of the control device.
///
/// An error of the claim file can also come after the delete was sent. If the
/// driver accepted it, a later call is [`DeviceEnd::NotKnown`] until the device
/// is gone. If the driver refused it and the note of it was not taken out, each
/// later call of the same boot is `NotKnown` and sends no delete: the device
/// then stays until the machine restarts.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum EndDeviceError {
    /// The control device did not open. Nothing was sent.
    #[error("failed to open {}: errno {errno}", path.display())]
    ControlOpen { path: PathBuf, errno: i32 },
    /// The folder of the write file was not resolved. The write file itself
    /// may be missing, and is never the reason. Nothing was sent.
    #[error("failed to resolve the folder of {}: errno {errno}", path.display())]
    WriteFile { path: PathBuf, errno: i32 },
    /// The device of this owner is there and the lock file of the server is not, so
    /// nothing shows whether a server lives. Only a read was sent. Someone removed
    /// the file, or the target never writes and has none. Only who has reaped every
    /// server of the volume may go on: take
    /// [`ServerLock::take`](crate::ServerLock::take) in a process that then ends,
    /// and call again.
    #[error("there is no server lock file {}", path.display())]
    NoServerLockFile { path: PathBuf },
    /// The device of this owner is there, and in the lock file at `path` no
    /// server of this boot recorded its claim file, so nothing shows which
    /// folder it used. Only a read was sent. The way on is that of
    /// [`EndDeviceError::NoServerLockFile`].
    #[error("no claim file is recorded in the server lock file {}", path.display())]
    NoClaimRecord { path: PathBuf },
    /// `claim_dir` is missing, not a folder (`ENOTDIR`), or not one of the
    /// effective user that no other can write (`EPERM`). Nothing was sent.
    #[error("the claim folder {} is refused: errno {errno}", path.display())]
    ClaimDir { path: PathBuf, errno: i32 },
    /// The server of the volume recorded another claim file, at `path`: it had
    /// another `claim_dir`, or another path of the write file. Nothing was
    /// sent. Call again with the folder of `path`.
    #[error("the claim file of the volume is {}, not in the folder of this call", path.display())]
    ClaimElsewhere { path: PathBuf },
    /// The server of the volume made its claim file at `path` in this boot, and
    /// it is not there. A call that has a command out can still hold the file
    /// that was removed. Nothing was sent and no file is made, and no call goes
    /// on until the machine has restarted.
    #[error("the claim file {} was removed since the machine started", path.display())]
    ClaimMissing { path: PathBuf },
    /// The lock file of the server was not opened, locked or read.
    #[error("the server lock file {} failed: errno {errno}", path.display())]
    ServerLockFile { path: PathBuf, errno: i32 },
    /// The lock file or the claim file was replaced or removed meanwhile.
    #[error("the file {} was replaced or removed after it was opened", path.display())]
    Replaced { path: PathBuf },
    /// The claim file was not opened, locked, read or written. A command that
    /// has to be noted first was not sent, if it was that note which failed.
    #[error("the claim file {} failed: errno {errno}", path.display())]
    Claim { path: PathBuf, errno: i32 },
    /// The claim file holds what this crate did not write. Nothing was sent
    /// that deletes, unless the file was damaged while this call ran.
    #[error("the claim file {} is damaged", path.display())]
    ClaimDamaged { path: PathBuf },
    /// `before_stop` of the caller failed, so that `STOP_DEV` was not sent, and
    /// no delete.
    #[error("the caller's step before STOP_DEV failed, which was not sent: errno {errno}")]
    BeforeStop { errno: i32 },
    /// The device has no owner tag. Nothing was sent that changes it.
    #[error("device {dev_id} has no owner tag")]
    NoOwnerTag { dev_id: u32 },
    /// This process serves the device: another process has to end it. Nothing
    /// was sent.
    #[error("device {dev_id} is served by this process, which may not end it")]
    ServedHere { dev_id: u32 },
    /// A command did not reach the kernel.
    #[error("{op} was not sent: errno {errno:?}")]
    NotSent { op: CtrlOp, errno: Option<i32> },
    /// The kernel refused a command.
    #[error("{op} was refused: errno {errno}")]
    Refused { op: CtrlOp, errno: i32 },
    /// The driver does not know `DEL_DEV_ASYNC`. The device is stopped and not
    /// deleted.
    #[error("the driver has no DEL_DEV_ASYNC: device {dev_id} is not deleted")]
    NoAsyncDelete { dev_id: u32 },
}

/// The errno of `error`, or `EIO` for one that has none.
pub(super) fn errno(error: &io::Error) -> i32 {
    error.raw_os_error().unwrap_or(libc::EIO)
}
