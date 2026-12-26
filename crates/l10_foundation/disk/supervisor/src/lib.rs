//! The supervisor of the ublk-mgr programs of volumes, as a library that a
//! service holds in its own process.
//!
//! One ublk-mgr program serves one volume as a block device. At its start
//! the [`Supervisor`] removes the volume directories of another boot that
//! cannot hold the only copy of anything, and reports the others. To
//! serve a volume it writes the volume's record, asks the [`Host`] to start
//! the program, waits until the program says that it serves, and answers
//! the device's [`Endpoint`]. It stops a program on request, and after a
//! restart of its own process it reads the records to learn what is there.
//! After a [`Supervisor::close`] that answers `Ok` it writes nothing more,
//! so that a process can give the volumes over to another one.
//!
//! For each volume that it serves, the supervisor holds the device open and
//! syncs it on request: [`Supervisor::sync_device`]. [`Supervisor::state`]
//! and [`Supervisor::changes`] say how far each volume is. A stop, a forget
//! and a serve that starts again end the device through [`Devices::end`].
//!
//! The crate starts no process. The caller gives its fills as [`Parts`]:
//! [`Host`] starts and ends a program, [`Devices`] names and ends a block device,
//! [`OwnerTags`] gives the tag of a new device, and [`DeviceSync`] opens and
//! syncs a device; [`ThreadSync`] is its fill for a device's node.
//! [`SealUndo`] undoes a seal whose program is gone.
//! [`control::Control`] is the call to one program; its fill
//! [`control::SocketControl`] and the serving side of the same protocol are
//! in [`control`].
//!
//! Every path and every limit comes from the [`Config`]. The crate reads
//! no clock but tokio's, and `/proc/uptime` for the time of a recovery.
//!
//! The crate does not check a volume's health in the background and
//! restarts no program. It holds the state of each volume in one entry so
//! that such a task can be added.

use std::path::PathBuf;
use std::time::Duration;

use async_trait::async_trait;
use pplx_space_disk_record::{Phase, RecordError};
use tokio::time::{Instant, timeout_at};
use uuid::Uuid;

pub mod control;
mod metrics;
mod replace;
mod scan;
#[cfg(test)]
mod stand_in;
mod supervisor;
mod sweep;
mod switch;
mod sync;
mod undo;

/// What a seal of a volume answers its caller, see
/// [`Supervisor::switch_write_file`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Sealed {
    /// The write file is a sealed layer, and a new one takes the writes.
    Layer {
        /// The ID of the sealed layer.
        layer: uuid::Uuid,
        /// The length of its data file in bytes.
        length: u64,
    },
    /// The write file took no write, so there is no new layer.
    NothingWritten,
    /// The program held no writes for the seal, as after a go-on of the
    /// same ID. Writes went on, and nothing was sealed.
    HoldRanOut,
    /// The seal failed in the switch and was undone well. Nothing was sealed
    /// and the volume goes on with its write file. A suspend that asked for
    /// the seal is refused, and the guest runs.
    Undone,
    /// The volume must not go on, with this reason. Its files stay.
    Failed(pplx_space_disk_record::FailReason),
}

pub use replace::{Count, Counted, Rested};
pub use scan::{ReadError, SealedLayer, Unreadable, VolumeInfo, VolumeList};
pub use supervisor::{
    DeviceEnd, ForgetMode, Found, LastFlush, OpenReport, Parts, StopMode, StopOutcome, Stopped,
    Supervisor, VolumeSpec, VolumeState,
};
pub use sweep::{Kept, KeptReason, Left, StartReport};
pub use sync::{DeviceSync, HeldDevice, Synced, ThreadSync};
pub use undo::{FileHeader, Mismatch, SealUndo, UndoError};

/// The default of [`Config::start_limit`].
pub const DEFAULT_START_LIMIT: Duration = Duration::from_secs(30);
/// The default of [`Config::control_limit`].
pub const DEFAULT_CONTROL_LIMIT: Duration = Duration::from_secs(10);
/// The default of [`Config::stop_limit`].
pub const DEFAULT_STOP_LIMIT: Duration = Duration::from_secs(30);
/// The default of [`Config::device_limit`].
pub const DEFAULT_DEVICE_LIMIT: Duration = Duration::from_secs(10);
/// The default of [`Config::health_pause`].
pub const DEFAULT_HEALTH_PAUSE: Duration = Duration::from_millis(100);

/// The instant that is `limit` after now. `None` when the clock has no
/// such instant; that is no deadline. [`Duration::MAX`] is "no limit".
pub(crate) fn after(limit: Duration) -> Option<Instant> {
    Instant::now().checked_add(limit)
}

/// Runs `call` until `deadline`. `None` means that the deadline came first.
pub(crate) async fn within<T>(
    deadline: Option<Instant>,
    call: impl Future<Output = T>,
) -> Option<T> {
    match deadline {
        Some(deadline) => timeout_at(deadline, call).await.ok(),
        None => Some(call.await),
    }
}

/// The settings of a [`Supervisor`]. The crate has no default path.
/// [`Duration::MAX`] as a limit means no limit.
#[derive(Debug, Clone)]
pub struct Config {
    /// The directory that holds one directory for each volume, named by
    /// the volume's ID in lower case with hyphens. It must exist.
    pub volumes_root: PathBuf,
    /// The directory of the control sockets: `<run root>/<volume ID>.sock`.
    pub run_root: PathBuf,
    /// The boot of the host. A record of another boot is not a volume.
    pub boot_id: String,
    /// The first device ID that the supervisor gives to a volume.
    pub first_device_id: u32,
    /// How many device IDs it gives, from the first one up.
    pub device_id_count: u32,
    /// How long a program has to say that it serves, from its start.
    pub start_limit: Duration,
    /// How long one call to a program may take.
    pub control_limit: Duration,
    /// How long a clean stop may take before the program is killed, and
    /// how long the kill may take.
    pub stop_limit: Duration,
    /// How long a verb waits for the end of a device.
    pub device_limit: Duration,
    /// The pause between two health calls of one start.
    pub health_pause: Duration,
    /// How long [`Supervisor::close`] waits, in all, for the writes that it
    /// makes and for the step that writes. It has no default. A limit that
    /// is shorter than the longest step can make a close an error.
    pub close_limit: Duration,
}

impl Config {
    /// The settings, with the default for every limit but the close's.
    pub fn new(
        volumes_root: PathBuf,
        run_root: PathBuf,
        boot_id: String,
        first_device_id: u32,
        device_id_count: u32,
        close_limit: Duration,
    ) -> Self {
        Self {
            volumes_root,
            run_root,
            boot_id,
            first_device_id,
            device_id_count,
            start_limit: DEFAULT_START_LIMIT,
            control_limit: DEFAULT_CONTROL_LIMIT,
            stop_limit: DEFAULT_STOP_LIMIT,
            device_limit: DEFAULT_DEVICE_LIMIT,
            health_pause: DEFAULT_HEALTH_PAUSE,
            close_limit,
        }
    }

    /// The control socket of a volume's program.
    pub fn socket_of(&self, volume: Uuid) -> PathBuf {
        self.run_root.join(format!("{volume}.sock"))
    }

    /// The directory of a volume.
    pub fn directory_of(&self, volume: Uuid) -> PathBuf {
        self.volumes_root.join(volume.to_string())
    }

    fn check(&self) -> Result<(), Error> {
        let limits = [
            self.start_limit,
            self.control_limit,
            self.stop_limit,
            self.device_limit,
            self.health_pause,
            self.close_limit,
        ];
        let socket = self.socket_of(Uuid::nil());
        let wrong = if !self.volumes_root.is_absolute() || !self.run_root.is_absolute() {
            "a root is not an absolute path"
        } else if std::os::unix::net::SocketAddr::from_pathname(socket).is_err() {
            "the run root is too long for a socket path"
        } else if self.boot_id.is_empty() {
            "the boot ID is empty"
        } else if self.device_id_count == 0 {
            "the count of device IDs is zero"
        } else if self
            .first_device_id
            .checked_add(self.device_id_count)
            .is_none()
        {
            "the device IDs pass the largest number"
        } else if limits.contains(&Duration::ZERO) {
            "a limit is zero"
        } else {
            return Ok(());
        };
        Err(Error::Config(wrong))
    }
}

/// The error of a fill of [`Host`] or [`Devices`].
pub type FillError = Box<dyn std::error::Error + Send + Sync>;

/// What a [`Host`] needs to start the ublk-mgr program of one volume. It
/// fits a program that a system service manager starts and a launch by
/// another process alike.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MgrSpec {
    /// The volume that the program serves.
    pub volume: Uuid,
    /// The volume's directory, with its record.
    pub directory: PathBuf,
    /// The path of the program's control socket.
    pub socket: PathBuf,
    /// The ID of the device that the program makes.
    pub device_id: u32,
    /// The tag that the program gives the device.
    pub owner_tag: u64,
    /// The boot of the host.
    pub boot_id: String,
}

/// Whether the program of a volume is there.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HostState {
    /// The program runs.
    Running,
    /// No program of the volume runs.
    Gone,
}

/// Starts and ends the ublk-mgr program of a volume. How many processes
/// that takes is the fill's matter.
#[async_trait]
pub trait Host: Send + Sync {
    /// Starts the program. A program that already runs is `Ok`.
    async fn start(&self, spec: &MgrSpec) -> Result<(), FillError>;
    /// Ends the program, with a kill when `kill` is set. `Ok` means that
    /// the program is gone; a program shown not to be there is `Ok`.
    ///
    /// Gone, here and in [`Host::state`], is the whole process: a wait for
    /// it has returned, or its pidfd reads as ended. A kill that was only
    /// sent, a free lock of the server and a dead device do not show it.
    /// No other process may share its io_uring. After this the supervisor
    /// takes another's device at the program's number to mean that ours is
    /// gone, since an add of the program can no longer run. A host that
    /// cannot show it answers an error: then nothing is known and the call
    /// is asked again. After a restart of its caller, a host either shows
    /// it by a pid, start time and boot ID that it kept itself, or answers
    /// that error.
    async fn stop(&self, volume: Uuid, kill: bool) -> Result<(), FillError>;
    /// Whether the program runs. It is told by the program's process and
    /// never by the state of its device, which can read live when no
    /// process serves it.
    async fn state(&self, volume: Uuid) -> Result<HostState, FillError>;
}

/// Where a served volume is: its block device.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Endpoint {
    /// The path of the block device.
    pub path: PathBuf,
    /// The device's major number.
    pub major: u32,
    /// The device's minor number.
    pub minor: u32,
}

/// Names the block device of a device ID, and ends it.
#[async_trait]
pub trait Devices: Send + Sync {
    /// The device's path and numbers, read from the fill's own open of it.
    async fn number(&self, device_id: u32) -> Result<Endpoint, FillError>;
    /// Ends the device `device_id` if it has the tag `owner_tag`. The fill
    /// compares the tag before it ends anything.
    ///
    /// [`Ended::Ended`] says that the device is gone: the fill has seen it
    /// gone. A device that reads dead still stands and holds its ID, and is
    /// ended like any other.
    ///
    /// A plain delete of a device waits for the last close of its disk, and
    /// another process can keep it open without limit. A real fill must use
    /// a delete that does not wait for the last close. It must not block the
    /// thread that polls it. The supervisor runs the call in a task of its
    /// own and waits for it at most [`Config::device_limit`].
    /// The call must resolve only when its delete has ended, with no limit of
    /// its own that answers earlier: while it runs the supervisor starts no
    /// second delete of the device, and after its answer it may.
    async fn end(&self, device_id: u32, owner_tag: u64) -> Result<Ended, FillError>;
}

/// What [`Devices::end`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ended {
    /// The device is ended.
    Ended,
    /// There was no device of this ID.
    NotThere,
    /// The device has another tag. Nothing was ended.
    NotOurs,
    /// The delete was asked for, and another process still holds the device.
    /// The volume stays held, and a later call asks again.
    StillHeld,
    /// Whether the device is gone is not known. The volume stays held, and it
    /// is served nowhere until a later call says that the device is gone.
    NotKnown,
}

/// The source of the tags that mark whose device a device is.
pub trait OwnerTags: Send + Sync {
    /// A tag for a new device. With an error the serve is refused before
    /// anything is written.
    fn next(&self) -> Result<u64, FillError>;
}

/// What [`Error::StartFailed`] adds for a record that is at rest.
fn new_write_file(at_rest: bool) -> &'static str {
    match at_rest {
        true => "; the record is at rest, so the next serve needs a new write file",
        false => "",
    }
}

/// Why the start of a volume's program failed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum StartFailure {
    /// The host did not start the program.
    #[error("the host did not start the program: {0}")]
    Host(String),
    /// The program did not say that it serves within the start's limit.
    #[error("the program did not say that it serves; the last call: {last}")]
    NoAnswer {
        /// What the last health call gave.
        last: String,
    },
    /// The program says that it failed.
    #[error("the program failed: {0}")]
    MgrFailed(String),
    /// The program says that another's device has the ID
    /// ([`control::NUMBER_TAKEN`]).
    #[error("another's device has the device ID")]
    NumberTaken,
    /// The program says that it stops.
    #[error("the program stops")]
    MgrStopping,
    /// The program that answers has another device ID or owner tag than
    /// the record.
    #[error("the program answers for device {device_id} with tag {owner_tag}")]
    NotOurs {
        /// The device ID in the program's answer.
        device_id: u32,
        /// The owner tag in the program's answer.
        owner_tag: u64,
    },
    /// The block device could not be named.
    #[error("the block device could not be named: {0}")]
    Devices(String),
    /// The device ID had other numbers after the open than before it.
    #[error("the block device changed during the open: {opened:?}, then {named:?}")]
    Renumbered {
        /// The numbers of the device that was opened.
        opened: (u32, u32),
        /// The numbers of the device ID after the open.
        named: (u32, u32),
    },
    /// The block device could not be opened.
    #[error("the block device could not be opened: {0}")]
    Open(String),
    /// The program sees another block device than the caller's fill.
    #[error("the program sees block device {health:?}, the caller {devices:?}")]
    DeviceNumber {
        /// The major and minor number in the program's answer.
        health: (u32, u32),
        /// The major and minor number that [`Devices`] gave.
        devices: (u32, u32),
    },
    /// The program says that a flush of the volume failed.
    #[error("the program says that a flush failed")]
    FlushFailed,
    /// The record did not move to the serving phase.
    #[error("the record did not move: {0}")]
    Record(String),
}

/// Why a verb is refused for the record that is there.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Why {
    /// The record is of another bind counter.
    OtherBind,
    /// The record is of another holder.
    OtherHolder,
    /// The record is of the same bind counter and differs otherwise.
    OtherSpec,
    /// The record says serving, and its program is gone or answers
    /// otherwise. A rest of a record that still starts is refused with this
    /// too.
    NotLive,
    /// The serving of the record has ended: it stops or it failed, or
    /// another record took its place while a serve waited.
    Ended,
    /// The record is not stopped: it starts or it serves.
    NotStopped,
    /// The record stops, is of another serve and is not at rest. Its write
    /// file may hold writes, so no serve takes its place.
    NotAtRest,
    /// A start failed and its record does not have the mark yet: ask again.
    RestPending,
    /// A layer that the call would leave with no copy is not stored: for a
    /// forget, one with no key; for a removal of the write file and for a new
    /// attach, one that is not marked as stored.
    LayerNotStored,
    /// The record names no layer, so the write file is all that the volume
    /// has. It is not removed. A volume that holds nothing is cleaned by a
    /// delete.
    NoLayer,
    /// The serve does not say that the file system is made, and the record
    /// says that it is. Do not make it again: the file holds the volume.
    FileSystemMade,
    /// The record does not say that the file system is made, so no new attach
    /// takes its place, with this write file or another. The file stays.
    FileSystemNotRecorded,
    /// The write file's last flush is not known to be good, and the caller
    /// of a forget did not say that the volume was deleted.
    FlushNotKnown,
    /// The record is not at rest, so the write file may hold writes that are
    /// in no layer, and the caller of a forget did not say that the volume
    /// was deleted.
    WriteFileNotSealed,
    /// A flush had failed and the record did not say so yet. The record says
    /// it now, and the call removed nothing: ask again, and the same call
    /// goes on.
    JustFailed,
    /// The volume was deleted. Its files are being removed, or they wait
    /// for the next forget when the record could not be marked.
    Deleted,
    /// The volume's directory holds more than its record, and the caller of a
    /// forget did not say that the volume was deleted.
    FilesStand,
    /// A seal of the write file has begun and has not ended.
    SealUnfinished,
    /// The program did not say that no flush had failed: ask again.
    FlushNotSaid,
}

/// Why [`Supervisor::close`] cannot say that every failed flush is in its
/// record and that writing has ended. Calls stay refused; a repeat of the
/// close is safe and looks again.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{}: {unrecorded:?}", close_text(*.writes_ended))]
pub struct CloseError {
    /// The volumes with a failed flush that their record may not say.
    pub unrecorded: Vec<Uuid>,
    /// `false` when a step that writes did not end within
    /// [`Config::close_limit`]. Writes can still happen then, so no other
    /// process may take the volumes over.
    pub writes_ended: bool,
}

fn close_text(writes_ended: bool) -> &'static str {
    if writes_ended {
        "closed, and records may not say a failed flush"
    } else {
        "the close passed its limit, writes can still happen and no other process may take over; \
         records that may not say a failed flush"
    }
}

/// Why a call on a [`Supervisor`] failed.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// A setting is wrong.
    #[error("a setting is wrong: {0}")]
    Config(&'static str),
    /// The volumes root could not be read.
    #[error("the volumes root could not be read")]
    Root(#[source] std::io::Error),
    /// The volume's directory could not be made, or its name could not be
    /// synced.
    #[error("volume {volume}: the directory could not be made")]
    Directory {
        /// The volume.
        volume: Uuid,
        /// The system's error.
        #[source]
        source: std::io::Error,
    },
    /// The source of the owner tags gave none. Nothing was written.
    #[error("volume {volume}: no owner tag")]
    Tag {
        /// The volume.
        volume: Uuid,
        /// The fill's error.
        #[source]
        source: FillError,
    },
    /// The tree of a deleted volume could not be removed. Its record stays,
    /// marked deleted, and the next forget or start goes on with it.
    #[error("volume {volume}: its directory could not be removed")]
    Removal {
        /// The volume.
        volume: Uuid,
        /// What stopped the removal.
        #[source]
        source: std::io::Error,
    },
    /// A call on the volume's record failed.
    #[error("volume {volume}: the record")]
    Record {
        /// The volume.
        volume: Uuid,
        /// The record's error.
        #[source]
        source: RecordError,
    },
    /// The directory holds a record of another boot. It is not a volume;
    /// the call read nothing more of it and changed nothing.
    #[error("volume {volume}: the record is of another boot")]
    OtherBoot {
        /// The volume.
        volume: Uuid,
    },
    /// A serve came without the caller's word that the making of the file
    /// system has ended. Nothing was changed.
    #[error("volume {volume}: no word that the making of the file system has ended")]
    FileSystemNotMade {
        /// The volume.
        volume: Uuid,
    },
    /// The serve gave no serve counter. Nothing was changed.
    #[error("volume {volume}: the serve counter is 0")]
    NoServeCounter {
        /// The volume.
        volume: Uuid,
    },
    /// The record is busy, so a stop is not done. It did not end the
    /// device, which may still run. The stop must be called again.
    #[error(
        "volume {volume}: the record is busy, so the stop is not done; the \
         device was not ended and may still run; call stop again"
    )]
    StopNotDone {
        /// The volume.
        volume: Uuid,
    },
    /// The verb does not fit the record that is there.
    #[error("volume {volume}: refused for the record in phase {phase:?}: {why:?}")]
    Refused {
        /// The volume.
        volume: Uuid,
        /// The phase of the record.
        phase: Phase,
        /// What does not fit.
        why: Why,
    },
    /// Every device ID of the range is held by a record of this boot.
    #[error("volume {volume}: no device ID is free")]
    NoDeviceId {
        /// The volume.
        volume: Uuid,
    },
    /// The start failed and the program was killed. The record says
    /// stopping, unless that change of the record failed too: then it
    /// still says starting, and a stop of the volume moves it. Every file
    /// of the volume is still there.
    #[error("volume {volume}: the start failed: {cause}{}", new_write_file(*at_rest))]
    StartFailed {
        /// The volume.
        volume: Uuid,
        /// Why the start failed.
        cause: StartFailure,
        /// The kill failed too, so the program may still run.
        left_running: bool,
        /// The record is at rest: the same spec is now refused as
        /// [`Why::Ended`], and the next serve gives a new write file.
        at_rest: bool,
    },
    /// The volume has no record.
    #[error("volume {volume}: no record")]
    NoRecord {
        /// The volume.
        volume: Uuid,
    },
    /// The volume's program still runs.
    #[error("volume {volume}: the program still runs")]
    StillRunning {
        /// The volume.
        volume: Uuid,
    },
    /// The host failed.
    #[error("volume {volume}: the host")]
    Host {
        /// The volume.
        volume: Uuid,
        /// The fill's error.
        #[source]
        source: FillError,
    },
    /// The device could not be ended, or it is another's. A serve also
    /// answers this when the end of the old device had no answer in time.
    #[error("volume {volume}: the end of the device")]
    Device {
        /// The volume.
        volume: Uuid,
        /// The fill's error.
        #[source]
        source: FillError,
    },
    /// The program did not take the request.
    #[error("volume {volume}: the program")]
    Control {
        /// The volume.
        volume: Uuid,
        /// The call's error.
        #[source]
        source: control::ControlError,
    },
    /// [`Supervisor::start`] is not done yet.
    #[error("volume {volume}: the start is not done")]
    NotStarted {
        /// The volume.
        volume: Uuid,
    },
    /// The supervisor is closed. The call wrote nothing after the close.
    #[error("the supervisor is closed")]
    Closed,
    /// A task of the supervisor ended early.
    #[error("a task of the supervisor ended early: {0}")]
    Task(String),
}
