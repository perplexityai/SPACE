//! Makes the ext4 file system on the block device that serves a volume.
//!
//! Linux only.

#![cfg(target_os = "linux")]

use std::{
    path::{Path, PathBuf},
    process::{Child, ExitStatus},
    sync::mpsc::{self, RecvTimeoutError},
    thread,
    time::{Duration, Instant},
};

use uuid::Uuid;

mod check;
mod child;
mod helper;
mod make;
mod superblock;

pub use helper::{
    HELPER, HelperCall, helper_answer, helper_asks, make_in_helper, run_helper, tell_helper,
};
pub use superblock::ReadBack;

const SYS_BLOCK: &str = "/sys/dev/block";
const MOUNTS: &str = "/proc/self/mountinfo";
/// How long after the limit the caller still waits for a killed tool to go.
const KILL_GRACE: Duration = Duration::from_secs(2);
/// Keeps the deadline arithmetic in range.
const MAX_TIME_LIMIT: Duration = Duration::from_secs(24 * 60 * 60);

/// The oldest `mke2fs` that knows every option of a make, as major and minor.
pub const OLDEST_MKE2FS: (u32, u32) = (1, 47);

/// The version that `mke2fs -V` of `program` says, as major and minor. Blocks
/// for at most `limit`, unless the program cannot be killed.
///
/// # Errors
///
/// The program could not be run, failed, did not end in time, or said no
/// version.
pub fn mke2fs_version(program: &Path, limit: Duration) -> Result<(u32, u32), MkfsError> {
    make::mke2fs_version(
        program,
        Instant::now() + limit.min(MAX_TIME_LIMIT),
        Child::kill,
    )
}

/// The served device of a new write file.
///
/// Holding one means the caller has promised two things.
///
/// - Every byte of the device reads zero: it is served from a write file created
///   empty for this one make, with no layer below it, never made, mounted or
///   written before.
/// - The caller holds the volume's record on the node, and that record says NOT
///   MADE when the caller builds the value.
///
/// The constructor cannot enforce either. The file system is made without
/// zeroing the storage, and no check made here finds old bytes behind the first
/// 1 MiB.
#[derive(Debug)]
pub struct NewWriteFile {
    path: PathBuf,
    major: u32,
    minor: u32,
    device_id: u32,
    size_bytes: u64,
    owner_tag: u64,
}

impl NewWriteFile {
    /// States the promise of [`NewWriteFile`] on the type. Only the node's make
    /// serve may call this.
    #[must_use]
    pub fn of_a_new_make_serve(
        path: impl Into<PathBuf>,
        major: u32,
        minor: u32,
        device_id: u32,
        size_bytes: u64,
        owner_tag: u64,
    ) -> Self {
        Self {
            path: path.into(),
            major,
            minor,
            device_id,
            size_bytes,
            owner_tag,
        }
    }

    /// What the serve of this make serves.
    #[must_use]
    pub fn served(&self) -> Served {
        Served {
            major: self.major,
            minor: self.minor,
            device_id: self.device_id,
            owner_tag: self.owner_tag,
        }
    }
}

/// What a serve says it serves now. The owner tag cannot be read from the block
/// device, so only the serve can tell.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Served {
    pub major: u32,
    pub minor: u32,
    pub device_id: u32,
    pub owner_tag: u64,
}

/// The two points at which the serve is asked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Asked {
    /// Immediately before mke2fs: nothing has been written.
    BeforeMake,
    /// After the read-back and e2fsck, immediately before the answer.
    BeforeMade,
}

/// The file system to make, the tools that make and check it, and the limit.
#[derive(Debug, Clone)]
pub struct Wanted {
    pub uuid: Uuid,
    pub root_uid: u32,
    pub root_gid: u32,
    /// The program itself, not a wrapper script: only the process started here
    /// is killed with this one.
    pub mke2fs: PathBuf,
    /// The program itself, as for `mke2fs`.
    pub e2fsck: PathBuf,
    /// For the whole call.
    pub time_limit: Duration,
}

/// The file system was made, read back and checked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Made {
    pub blocks: u64,
}

/// The tool a failure is about.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tool {
    Mke2fs,
    E2fsck,
}

/// The work did not end in time and goes on in its own thread.
///
/// The volume must be treated as not made, and a late success is thrown away.
/// Its device and write file may not be thrown away until
/// [`StillRunning::child_ended`] returns true. Dropping the handle stops
/// nothing: the thread still waits for the tool and reaps it, and only the
/// means to ask is lost.
#[must_use = "the device may not be thrown away until the child has ended"]
pub struct StillRunning {
    ended: Box<dyn FnMut() -> bool + Send + Sync>,
}

impl std::fmt::Debug for StillRunning {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("StillRunning")
    }
}

impl StillRunning {
    /// Work that is elsewhere: `ended` says, without blocking, whether it is
    /// gone.
    pub fn until(ended: impl FnMut() -> bool + Send + Sync + 'static) -> Self {
        Self {
            ended: Box::new(ended),
        }
    }

    /// Without blocking: whether the tool is gone and reaped, and this process
    /// is done with the device.
    pub fn child_ended(&mut self) -> bool {
        (self.ended)()
    }
}

impl Drop for StillRunning {
    fn drop(&mut self) {
        if !(self.ended)() {
            tracing::warn!("gave up asking about a file system make that is still running");
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum MkfsError {
    #[error("{path} is not named ublkb{device_id}")]
    Name { path: PathBuf, device_id: u32 },
    #[error("{size_bytes} bytes is not a whole, non-zero number of 4096 byte blocks")]
    SizeNotBlocks { size_bytes: u64 },
    #[error("{0} is a symbolic link")]
    SymbolicLink(PathBuf),
    #[error("{0} is not a block device")]
    NotBlockDevice(PathBuf),
    #[error("the device is {major}:{minor}, not the one asked for")]
    WrongDeviceNumber { major: u32, minor: u32 },
    #[error("the device is a partition")]
    Partition,
    #[error("the device is mounted")]
    Mounted,
    #[error("the device is claimed by another user")]
    Claimed,
    #[error("the device holds {found} bytes, not {wanted}")]
    WrongSize { found: u64, wanted: u64 },
    #[error("byte {offset} is not zero")]
    NotZero { offset: u64 },
    #[error("could not {step}")]
    Io {
        step: &'static str,
        #[source]
        source: std::io::Error,
    },
    /// A tool is missing or cannot be run. The device was not touched.
    #[error("{tool:?} could not be run")]
    ToolNotRunnable {
        tool: Tool,
        #[source]
        source: std::io::Error,
    },
    #[error("mke2fs did not say its version: {0}")]
    NoVersion(String),
    #[error(
        "mke2fs {}.{} is older than {}.{}, which a make needs",
        found.0, found.1, OLDEST_MKE2FS.0, OLDEST_MKE2FS.1
    )]
    TooOld { found: (u32, u32) },
    /// A tool failed its trial run, for mke2fs one with every option of the
    /// real run. The device was not touched.
    #[error("{tool:?} failed a trial run with {status}: {output}")]
    ToolRefused {
        tool: Tool,
        status: ExitStatus,
        output: String,
    },
    #[error("asked {at:?}, the serve answered {served:?}")]
    NotStillServed { at: Asked, served: Option<Served> },
    #[error("asked {at:?}, the path no longer names the block device")]
    PathChanged { at: Asked },
    /// mke2fs ran and failed.
    #[error("mke2fs failed with {status}: {output}")]
    MakeFailed { status: ExitStatus, output: String },
    /// e2fsck did not exit with 0 on the new file system.
    #[error("e2fsck refused the new file system with {status}: {output}")]
    CheckFailed { status: ExitStatus, output: String },
    #[error("the superblock read back is wrong: {0}")]
    NotReadBack(ReadBack),
    /// A trial run did not end in time and was killed.
    #[error("the trial run of {0:?} did not end in time; the device was not touched")]
    TrialTimedOut(Tool),
    /// The time limit passed: a tool was killed or not started, or the last
    /// answer of the serve came too late, which is told as `E2fsck`, the last
    /// tool. Not known whether the file system was made: treat it as not made.
    /// No tool is left running.
    #[error("the time limit passed at the {0:?} step")]
    TimedOut(Tool),
    /// Not known whether the file system was made, and work goes on.
    #[error("the time limit passed and the work is still running")]
    NotKnownStillRunning(StillRunning),
    /// The make of another process failed, or gave no answer. What was
    /// written is not known: treat the file system as not made.
    #[error("the make failed: {0}")]
    InHelper(String),
    #[error("the thread that made the file system was lost")]
    WorkerLost,
}

fn io(step: &'static str) -> impl FnOnce(std::io::Error) -> MkfsError {
    move |source| MkfsError::Io { step, source }
}

/// Makes the file system on the device of a new write file. Blocks for at most
/// the time limit and a short grace.
///
/// `still_served` says what the serve serves now. It is asked on the thread that
/// does the work, immediately before mke2fs and again immediately before `Ok`.
///
/// # Errors
///
/// After any error the volume must be treated as not made, and a late success is
/// thrown away. See [`MkfsError::NotKnownStillRunning`] for the one error that
/// leaves work behind.
///
/// Every refusal but one at [`Asked::BeforeMade`] comes before the first write;
/// after that one the volume must be treated as not made. After that one, and
/// after any error that is not a refusal, the write file is never used for a
/// second make. A caller that cannot tell which it got does not use it again.
///
/// The process's file size limit (`RLIMIT_FSIZE`) must not be below the size of
/// the device. The trial run sizes a file in memory to it, and below that the
/// kernel ends this process with `SIGXFSZ`.
///
/// The kernel kills a tool if this process dies, but killed is not gone: a tool
/// stuck in the kernel can outlive this process. An exclusive open of the device
/// does not prove that an earlier attempt is over: after a restart the caller
/// must prove that it is, or fence it off.
pub fn make_file_system(
    file: NewWriteFile,
    wanted: Wanted,
    still_served: impl FnMut() -> Option<Served> + Send + 'static,
) -> Result<Made, MkfsError> {
    let deadline = Instant::now() + wanted.time_limit.min(MAX_TIME_LIMIT);
    make_until(file, wanted, deadline, still_served)
}

/// [`make_file_system`] to a deadline that is set already, in place of
/// [`Wanted::time_limit`].
fn make_until(
    file: NewWriteFile,
    wanted: Wanted,
    deadline: Instant,
    mut still_served: impl FnMut() -> Option<Served> + Send + 'static,
) -> Result<Made, MkfsError> {
    let left = deadline.saturating_duration_since(Instant::now());
    bounded(left.saturating_add(KILL_GRACE), move || {
        check::check_request(&file)?;
        let args = make::mke2fs_args(&wanted);
        make::check_tools(&wanted, file.size_bytes, &args, deadline, Child::kill)?;
        let device = check::open_new_device(&file, Path::new(SYS_BLOCK), Path::new(MOUNTS))?;
        let serve = check::Serve {
            file: &file,
            ask: &mut still_served,
            number_at: &mut check::block_number,
        };
        make::make_and_read_back(&device, serve, &wanted, deadline, Child::kill)
    })
}

/// Runs the work on its own thread, so that neither a tool that cannot be
/// killed nor a device that does not answer can hold the caller.
fn bounded(
    wait: Duration,
    work: impl FnOnce() -> Result<Made, MkfsError> + Send + 'static,
) -> Result<Made, MkfsError> {
    let (send, receive) = mpsc::channel();
    let worker = thread::Builder::new()
        .name("mkfs".to_owned())
        .spawn(move || {
            if send.send(work()).is_err() {
                tracing::warn!("a file system make ended after its caller stopped waiting");
            }
        })
        .map_err(io("start a thread"))?;
    match receive.recv_timeout(wait) {
        Ok(result) => result,
        Err(RecvTimeoutError::Timeout) => Err(MkfsError::NotKnownStillRunning(
            StillRunning::until(move || worker.is_finished()),
        )),
        Err(RecvTimeoutError::Disconnected) => Err(MkfsError::WorkerLost),
    }
}
