// Ported from AgentENV storage/ublk/src/ctrl.rs L12-12 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/ublk/src/ctrl.rs L101-107 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/ublk/src/ctrl.rs L109-163 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/ublk/src/ctrl.rs L173-198 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/ublk/src/ctrl.rs L200-224 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/ublk/src/ctrl.rs L225-595 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
//! The control side of a ublk device: the builder of a control handle, and
//! the control commands of the handle.
//!
//! A command reaches the kernel through a [`CtrlPort`]. [`CtrlRing`] is the
//! ring of [`RingCtrlPort`] that sends it. No test sends a command to the ublk
//! driver; the tests answer the commands.

use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use pplx_space_ublk_uapi as ublk_sys;
use tokio::time::timeout_at;

use crate::served::{self, Ending, InUse, Numbers};
use crate::server_lock::PendingEnd;
use crate::ublk_caps;

pub(crate) const CTRL_PATH: &str = "/dev/ublk-control";

mod control_file;
mod delete;
mod io_buf;
mod port;
pub(crate) mod ring_port;
mod uring_ring;

pub use control_file::CtrlPathError;
pub(crate) use delete::{Deleted, deadline, delete_unstarted, not_known};
pub use io_buf::{IoBufBytes, IoBufBytesError};
use port::ParamsPayload;
pub use port::{CtrlError, CtrlOp, CtrlPort, Held, Payload, PortError};
pub use ring_port::{EndCommand, RingCtrlPort, UringCmdRing};
pub use uring_ring::CtrlRing;

/// Why the control device did not open.
#[derive(Debug, thiserror::Error)]
#[error("failed to open {}", path.display())]
pub struct CtrlOpenError {
    pub path: PathBuf,
    #[source]
    pub source: std::io::Error,
}

/// Opens the control device at `path` for reading and writing.
pub(crate) fn open_ctrl_file(path: &Path) -> Result<std::fs::File, CtrlOpenError> {
    std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .map_err(|source| CtrlOpenError {
            path: path.to_path_buf(),
            source,
        })
}

/// What the number of a device names now.
enum Seen {
    Ours,
    Other,
    Gone,
    /// Not read, or nothing in it tells.
    NotKnown,
}

pub struct UVMUblkCtrlBuilder<'a> {
    name: &'a str,
    nr_queues: u16,
    /// The IO depth of each queue
    depth: u16,
    /// Maximum size of each IO buffer size
    io_buf_bytes: IoBufBytes,
    /// The flags for the ublk device
    ctrl_flags: u64,
    dev_id: u32,
    /// Stored by the kernel in `ublksrv_flags` and returned by GET_DEV_INFO.
    owner_tag: u64,
}

impl<'a> Default for UVMUblkCtrlBuilder<'a> {
    fn default() -> Self {
        Self {
            name: "unknown",
            nr_queues: 1,
            depth: 16,
            io_buf_bytes: IoBufBytes::DEFAULT,
            ctrl_flags: 0,
            dev_id: u32::MAX,
            owner_tag: 0,
        }
    }
}

impl<'a> UVMUblkCtrlBuilder<'a> {
    /// By default, the io buf size is 256 KB
    pub fn new() -> Self {
        Self::default()
    }

    pub fn name(mut self, name: &'a str) -> Self {
        self.name = name;
        self
    }

    pub fn nr_queues(mut self, nr_queues: u16) -> Self {
        self.nr_queues = nr_queues;
        self
    }

    /// Set the IO depth of each queue.
    pub fn depth(mut self, depth: u16) -> Self {
        self.depth = depth;
        self
    }

    pub fn max_io_buf_bytes(mut self, io_buf_bytes: IoBufBytes) -> Self {
        self.io_buf_bytes = io_buf_bytes;
        self
    }

    /// Keep the device recoverable when its ublk server exits: I/O queues
    /// until a new server attaches with user recovery, and outstanding I/O
    /// is reissued to it.
    pub fn user_recovery(mut self, enabled: bool) -> Self {
        if enabled {
            self.ctrl_flags |= ublk_caps::USER_RECOVERY_FLAGS;
        } else {
            self.ctrl_flags &= !ublk_caps::USER_RECOVERY_FLAGS;
        }
        self
    }

    /// Tag the device with a value of the ublk server's choosing. The kernel
    /// keeps it in `ublksrv_flags` for the device's lifetime, unlike
    /// `ublksrv_pid`, which it resets when the server exits, so a later server
    /// can tell which leftover devices belong to it. The tag is no proof that
    /// a device is this handle's: any server can give the same value. A handle
    /// with no tag has 0: it can delete by number, and it adds no device.
    pub fn owner_tag(mut self, tag: NonZeroU64) -> Self {
        self.owner_tag = tag.get();
        self
    }

    /// Later when add device, we try to use exact the `id` as its device id.
    /// Without this, or with `u32::MAX`, the build of a `UblkDev`
    /// picks a random number.
    pub fn dev_id(mut self, id: u32) -> Self {
        self.dev_id = id;
        self
    }

    /// The handle on the control device `/dev/ublk-control`, which sends its
    /// control commands through `ring`. Loads no kernel module. As
    /// [`build_at`](Self::build_at) with that path; a refusal is the source of
    /// the error.
    pub fn build<R: UringCmdRing>(
        self,
        ring: R,
        limits: CtrlLimits,
    ) -> Result<UVMUblkCtrl<RingCtrlPort<R>>, CtrlOpenError> {
        self.build_at(Path::new(CTRL_PATH), ring, limits)
            .map_err(CtrlPathError::into_open_error)
    }

    /// The handle on the control device at `path`. The last part of `path` may
    /// not be a symbolic link, and the file must be the character device that
    /// the kernel lists as `ublk-control` in `/proc/misc`. Nothing else is
    /// opened for I/O.
    pub fn build_at<R: UringCmdRing>(
        self,
        path: &Path,
        ring: R,
        limits: CtrlLimits,
    ) -> Result<UVMUblkCtrl<RingCtrlPort<R>>, CtrlPathError> {
        let ctrl_file = control_file::open_control_device(path)?;
        Ok(self.with_port(RingCtrlPort::new(ctrl_file, ring), limits))
    }

    /// The handle that sends its control commands through `port`.
    pub fn with_port<P: CtrlPort>(self, port: P, limits: CtrlLimits) -> UVMUblkCtrl<P> {
        let name = self.name.to_string();
        let dev_info = ublk_sys::ublksrv_ctrl_dev_info {
            nr_hw_queues: self.nr_queues,
            queue_depth: self.depth,
            max_io_buf_bytes: self.io_buf_bytes.get(),
            // for create purpose, we assign u32::MAX, the kernel code
            // will check this
            dev_id: self.dev_id,
            ublksrv_pid: nix::unistd::getpid().as_raw(),
            flags: self.ctrl_flags,
            ublksrv_flags: self.owner_tag,
            ..Default::default()
        };
        UVMUblkCtrl {
            name,
            dev_info,
            requested: dev_info,
            port: Arc::new(port),
            limits,
            started: false,
            deleting: Arc::default(),
            deleted_number: None,
            waiting: Mutex::new(None),
            holds: false,
            worker_not_known: Arc::default(),
            numbers: served::numbers(),
        }
    }
}

pub struct UVMUblkCtrl<P> {
    pub name: String,
    dev_info: ublk_sys::ublksrv_ctrl_dev_info,
    /// The settings and the owner tag of the builder: what each `add_dev`
    /// asks for. The kernel copies all of an ADD_DEV payload, the state of
    /// the device too, so nothing that it wrote goes back to it.
    requested: ublk_sys::ublksrv_ctrl_dev_info,
    /// Shared with each future of `update_size`, which does not borrow the
    /// handle.
    port: Arc<P>,
    pub(crate) limits: CtrlLimits,
    /// True from a `start_dev` or `end_user_recovery` that succeeded until a
    /// `stop_dev` or `del_dev_async` that succeeded or an `add_dev` that completed.
    started: bool,
    /// True from the first `DEL_DEV_ASYNC` of a delete that may have deleted the
    /// device. Each device of the handle has its own flag, which the futures
    /// of `update_size` for that device share.
    deleting: Arc<Mutex<bool>>,
    /// The number of the last delete that was sent, until an `add_dev`
    /// succeeds. No pick takes it.
    deleted_number: Option<u32>,
    /// The `START_DEV` or `END_USER_RECOVERY` that was sent and whose end was
    /// not seen. Only a `Mutex` to keep the handle `Sync`.
    waiting: Mutex<Option<Waiting>>,
    /// The device id names a device that this handle added or recovered.
    holds: bool,
    /// The flag of [`QueueReport`](crate::QueueReport): a limit on a queue
    /// worker of the device ended.
    pub(crate) worker_not_known: Arc<AtomicBool>,
    /// Which numbers this process serves.
    pub(crate) numbers: Arc<Numbers>,
}

/// A command that the kernel can hold without limit.
struct Waiting {
    op: CtrlOp,
    /// Empty when the end was asked for.
    end: EndCommand,
    ended: Held<()>,
}

/// The time limits of a control handle. The caller gives each one; there is
/// no default.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CtrlLimits {
    /// How long a failed start, a stop and a delete wait for the end of an
    /// earlier command, and for each step after it.
    pub command_end: Duration,
}

impl CtrlLimits {
    pub const fn new(command_end: Duration) -> Self {
        Self { command_end }
    }
}

/// The kernel's own "not supported", which `libc` does not name.
const ENOTSUPP: i32 = 524;

/// The device numbers that the driver takes are below this.
const DEVICE_NUMBERS: u32 = 1 << 20;

/// How many picked numbers `add_dev` tries, each of them taken, before it
/// gives up.
const ADD_TRIES: u32 = 16;

/// A random device number that is none of `not`. It only has to be unlikely
/// to meet another, so the source never blocks.
fn random_number(not: [Option<u32>; 2]) -> Result<u32, CtrlError> {
    let mut number = random()? % DEVICE_NUMBERS;
    while not.contains(&Some(number)) {
        number = (number + 1) % DEVICE_NUMBERS;
    }
    Ok(number)
}

fn random() -> Result<u32, CtrlError> {
    #[cfg(test)]
    if let Some(number) = NEXT_RANDOM.take() {
        return Ok(number);
    }
    let mut bytes = [0u8; 4];
    // SAFETY: the pointer and the length are those of `bytes`.
    let read =
        unsafe { libc::getrandom(bytes.as_mut_ptr().cast(), bytes.len(), libc::GRND_INSECURE) };
    if usize::try_from(read).ok() != Some(bytes.len()) {
        let source = std::io::Error::last_os_error();
        return Err(CtrlError::NoRandomNumber { source });
    }
    Ok(u32::from_ne_bytes(bytes))
}

// What the next `random` of this thread gives, when a test sets it.
#[cfg(test)]
thread_local! {
    static NEXT_RANDOM: std::cell::Cell<Option<u32>> = const { std::cell::Cell::new(None) };
}

/// How a waiting `START_DEV` or `END_USER_RECOVERY` ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommandEnd {
    /// The handle had no such command.
    NoneWaiting,
    /// It ended well: the device is live.
    Live,
    /// It ended without effect: with this result, or `None` when it was not
    /// sent.
    Failed(Option<i32>),
    /// No end came. `state` is what `GET_DEV_INFO` said after that, and `None`
    /// when the driver did not answer it.
    NotKnown { state: Option<u16> },
}

/// The flag holds a `bool`, which a panic cannot leave half written.
fn lock(flag: &Mutex<bool>) -> MutexGuard<'_, bool> {
    flag.lock().unwrap_or_else(PoisonError::into_inner)
}

#[repr(C)]
union CtrlCmd {
    data: [u8; 80],
    cmd: ublk_sys::ublksrv_ctrl_cmd,
}

// The header has no padding: its size is the sum of the sizes of its fields.
const _: () =
    assert!(std::mem::size_of::<ublk_sys::ublksrv_ctrl_cmd>() == 4 + 2 + 2 + 8 + 8 + 2 + 2 + 4);

/// A command before this one, answered `EINTR`, may have acted: one that is
/// then not sent leaves the outcome unknown.
fn after_eintr(error: CtrlError, interrupted: bool) -> CtrlError {
    match error {
        CtrlError::Submit { op, .. } if interrupted => CtrlError::Lost { op },
        error => error,
    }
}

/// The 80-byte command area of a control command: the header, then zeros.
///
/// `addr` and `len` of the header name `payload`. A payload of size 0 has no
/// memory: its `addr` is 0.
fn encode<T: Payload>(mut cmd: ublk_sys::ublksrv_ctrl_cmd, payload: &mut T) -> [u8; 80] {
    cmd.addr = if T::LEN == 0 {
        0
    } else {
        (&raw mut *payload) as u64
    };
    cmd.len = T::LEN;
    let mut bytes = CtrlCmd { data: [0; 80] };
    bytes.cmd = cmd;
    // SAFETY: `data` set all 80 bytes. The write of `cmd` kept them set,
    // because the header has no padding (the assertion above). Every byte
    // value is a valid `u8`.
    unsafe { bytes.data }
}

impl<P: CtrlPort> UVMUblkCtrl<P> {
    /// Tests in one process use the same number at the same time, each as if
    /// it had a process of its own.
    #[cfg(test)]
    pub(crate) fn of_its_own_process(mut self) -> Self {
        self.numbers = Arc::default();
        self
    }

    /// The device info that the handle holds, to read. The device number in it
    /// says which device a command names, so only the handle writes it.
    ///
    /// ```compile_fail,E0616
    /// use pplx_space_ublk_transport::{CtrlPort, UVMUblkCtrl};
    /// fn write<P: CtrlPort>(ctrl: &mut UVMUblkCtrl<P>) {
    ///     ctrl.dev_info.dev_id = 3;
    /// }
    /// ```
    ///
    /// ```
    /// use pplx_space_ublk_transport::{CtrlPort, UVMUblkCtrl};
    /// fn read<P: CtrlPort>(ctrl: &UVMUblkCtrl<P>) -> u32 {
    ///     ctrl.dev_info().dev_id
    /// }
    /// ```
    pub fn dev_info(&self) -> &ublk_sys::ublksrv_ctrl_dev_info {
        &self.dev_info
    }

    /// The device id that the command `op` names. `u32::MAX` is no id: the
    /// kernel would take it in ADD_DEV only, and `add_dev` picks a number
    /// there instead.
    fn device_id(&self, op: CtrlOp) -> Result<u32, CtrlError> {
        match self.dev_info.dev_id {
            u32::MAX => Err(CtrlError::NoDevice { op }),
            dev_id => Ok(dev_id),
        }
    }

    /// Gives a command and its payload to the port. The port has the payload
    /// when this call returns; the future only waits for the completion.
    fn send<T: Payload>(
        port: &P,
        op: u32,
        cmd: ublk_sys::ublksrv_ctrl_cmd,
        mut payload: Box<T>,
    ) -> impl Future<Output = Result<(i32, Box<T>), PortError>> + Send {
        let cmd = encode(cmd, &mut *payload);
        // SAFETY: `encode` wrote the address and the size of the payload into
        // the command. The payload is on the heap, so the move of the box
        // into the port does not move it.
        unsafe { port.submit(op, cmd, payload) }
    }

    fn waiting(&mut self) -> &mut Option<Waiting> {
        self.waiting
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Sends a command that the kernel can hold without limit and waits for
    /// its result. A wait that is dropped leaves the command with the handle,
    /// for [`Self::end_waiting_command`].
    async fn send_held(
        &mut self,
        op: CtrlOp,
        code: u32,
        cmd: ublk_sys::ublksrv_ctrl_cmd,
    ) -> Result<i32, CtrlError> {
        if self.waiting().is_some() {
            return Err(CtrlError::Waiting { op });
        }
        let mut payload = Box::new(());
        let cmd = encode(cmd, &mut *payload);
        // SAFETY: as in `send`.
        let (end, ended) = unsafe { self.port.submit_endable(code, cmd, payload) };
        let waiting = self.waiting().insert(Waiting { op, end, ended });
        let ended = waiting.ended.as_mut().await;
        *self.waiting() = None;
        let (res, _) = ended.map_err(|error| op.failed(error))?;
        Ok(res)
    }

    /// Asks for the end of the waiting `START_DEV` or `END_USER_RECOVERY` and
    /// waits up to `limit` for the end of that command itself: a cancel can
    /// lose the race, so its own answer says nothing. A command that ended
    /// well leaves a live device, which another process ends.
    ///
    /// When no end comes within `limit`, or the completion was lost, this asks
    /// the driver for the state of the device, within `limit` again.
    ///
    /// The runtime must have a timer.
    pub async fn end_waiting_command(&mut self, limit: Duration) -> CommandEnd {
        let Some(waiting) = self.waiting() else {
            return CommandEnd::NoneWaiting;
        };
        drop(std::mem::take(&mut waiting.end));
        let recovery = waiting.op == CtrlOp::EndUserRecovery;
        if let Ok(ended) = tokio::time::timeout(limit, waiting.ended.as_mut()).await {
            *self.waiting() = None;
            match ended {
                Ok((0, _)) => {
                    self.started = true;
                    if recovery {
                        self.dev_info.ublksrv_pid = nix::unistd::getpid().as_raw();
                    }
                    return CommandEnd::Live;
                }
                Ok((res, _)) => return CommandEnd::Failed(Some(res)),
                Err(PortError::NotSent(_)) => return CommandEnd::Failed(None),
                Err(PortError::CompletionLost) => {}
            }
        }
        let asked = tokio::time::timeout(limit, self.get_dev_info()).await;
        let state = matches!(asked, Ok(Ok(()))).then_some(self.dev_info.state);
        CommandEnd::NotKnown { state }
    }

    /// No `STOP_DEV`, `DEL_DEV_ASYNC` or `ADD_DEV` after a limit on a queue worker
    /// has ended: the device stands, and the process is to end.
    fn workers_known(&self, op: CtrlOp) -> Result<(), CtrlError> {
        if self.worker_not_known.load(Ordering::SeqCst) {
            return Err(CtrlError::WorkerNotKnown { op });
        }
        Ok(())
    }

    /// Before `STOP_DEV` and `DEL_DEV_ASYNC`: no command of the handle may still
    /// wait, unless the driver has told the state of the device since.
    pub(crate) async fn settle(&mut self, op: CtrlOp) -> Result<(), CtrlError> {
        self.workers_known(op)?;
        match self.end_waiting_command(self.limits.command_end).await {
            CommandEnd::NotKnown { state: None } => Err(CtrlError::EndNotKnown { op }),
            _ => Ok(()),
        }
    }

    /// Reads what the number of the device names now. The handle keeps its
    /// own device info.
    ///
    /// The driver keeps `ublksrv_flags` as `ADD_DEV` gave it. `ADD_DEV`
    /// writes -1 to `ublksrv_pid`, a start or a recovery writes the server's,
    /// and a stop writes -1 again. So -1 is what every device reads that was
    /// never started or is stopped.
    async fn look(&self) -> Result<Seen, CtrlError> {
        let cmd = ublk_sys::ublksrv_ctrl_cmd {
            dev_id: self.device_id(CtrlOp::GetDevInfo)?,
            ..Default::default()
        };
        let sent = Self::send(
            &self.port,
            ublk_sys::UBLK_U_CMD_GET_DEV_INFO,
            cmd,
            Box::new(self.dev_info),
        )
        .await;
        Ok(match sent {
            Ok((0, seen)) => self.whose(&seen),
            Ok((res, _)) if res == -libc::ENODEV => Seen::Gone,
            _ => Seen::NotKnown,
        })
    }

    /// [`Seen::Ours`] is proof enough to send a command again: the tag of the
    /// handle, and this process as the server. A device of another handle of
    /// this process with the same tag reads the same.
    fn whose(&self, seen: &ublk_sys::ublksrv_ctrl_dev_info) -> Seen {
        let mine = &self.dev_info;
        let pid = seen.ublksrv_pid;
        if seen.ublksrv_flags != mine.ublksrv_flags {
            Seen::Other
        } else if pid == nix::unistd::getpid().as_raw() {
            Seen::Ours
        } else if pid > 0 && pid != mine.ublksrv_pid {
            Seen::Other
        } else {
            // -1, or the pid that the handle read: the tag alone is no proof.
            Seen::NotKnown
        }
    }

    /// Before a command is sent again after an `EINTR`: the number must be
    /// proven to name this handle's device.
    async fn still_ours(&self, op: CtrlOp) -> Result<(), CtrlError> {
        match self.look().await? {
            Seen::Ours => Ok(()),
            Seen::Other | Seen::Gone | Seen::NotKnown => Err(CtrlError::Lost { op }),
        }
    }

    /// UBLK_U_CMD_GET_FEATURES
    pub async fn get_features(&self) -> Result<u64, CtrlError> {
        let cmd = ublk_sys::ublksrv_ctrl_cmd {
            queue_id: u16::MAX,
            ..Default::default()
        };

        let (res, features) = Self::send(
            &self.port,
            ublk_sys::UBLK_U_CMD_GET_FEATURES,
            cmd,
            Box::new(0u64),
        )
        .await
        .map_err(|error| CtrlOp::GetFeatures.failed(error))?;
        if res != 0 {
            return Err(CtrlOp::GetFeatures.refused(res));
        }
        Ok(*features)
    }

    /// UBLK_U_CMD_UPDATE_SIZE
    ///
    /// The future does not borrow the handle: it has the device id that the
    /// handle had at the call, and a share of the port.
    ///
    /// The handle must have a device id and have started the device: from a
    /// `start_dev` or `end_user_recovery` that succeeded until a `stop_dev` or
    /// `del_dev_async` that succeeded or an `add_dev` that completed. Both are
    /// checked at the call: a future that was made before `stop_dev` still
    /// sends its command. A handle with no device id, as after a refused
    /// `add_dev` or a `del_dev_async` that succeeded, fails with `NoDevice` before
    /// the second check.
    ///
    /// A future that is first polled after `del_dev_async` sent its first command
    /// for the device sends nothing and fails with `NoDevice`, also after a
    /// later `add_dev` of the handle. A delete that was not sent, or that
    /// the kernel refused with an errno other than `ENODEV`, leaves this as it
    /// was before that delete.
    pub fn update_size(
        &self,
        new_sectors: u64,
    ) -> impl std::future::Future<Output = Result<(), CtrlError>> + Send + 'static
    where
        P: Send + Sync + 'static,
    {
        let dev_id = self.device_id(CtrlOp::UpdateSize).and_then(|dev_id| {
            if self.started {
                Ok(dev_id)
            } else {
                Err(CtrlError::NotStarted {
                    op: CtrlOp::UpdateSize,
                })
            }
        });
        let port = Arc::clone(&self.port);
        let deleting = Arc::clone(&self.deleting);

        async move {
            let dev_id = dev_id?;
            let cmd = ublk_sys::ublksrv_ctrl_cmd {
                dev_id,
                queue_id: u16::MAX,
                data: [new_sectors],
                ..Default::default()
            };

            // The port takes the command inside the call of `send`. The lock
            // is held across it, so a delete cannot start between the check
            // and that call.
            let sent = {
                let deleting = lock(&deleting);
                if *deleting {
                    return Err(CtrlError::NoDevice {
                        op: CtrlOp::UpdateSize,
                    });
                }
                Self::send(&port, ublk_caps::UBLK_U_CMD_UPDATE_SIZE, cmd, Box::new(()))
            };
            let (res, _) = sent
                .await
                .map_err(|error| CtrlOp::UpdateSize.failed(error))?;
            if res != 0 {
                return Err(CtrlOp::UpdateSize.refused(res));
            }
            Ok(())
        }
    }

    /// UBLK_U_CMD_ADD_DEV
    ///
    /// Only the build of a `UblkDev` sends it: the build marks the server lock
    /// before the command, so a lost answer is not read as a device that is
    /// gone. A caller of the crate cannot send it from a handle:
    ///
    /// ```compile_fail,E0624
    /// use pplx_space_ublk_transport::{CtrlPort, UVMUblkCtrl};
    /// fn add<P: CtrlPort>(ctrl: &mut UVMUblkCtrl<P>) {
    ///     drop(ctrl.add_dev());
    /// }
    /// ```
    ///
    /// When the command completes with 0, the handle stores the device info
    /// that the kernel wrote. When the kernel refuses the command, the handle
    /// keeps the device info that it had, but with no device id, and nothing
    /// that the kernel wrote. A command that is not sent, or gives no result
    /// because the call is dropped or the completion does not come back,
    /// leaves no device id either, unless the handle holds or started the
    /// device of that id. A device that the kernel made then is one that this handle does not
    /// know.
    ///
    /// A caller that named no number gets a random one, and so does a handle
    /// after its delete. A taken one is followed by another, then [`CtrlError::NoFreeDeviceNumber`].
    #[cfg(test)]
    pub(crate) async fn add_dev(&mut self) -> Result<(), CtrlError> {
        self.add_dev_checked(|| Ok(())).await
    }

    /// `ADD_DEV`, with `before_send` asked right before each send.
    pub(crate) async fn add_dev_checked<E: From<CtrlError>>(
        &mut self,
        mut before_send: impl FnMut() -> Result<(), E>,
    ) -> Result<(), E> {
        // A deleted device's number is not asked for again: a late delete by
        // that number would meet the new device.
        let deleted = *lock(&self.deleting);
        let asked = if deleted {
            u32::MAX
        } else {
            self.dev_info.dev_id
        };
        // An id that only the caller gave can be another owner's device. It
        // goes before anything can fail, so that no way out of this call
        // keeps it.
        if !(self.holds || self.started) || deleted {
            self.dev_info.dev_id = u32::MAX;
            self.started = false;
        }
        self.workers_known(CtrlOp::AddDev)?;
        if self.dev_info.ublksrv_flags == 0 {
            return Err(CtrlError::NoOwnerTag { op: CtrlOp::AddDev }.into());
        }
        // The ADD_DEV command needs: dev_info.dev_id == ublksrv_ctrl_cmd.dev_id.
        // The builder defaults to u32::MAX, which is no id. The driver would
        // take the lowest free one, so that a late delete by number meets the
        // next device there. So a random one is asked for.
        let pick = asked == u32::MAX;
        let mut last = None;
        let mut tries = 0;
        let (res, dev_info) = loop {
            let mut info = self.requested;
            info.dev_id = asked;
            if pick {
                info.dev_id = random_number([self.deleted_number, last])?;
                last = Some(info.dev_id);
            }
            let cmd = ublk_sys::ublksrv_ctrl_cmd {
                dev_id: info.dev_id,
                // NOTE: the ADD_DEV command will check queue_id == (u16)-1
                queue_id: u16::MAX,
                ..Default::default()
            };
            before_send()?;
            let (res, dev_info) = Self::send(
                &self.port,
                ublk_sys::UBLK_U_CMD_ADD_DEV,
                cmd,
                Box::new(info),
            )
            .await
            .map_err(|error| CtrlOp::AddDev.failed(error))?;
            // Only a number that was picked here may be changed for another.
            if !pick || res != -libc::EEXIST {
                break (res, dev_info);
            }
            tries += 1;
            if tries == ADD_TRIES {
                return Err(CtrlError::NoFreeDeviceNumber { tries }.into());
            }
        };
        if res != 0 {
            // The kernel can write the device info and then fail the command.
            // This call made no device, so the handle must not keep the id
            // that was written. A device that the handle held before this call
            // is not deleted.
            if !self.holds {
                self.dev_info.dev_id = u32::MAX;
                self.started = false;
            }
            return Err(CtrlOp::AddDev.refused(res).into());
        }
        self.dev_info = *dev_info;
        self.started = false;
        // A new device: a future for the one before keeps the old flag.
        self.deleting = Arc::default();
        self.deleted_number = None;
        self.holds = true;
        Ok(())
    }

    /// `DEL_DEV_ASYNC`: the driver deletes the device and does not wait for
    /// its number to be free. The handle keeps the number, to read it.
    /// Refused while this process serves the number. An `ENODEV` answer is an
    /// error, and leaves no device id.
    pub(crate) async fn del_dev_async(&mut self) -> Result<(), CtrlError> {
        let dev_id = self.device_id(CtrlOp::DelDev)?;
        let ending = self.may_end(CtrlOp::DelDev, dev_id).await?;
        let cmd = ublk_sys::ublksrv_ctrl_cmd {
            dev_id,
            queue_id: u16::MAX,
            ..Default::default()
        };
        // Marked before the command: a delete that is dropped, or gets no
        // answer, leaves the flag set.
        let before = std::mem::replace(&mut *lock(&self.deleting), true);
        self.deleted_number = Some(dev_id);
        let sent = Self::send(
            &self.port,
            ublk_sys::UBLK_U_CMD_DEL_DEV_ASYNC,
            cmd,
            Box::new(()),
        )
        .await;
        if !matches!(sent, Err(PortError::CompletionLost)) {
            ending.known();
        }
        let error = match sent {
            Ok((0, _)) => {
                self.started = false;
                return Ok(());
            }
            // The two numbers for a command that a driver does not know.
            Ok((res, _)) if res == -libc::EOPNOTSUPP || res == -ENOTSUPP => {
                CtrlError::NoAsyncDelete { dev_id }
            }
            // No device has the number, so it can be another's from now on.
            // The flag of the resize futures stays set.
            Ok((res, _)) if res == -libc::ENODEV => {
                self.retire_id();
                return Err(CtrlOp::DelDev.refused(res));
            }
            Ok((res, _)) => CtrlOp::DelDev.refused(res),
            Err(error) => CtrlOp::DelDev.failed(error),
        };
        if !matches!(error, CtrlError::Lost { .. }) {
            *lock(&self.deleting) = before;
        }
        Err(error)
    }

    /// The handle's device is gone, and so is its number.
    fn retire_id(&mut self) {
        self.holds = false;
        self.started = false;
        self.dev_info.dev_id = u32::MAX;
    }

    /// `GET_DEV_INFO` into a copy of the device info: `None` is no device at
    /// the number.
    pub(crate) async fn read_device(
        &self,
    ) -> Result<Option<ublk_sys::ublksrv_ctrl_dev_info>, CtrlError> {
        let cmd = ublk_sys::ublksrv_ctrl_cmd {
            dev_id: self.device_id(CtrlOp::GetDevInfo)?,
            ..Default::default()
        };
        let (res, seen) = Self::send(
            &self.port,
            ublk_sys::UBLK_U_CMD_GET_DEV_INFO,
            cmd,
            Box::new(self.dev_info),
        )
        .await
        .map_err(|error| CtrlOp::GetDevInfo.failed(error))?;
        match res {
            0 => Ok(Some(*seen)),
            res if res == -libc::ENODEV => Ok(None),
            res => Err(CtrlOp::GetDevInfo.refused(res)),
        }
    }

    #[cfg(test)]
    pub(crate) async fn start_dev(&mut self) -> Result<(), CtrlError> {
        self.start_dev_checked(|| Ok::<(), CtrlError>(())).await
    }

    /// [`Self::start_dev`], with `may_send` asked before each send.
    pub(crate) async fn start_dev_checked<E: From<CtrlError>>(
        &mut self,
        may_send: impl Fn() -> Result<(), E>,
    ) -> Result<(), E> {
        let cmd = ublk_sys::ublksrv_ctrl_cmd {
            data: [u64::from(std::process::id())],
            dev_id: self.device_id(CtrlOp::StartDev)?,
            queue_id: u16::MAX,
            ..Default::default()
        };
        let mut interrupted = false;
        loop {
            may_send()?;
            let res = self
                .send_held(CtrlOp::StartDev, ublk_sys::UBLK_U_CMD_START_DEV, cmd)
                .await
                .map_err(|error| after_eintr(error, interrupted))?;
            match res {
                0 => break,
                errno if errno == -libc::EINTR => {
                    interrupted = true;
                    self.still_ours(CtrlOp::StartDev).await?;
                }
                errno => return Err(CtrlOp::StartDev.refused(errno).into()),
            }
        }
        self.started = true;
        Ok(())
    }

    /// Before `STOP_DEV` and each delete: not while this process serves the
    /// number.
    async fn may_end(&mut self, op: CtrlOp, dev_id: u32) -> Result<Ending, CtrlError> {
        if self.numbers.is_served(dev_id) {
            return Err(CtrlError::ServedHere { op, dev_id });
        }
        self.settle(op).await?;
        self.numbers.end(dev_id).map_err(|in_use| match in_use {
            InUse::Served => CtrlError::ServedHere { op, dev_id },
            InUse::Ending => CtrlError::EndNotKnown { op },
        })
    }

    pub(crate) async fn stop_dev(&mut self) -> Result<(), CtrlError> {
        let dev_id = self.device_id(CtrlOp::StopDev)?;
        let ending = self.may_end(CtrlOp::StopDev, dev_id).await?;
        tracing::debug!(dev_id, "begin to stop_dev");
        let cmd = ublk_sys::ublksrv_ctrl_cmd {
            dev_id,
            queue_id: u16::MAX,
            ..Default::default()
        };
        let sent = Self::send(&self.port, ublk_sys::UBLK_U_CMD_STOP_DEV, cmd, Box::new(())).await;
        if !matches!(sent, Err(PortError::CompletionLost)) {
            ending.known();
        }
        let (res, _) = sent.map_err(|error| CtrlOp::StopDev.failed(error))?;
        tracing::info!(dev_id, res, "stop_dev ctrl cmd completed");
        if res != 0 {
            return Err(CtrlOp::StopDev.refused(res));
        }
        self.started = false;
        Ok(())
    }

    pub async fn set_params(&mut self, param: ublk_sys::ublk_params) -> Result<(), CtrlError> {
        let cmd = ublk_sys::ublksrv_ctrl_cmd {
            dev_id: self.device_id(CtrlOp::SetParams)?,
            ..Default::default()
        };
        let (res, _) = Self::send(
            &self.port,
            ublk_sys::UBLK_U_CMD_SET_PARAMS,
            cmd,
            Box::new(ParamsPayload::from(param)),
        )
        .await
        .map_err(|error| CtrlOp::SetParams.failed(error))?;
        if res != 0 {
            return Err(CtrlOp::SetParams.refused(res));
        }
        Ok(())
    }

    /// UBLK_U_CMD_GET_PARAMS
    pub async fn get_params(&self) -> Result<ublk_sys::ublk_params, CtrlError> {
        let cmd = ublk_sys::ublksrv_ctrl_cmd {
            dev_id: self.device_id(CtrlOp::GetParams)?,
            queue_id: u16::MAX,
            ..Default::default()
        };
        let (res, params) = Self::send(
            &self.port,
            ublk_sys::UBLK_U_CMD_GET_PARAMS,
            cmd,
            Box::new(ParamsPayload::empty()),
        )
        .await
        .map_err(|error| CtrlOp::GetParams.failed(error))?;
        if res != 0 {
            return Err(CtrlOp::GetParams.refused(res));
        }
        Ok((*params).into())
    }

    /// UBLK_U_CMD_START_USER_RECOVERY
    ///
    /// The kernel returns `EBUSY` until the previous ublk server has released
    /// `/dev/ublkcN` and the device is quiesced, so retry until `timeout`.
    /// The first command is sent for every `timeout`, and no other command at
    /// or after the deadline. The pause after `EBUSY` ends at the deadline.
    /// After `EINTR` the command is sent again at once, and only when the
    /// number is read as this handle's device with this process as its server;
    /// else, and at or after the deadline, it fails with [`CtrlError::Lost`],
    /// because the kernel may have acted on the command that a signal ended.
    /// A command, or the read after an `EINTR`, that has no answer at the
    /// deadline is [`CtrlError::Lost`] too.
    /// A `timeout` too long for the clock to hold, such as [`Duration::MAX`],
    /// is taken as 30 years.
    #[cfg(test)]
    pub(crate) async fn start_user_recovery(&mut self, timeout: Duration) -> Result<(), CtrlError> {
        self.start_user_recovery_counted(deadline(timeout), |_| Ok::<(), CtrlError>(()))
            .await
    }

    /// [`Self::start_user_recovery`], with `before_send` asked before each
    /// send. It counts the try on a lock when no count is held, and else looks
    /// whether the command may still be sent. The count is off again when the
    /// try was refused, so a call that is dropped in a pause leaves no mark.
    /// After an `EINTR` it stays on.
    pub(crate) async fn start_user_recovery_counted<E: From<CtrlError>>(
        &mut self,
        deadline: tokio::time::Instant,
        mut before_send: impl FnMut(&mut Option<PendingEnd>) -> Result<(), E>,
    ) -> Result<(), E> {
        let cmd = ublk_sys::ublksrv_ctrl_cmd {
            dev_id: self.device_id(CtrlOp::StartUserRecovery)?,
            queue_id: u16::MAX,
            ..Default::default()
        };
        let late = || tokio::time::Instant::now() >= deadline;
        let lost = || CtrlError::Lost {
            op: CtrlOp::StartUserRecovery,
        };
        let mut interrupted = false;
        let mut counted = None;
        let known = |counted: &mut Option<PendingEnd>| {
            if let Some(end) = counted.take() {
                end.known();
            }
        };
        loop {
            if let Err(refused) = before_send(&mut counted) {
                // Nothing of this try was sent, or it has completed.
                known(&mut counted);
                return Err(refused);
            }
            let sent = Self::send(
                &self.port,
                ublk_sys::UBLK_U_CMD_START_USER_RECOVERY,
                cmd,
                Box::new(()),
            );
            let res = match timeout_at(deadline, sent).await {
                // In flight: the count is dropped and marks the lock.
                Err(_) => return Err(lost().into()),
                Ok(Ok((res, _))) => res,
                Ok(Err(error)) => {
                    let error = CtrlOp::StartUserRecovery.failed(error);
                    let error = after_eintr(error, interrupted);
                    if !matches!(error, CtrlError::Lost { .. }) {
                        known(&mut counted);
                    }
                    return Err(error.into());
                }
            };
            if res != -libc::EINTR {
                known(&mut counted);
            }
            match res {
                0 => {
                    self.holds = true;
                    return Ok(());
                }
                errno if errno == -libc::EINTR => {
                    interrupted = true;
                    if late() {
                        return Err(lost().into());
                    }
                    let read = self.still_ours(CtrlOp::StartUserRecovery);
                    timeout_at(deadline, read).await.map_err(|_| lost())??;
                    if late() {
                        return Err(lost().into());
                    }
                }
                errno if errno == -libc::EBUSY => {
                    let pause = Duration::from_millis(20);
                    let left = deadline.saturating_duration_since(tokio::time::Instant::now());
                    if !left.is_zero() {
                        tokio::time::sleep(pause.min(left)).await;
                        if !late() {
                            continue;
                        }
                    }
                    return Err(CtrlOp::StartUserRecovery.refused(errno).into());
                }
                errno => return Err(CtrlOp::StartUserRecovery.refused(errno).into()),
            }
        }
    }

    /// UBLK_U_CMD_END_USER_RECOVERY
    ///
    /// Like START_DEV, this completes once every queue has fetched its
    /// requests, and makes the current process the device's ublk server.
    #[cfg(test)]
    pub(crate) async fn end_user_recovery(&mut self) -> Result<(), CtrlError> {
        self.end_user_recovery_checked(|| Ok::<(), CtrlError>(()))
            .await
    }

    /// [`Self::end_user_recovery`], with `may_send` asked before each send.
    pub(crate) async fn end_user_recovery_checked<E: From<CtrlError>>(
        &mut self,
        may_send: impl Fn() -> Result<(), E>,
    ) -> Result<(), E> {
        let cmd = ublk_sys::ublksrv_ctrl_cmd {
            data: [u64::from(std::process::id())],
            dev_id: self.device_id(CtrlOp::EndUserRecovery)?,
            queue_id: u16::MAX,
            ..Default::default()
        };
        let mut interrupted = false;
        loop {
            may_send()?;
            let res = self
                .send_held(
                    CtrlOp::EndUserRecovery,
                    ublk_sys::UBLK_U_CMD_END_USER_RECOVERY,
                    cmd,
                )
                .await
                .map_err(|error| after_eintr(error, interrupted))?;
            match res {
                0 => break,
                errno if errno == -libc::EINTR => {
                    interrupted = true;
                    self.still_ours(CtrlOp::EndUserRecovery).await?;
                }
                errno => return Err(CtrlOp::EndUserRecovery.refused(errno).into()),
            }
        }
        self.started = true;
        self.holds = true;
        // The kept pid was the old server's.
        self.dev_info.ublksrv_pid = nix::unistd::getpid().as_raw();
        Ok(())
    }

    /// UBLK_U_CMD_GET_DEV_INFO
    ///
    /// When the command completes, the handle stores the device info that
    /// the kernel wrote. A call that is dropped while the command is in
    /// flight, or whose completion does not come back, leaves the handle with
    /// the device info that it had.
    pub async fn get_dev_info(&mut self) -> Result<(), CtrlError> {
        let cmd = ublk_sys::ublksrv_ctrl_cmd {
            dev_id: self.device_id(CtrlOp::GetDevInfo)?,
            ..Default::default()
        };
        let (res, dev_info) = Self::send(
            &self.port,
            ublk_sys::UBLK_U_CMD_GET_DEV_INFO,
            cmd,
            Box::new(self.dev_info),
        )
        .await
        .map_err(|error| CtrlOp::GetDevInfo.failed(error))?;
        // The kernel can write the device info and then fail the command.
        self.dev_info = *dev_info;
        if res != 0 {
            return Err(CtrlOp::GetDevInfo.refused(res));
        }
        Ok(())
    }

    pub fn get_cdev_path(&self) -> PathBuf {
        PathBuf::from(format!("/dev/ublkc{}", self.dev_info.dev_id))
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod added_tests;
#[cfg(any(test, feature = "test-support"))]
#[cfg_attr(
    not(test),
    allow(
        dead_code,
        reason = "not every part of the scripted port is used by the tests of other crates"
    )
)]
#[allow(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    reason = "the scripted port is test code, also when the feature builds it"
)]
pub(crate) mod scripted_port;
