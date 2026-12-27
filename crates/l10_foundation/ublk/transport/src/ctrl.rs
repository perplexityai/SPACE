// Ported from AgentENV storage/ublk/src/ctrl.rs L109-163 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/ublk/src/ctrl.rs L173-198 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/ublk/src/ctrl.rs L202-214 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/ublk/src/ctrl.rs L225-595 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
//! The control side of a ublk device: the builder of a control handle, and
//! the control commands of the handle.
//!
//! A command reaches the kernel through a [`CtrlPort`]. No port in this crate
//! reaches a kernel yet; the tests answer the commands from a script.

use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use pplx_space_ublk_uapi as ublk_sys;

use crate::ublk_caps;

mod port;

use port::ParamsPayload;
pub use port::{CtrlError, CtrlOp, CtrlPort, Payload, PortError};

pub struct UVMUblkCtrlBuilder<'a> {
    name: &'a str,
    nr_queues: u16,
    /// The IO depth of each queue
    depth: u16,
    /// Maximum size of each IO buffer size
    io_buf_bytes: u32,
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
            io_buf_bytes: 256 * 1024,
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

    pub fn max_io_buf_bytes(mut self, io_buf_bytes: u32) -> Self {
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
    /// can tell which leftover devices belong to it.
    pub fn owner_tag(mut self, tag: u64) -> Self {
        self.owner_tag = tag;
        self
    }

    /// Later when add device, we try to use exact the `id` as its device id.
    pub fn dev_id(mut self, id: u32) -> Self {
        self.dev_id = id;
        self
    }

    /// The handle that sends its control commands through `port`.
    pub fn with_port<P: CtrlPort>(self, port: P) -> UVMUblkCtrl<P> {
        let name = self.name.to_string();
        let dev_info = ublk_sys::ublksrv_ctrl_dev_info {
            nr_hw_queues: self.nr_queues,
            queue_depth: self.depth,
            max_io_buf_bytes: self.io_buf_bytes,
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
            added: false,
            delete_unknown: false,
            started: false,
            deleting: Arc::default(),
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
    /// True from an `add_dev` that succeeded until a `del_dev` that
    /// succeeded: the handle made the device that its number names.
    added: bool,
    /// True from a `start_dev` or `end_user_recovery` that succeeded until a
    /// `stop_dev` or `del_dev` that succeeded or an `add_dev` that replaced or
    /// dropped the device id.
    started: bool,
    /// True from the first `DEL_DEV` of a delete that may have deleted the
    /// device. Each device of the handle has its own flag, which the futures
    /// of `update_size` for that device share.
    deleting: Arc<Mutex<bool>>,
    /// A `del_dev` was dropped, got no answer or was refused after an `EINTR`
    /// answer: the number may be another device's now.
    delete_unknown: bool,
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
    /// kernel takes it in ADD_DEV only, to choose one.
    fn device_id(&self, op: CtrlOp) -> Result<u32, CtrlError> {
        match self.dev_info.dev_id {
            u32::MAX => Err(CtrlError::NoDevice { op }),
            dev_id => Ok(dev_id),
        }
    }

    /// The id for a command that ends the device of the number.
    fn device_id_to_end(&self, op: CtrlOp) -> Result<u32, CtrlError> {
        let dev_id = self.device_id(op)?;
        if self.delete_unknown {
            return Err(CtrlError::Lost { op });
        }
        Ok(dev_id)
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
    /// `del_dev` that succeeded or an `add_dev` that replaced or dropped the
    /// device id. Both are checked at the call: a future that was made before
    /// `stop_dev` still sends its command. A handle with no device id, as after a refused
    /// `add_dev` that left no id or a `del_dev` that succeeded, fails with
    /// `NoDevice` before the second check.
    ///
    /// A future that is first polled after `del_dev` sent its first command
    /// for the device sends nothing and fails with `NoDevice`, also after a
    /// later `add_dev` of the handle. A delete that was not sent, or that
    /// the kernel refused with an errno other than `ENODEV`, lifts this.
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
    /// When the command completes with 0, the handle stores the device info
    /// that the kernel wrote. When the kernel refuses the command, the handle
    /// keeps the device info that it had and nothing that the kernel wrote.
    /// It keeps the device id too if an earlier `add_dev` of the handle
    /// succeeded and no `del_dev` since then may have deleted that device;
    /// else it is left with no device id. A command that is not sent, or gives
    /// no result because the call is dropped or the completion does not come
    /// back, leaves no device id either, unless the handle added or started
    /// the device of that id and no `del_dev` since then may have deleted it.
    /// A device that the kernel made then is one that this handle does not
    /// know.
    pub async fn add_dev(&mut self) -> Result<(), CtrlError> {
        // The ADD_DEV command needs: dev_info.dev_id == ublksrv_ctrl_cmd.dev_id.
        // The builder defaults to u32::MAX, which asks the kernel to assign an ID.
        let cmd = ublk_sys::ublksrv_ctrl_cmd {
            dev_id: self.dev_info.dev_id,
            // NOTE: the ADD_DEV command will check queue_id == (u16)-1
            queue_id: u16::MAX,
            ..Default::default()
        };
        let payload = Box::new(ublk_sys::ublksrv_ctrl_dev_info {
            dev_id: self.dev_info.dev_id,
            ..self.requested
        });
        // An id that only the caller gave can be another owner's device. It
        // goes before the send, so that no way out of this call keeps it.
        if !(self.added || self.started) || *lock(&self.deleting) {
            self.dev_info.dev_id = u32::MAX;
            self.started = false;
        }
        let (res, dev_info) = Self::send(&self.port, ublk_sys::UBLK_U_CMD_ADD_DEV, cmd, payload)
            .await
            .map_err(|error| CtrlOp::AddDev.failed(error))?;
        if res != 0 {
            // The kernel can write the device info and then fail the command.
            // This call made no device. The id of a device that the handle
            // made before stays, so that the handle can still stop and delete
            // it. Any other id may be another owner's.
            if !self.added || *lock(&self.deleting) {
                self.dev_info.dev_id = u32::MAX;
                self.started = false;
            }
            return Err(CtrlOp::AddDev.refused(res));
        }
        self.dev_info = *dev_info;
        self.added = true;
        self.delete_unknown = false;
        self.started = false;
        // A new device: a future for the one before keeps the old flag.
        self.deleting = Arc::default();
        Ok(())
    }

    /// After a delete that succeeded the handle holds no device id: the number
    /// can be another device's from then on. The rest of `dev_info` stays.
    /// An `ENODEV` answer is an error, and leaves no device id either.
    ///
    /// After a delete that failed with [`CtrlError::Lost`], was refused after
    /// an `EINTR` answer or was dropped, the number may belong to another
    /// device. `stop_dev` and `del_dev` on this
    /// handle then send nothing and fail with [`CtrlError::Lost`], until an
    /// `add_dev` of the handle succeeds.
    #[tracing::instrument(skip_all, fields(dev_id=self.dev_info.dev_id), err(Debug))]
    pub async fn del_dev(&mut self) -> Result<(), CtrlError> {
        let cmd = ublk_sys::ublksrv_ctrl_cmd {
            dev_id: self.device_id_to_end(CtrlOp::DelDev)?,
            queue_id: u16::MAX,
            ..Default::default()
        };
        // Marked before the first command: a delete that is dropped, or gets
        // no answer, leaves the flag set.
        let before = std::mem::replace(&mut *lock(&self.deleting), true);
        self.delete_unknown = true;
        let mut interrupted = false;
        loop {
            let sent =
                Self::send(&self.port, ublk_sys::UBLK_U_CMD_DEL_DEV, cmd, Box::new(())).await;
            let error = match sent {
                Ok((0, _)) => break,
                Ok((errno, _)) if errno == -libc::EINTR => {
                    tracing::info!("del_dev encounter EINTR, just retry");
                    interrupted = true;
                    continue;
                }
                // The driver marks the device as deleted before it waits for
                // the number, and EINTR ends that wait.
                Ok((errno, _)) if errno == -libc::ENODEV && interrupted => break,
                // No device has the number, so it can be another's from now
                // on. The flag of the resize futures stays set.
                Ok((errno, _)) if errno == -libc::ENODEV => {
                    self.retire_id();
                    return Err(CtrlOp::DelDev.refused(errno));
                }
                Ok((errno, _)) => CtrlOp::DelDev.refused(errno),
                // The command before this one may have acted.
                Err(_) if interrupted => CtrlError::Lost { op: CtrlOp::DelDev },
                Err(error) => CtrlOp::DelDev.failed(error),
            };
            self.delete_unknown = interrupted || matches!(error, CtrlError::Lost { .. });
            // After an EINTR the driver may have marked the device already.
            if !interrupted && !matches!(error, CtrlError::Lost { .. }) {
                *lock(&self.deleting) = before;
            }
            return Err(error);
        }
        self.retire_id();
        Ok(())
    }

    /// The handle's device is gone, and so is its number.
    fn retire_id(&mut self) {
        self.added = false;
        self.delete_unknown = false;
        self.started = false;
        self.dev_info.dev_id = u32::MAX;
    }

    pub async fn start_dev(&mut self) -> Result<(), CtrlError> {
        let cmd = ublk_sys::ublksrv_ctrl_cmd {
            data: [u64::from(std::process::id())],
            dev_id: self.device_id(CtrlOp::StartDev)?,
            queue_id: u16::MAX,
            ..Default::default()
        };
        let mut interrupted = false;
        loop {
            let (res, _) = Self::send(
                &self.port,
                ublk_sys::UBLK_U_CMD_START_DEV,
                cmd,
                Box::new(()),
            )
            .await
            .map_err(|error| {
                // A command before this one may have acted.
                if interrupted {
                    CtrlError::Lost {
                        op: CtrlOp::StartDev,
                    }
                } else {
                    CtrlOp::StartDev.failed(error)
                }
            })?;
            match res {
                0 => break,
                // if encounter EINTR, just retry
                errno if errno == -libc::EINTR => interrupted = true,
                errno => return Err(CtrlOp::StartDev.refused(errno)),
            }
        }
        self.started = true;
        Ok(())
    }

    pub async fn stop_dev(&mut self) -> Result<(), CtrlError> {
        let dev_id = self.device_id_to_end(CtrlOp::StopDev)?;
        tracing::debug!(dev_id, "begin to stop_dev");
        let cmd = ublk_sys::ublksrv_ctrl_cmd {
            dev_id,
            queue_id: u16::MAX,
            ..Default::default()
        };
        let (res, _) = Self::send(&self.port, ublk_sys::UBLK_U_CMD_STOP_DEV, cmd, Box::new(()))
            .await
            .map_err(|error| CtrlOp::StopDev.failed(error))?;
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
    /// `EINTR` sends the command again at once; at or after the deadline it
    /// fails with [`CtrlError::Lost`] instead, because the kernel may have
    /// acted on the command that a signal ended. For the same reason a command
    /// that is not sent fails with `Lost` when an `EINTR` came before it.
    /// A command in flight is awaited, so the call can last longer than
    /// `timeout`. A `timeout` of zero never retries an `EINTR`.
    /// A `timeout` too long for the clock to hold, such as [`Duration::MAX`],
    /// sets no deadline: `EBUSY` and `EINTR` are then retried without end.
    pub async fn start_user_recovery(&mut self, timeout: Duration) -> Result<(), CtrlError> {
        let cmd = ublk_sys::ublksrv_ctrl_cmd {
            dev_id: self.device_id(CtrlOp::StartUserRecovery)?,
            queue_id: u16::MAX,
            ..Default::default()
        };
        let deadline = tokio::time::Instant::now().checked_add(timeout);
        let mut interrupted = false;
        loop {
            let (res, _) = Self::send(
                &self.port,
                ublk_sys::UBLK_U_CMD_START_USER_RECOVERY,
                cmd,
                Box::new(()),
            )
            .await
            .map_err(|error| {
                // A command before this one may have acted.
                if interrupted {
                    CtrlError::Lost {
                        op: CtrlOp::StartUserRecovery,
                    }
                } else {
                    CtrlOp::StartUserRecovery.failed(error)
                }
            })?;
            match res {
                0 => return Ok(()),
                errno if errno == -libc::EINTR => {
                    interrupted = true;
                    if deadline.is_some_and(|end| tokio::time::Instant::now() >= end) {
                        return Err(CtrlError::Lost {
                            op: CtrlOp::StartUserRecovery,
                        });
                    }
                }
                errno if errno == -libc::EBUSY => {
                    let pause = Duration::from_millis(20);
                    let Some(end) = deadline else {
                        tokio::time::sleep(pause).await;
                        continue;
                    };
                    let left = end.saturating_duration_since(tokio::time::Instant::now());
                    if !left.is_zero() {
                        tokio::time::sleep(pause.min(left)).await;
                        if tokio::time::Instant::now() < end {
                            continue;
                        }
                    }
                    return Err(CtrlOp::StartUserRecovery.refused(errno));
                }
                errno => return Err(CtrlOp::StartUserRecovery.refused(errno)),
            }
        }
    }

    /// UBLK_U_CMD_END_USER_RECOVERY
    ///
    /// Like START_DEV, this completes once every queue has fetched its
    /// requests, and makes the current process the device's ublk server.
    pub async fn end_user_recovery(&mut self) -> Result<(), CtrlError> {
        let cmd = ublk_sys::ublksrv_ctrl_cmd {
            data: [u64::from(std::process::id())],
            dev_id: self.device_id(CtrlOp::EndUserRecovery)?,
            queue_id: u16::MAX,
            ..Default::default()
        };
        let mut interrupted = false;
        loop {
            let (res, _) = Self::send(
                &self.port,
                ublk_sys::UBLK_U_CMD_END_USER_RECOVERY,
                cmd,
                Box::new(()),
            )
            .await
            .map_err(|error| {
                // A command before this one may have acted.
                if interrupted {
                    CtrlError::Lost {
                        op: CtrlOp::EndUserRecovery,
                    }
                } else {
                    CtrlOp::EndUserRecovery.failed(error)
                }
            })?;
            match res {
                0 => break,
                errno if errno == -libc::EINTR => interrupted = true,
                errno => return Err(CtrlOp::EndUserRecovery.refused(errno)),
            }
        }
        self.started = true;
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
#[cfg(test)]
mod scripted_port;
