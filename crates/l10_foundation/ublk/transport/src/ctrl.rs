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
use std::sync::Arc;
use std::time::Duration;

use pplx_space_ublk_uapi as ublk_sys;

use crate::ublk_caps;

mod port;

use port::ParamsPayload;
pub use port::{CtrlError, CtrlOp, CtrlPort, Payload};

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
            port: Arc::new(port),
            started: false,
        }
    }
}

pub struct UVMUblkCtrl<P> {
    pub name: String,
    pub dev_info: ublk_sys::ublksrv_ctrl_dev_info,
    /// Shared with each future of `update_size`, which does not borrow the
    /// handle.
    port: Arc<P>,
    /// True from a `start_dev` or `end_user_recovery` that succeeded until a
    /// `stop_dev` or `del_dev` that succeeded or an `add_dev` that completed.
    started: bool,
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
    /// The device id that the command `op` names. `u32::MAX` is no id: the
    /// kernel takes it in ADD_DEV only, to choose one.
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
    ) -> impl Future<Output = (std::io::Result<i32>, Box<T>)> + Send {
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
        .await;
        let res = res.map_err(|source| CtrlOp::GetFeatures.not_sent(source))?;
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
    /// `del_dev` that succeeded or an `add_dev` that completed. Both are
    /// checked at the call: a future that was made before `stop_dev` still
    /// sends its command. A handle with no device id, as after a refused
    /// `add_dev`, fails with `NoDevice` before the second check.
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

        async move {
            let dev_id = dev_id?;
            let cmd = ublk_sys::ublksrv_ctrl_cmd {
                dev_id,
                queue_id: u16::MAX,
                data: [new_sectors],
                ..Default::default()
            };

            let (res, _) =
                Self::send(&port, ublk_caps::UBLK_U_CMD_UPDATE_SIZE, cmd, Box::new(())).await;
            let res = res.map_err(|source| CtrlOp::UpdateSize.not_sent(source))?;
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
    /// keeps the device info that it had, but with no device id, and nothing
    /// that the kernel wrote. A command that is not sent leaves the handle
    /// unchanged. So does a call that is dropped while the command is in
    /// flight: when the kernel chose the device id, the kernel then has a
    /// device that this handle does not know.
    pub async fn add_dev(&mut self) -> Result<(), CtrlError> {
        // The ADD_DEV command needs: dev_info.dev_id == ublksrv_ctrl_cmd.dev_id.
        // The builder defaults to u32::MAX, which asks the kernel to assign an ID.
        let cmd = ublk_sys::ublksrv_ctrl_cmd {
            dev_id: self.dev_info.dev_id,
            // NOTE: the ADD_DEV command will check queue_id == (u16)-1
            queue_id: u16::MAX,
            ..Default::default()
        };
        let (res, dev_info) = Self::send(
            &self.port,
            ublk_sys::UBLK_U_CMD_ADD_DEV,
            cmd,
            Box::new(self.dev_info),
        )
        .await;
        let res = res.map_err(|source| CtrlOp::AddDev.not_sent(source))?;
        if res != 0 {
            // The kernel can write the device info and then fail the command.
            // This call made no device, so the handle must not keep the id
            // that was written. A device that the handle held before this call
            // is not deleted.
            self.dev_info.dev_id = u32::MAX;
            self.started = false;
            return Err(CtrlOp::AddDev.refused(res));
        }
        self.dev_info = *dev_info;
        self.started = false;
        Ok(())
    }

    #[tracing::instrument(skip_all, fields(dev_id=self.dev_info.dev_id), err(Debug))]
    pub async fn del_dev(&mut self) -> Result<(), CtrlError> {
        let cmd = ublk_sys::ublksrv_ctrl_cmd {
            dev_id: self.device_id(CtrlOp::DelDev)?,
            queue_id: u16::MAX,
            ..Default::default()
        };
        let mut interrupted = false;
        loop {
            let (res, _) =
                Self::send(&self.port, ublk_sys::UBLK_U_CMD_DEL_DEV, cmd, Box::new(())).await;
            let res = res.map_err(|source| CtrlOp::DelDev.not_sent(source))?;
            match res {
                0 => break,
                errno if errno == -libc::EINTR => {
                    tracing::info!("del_dev encounter EINTR, just retry");
                    interrupted = true;
                    continue;
                }
                // The driver marks the device as deleted before it waits for
                // the number, and EINTR ends that wait.
                errno if errno == -libc::ENODEV && interrupted => break,
                errno => return Err(CtrlOp::DelDev.refused(errno)),
            }
        }
        self.started = false;
        Ok(())
    }

    pub async fn start_dev(&mut self) -> Result<(), CtrlError> {
        let cmd = ublk_sys::ublksrv_ctrl_cmd {
            data: [u64::from(std::process::id())],
            dev_id: self.device_id(CtrlOp::StartDev)?,
            queue_id: u16::MAX,
            ..Default::default()
        };
        loop {
            let (res, _) = Self::send(
                &self.port,
                ublk_sys::UBLK_U_CMD_START_DEV,
                cmd,
                Box::new(()),
            )
            .await;
            let res = res.map_err(|source| CtrlOp::StartDev.not_sent(source))?;
            match res {
                0 => break,
                // if encounter EINTR, just retry
                errno if errno == -libc::EINTR => continue,
                errno => return Err(CtrlOp::StartDev.refused(errno)),
            }
        }
        self.started = true;
        Ok(())
    }

    pub async fn stop_dev(&mut self) -> Result<(), CtrlError> {
        let dev_id = self.device_id(CtrlOp::StopDev)?;
        tracing::debug!(dev_id, "begin to stop_dev");
        let cmd = ublk_sys::ublksrv_ctrl_cmd {
            dev_id,
            queue_id: u16::MAX,
            ..Default::default()
        };
        let (res, _) =
            Self::send(&self.port, ublk_sys::UBLK_U_CMD_STOP_DEV, cmd, Box::new(())).await;
        let res = res.map_err(|source| CtrlOp::StopDev.not_sent(source))?;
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
        .await;
        let res = res.map_err(|source| CtrlOp::SetParams.not_sent(source))?;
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
        .await;
        let res = res.map_err(|source| CtrlOp::GetParams.not_sent(source))?;
        if res != 0 {
            return Err(CtrlOp::GetParams.refused(res));
        }
        Ok((*params).into())
    }

    /// UBLK_U_CMD_START_USER_RECOVERY
    ///
    /// The kernel returns `EBUSY` until the previous ublk server has released
    /// `/dev/ublkcN` and the device is quiesced, so retry until `timeout`.
    /// A `timeout` too long for the clock to hold, such as [`Duration::MAX`],
    /// sets no deadline: `EBUSY` is then retried without end.
    pub async fn start_user_recovery(&mut self, timeout: Duration) -> Result<(), CtrlError> {
        let cmd = ublk_sys::ublksrv_ctrl_cmd {
            dev_id: self.device_id(CtrlOp::StartUserRecovery)?,
            queue_id: u16::MAX,
            ..Default::default()
        };
        let deadline = tokio::time::Instant::now().checked_add(timeout);
        loop {
            let (res, _) = Self::send(
                &self.port,
                ublk_sys::UBLK_U_CMD_START_USER_RECOVERY,
                cmd,
                Box::new(()),
            )
            .await;
            let res = res.map_err(|source| CtrlOp::StartUserRecovery.not_sent(source))?;
            match res {
                0 => return Ok(()),
                errno if errno == -libc::EINTR => continue,
                errno
                    if errno == -libc::EBUSY
                        && deadline.is_none_or(|end| tokio::time::Instant::now() < end) =>
                {
                    tokio::time::sleep(Duration::from_millis(20)).await;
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
        loop {
            let (res, _) = Self::send(
                &self.port,
                ublk_sys::UBLK_U_CMD_END_USER_RECOVERY,
                cmd,
                Box::new(()),
            )
            .await;
            let res = res.map_err(|source| CtrlOp::EndUserRecovery.not_sent(source))?;
            match res {
                0 => break,
                errno if errno == -libc::EINTR => continue,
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
    /// flight leaves the handle with the device info that it had.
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
        .await;
        // The kernel can write the device info and then fail the command.
        self.dev_info = *dev_info;
        let res = res.map_err(|source| CtrlOp::GetDevInfo.not_sent(source))?;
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
