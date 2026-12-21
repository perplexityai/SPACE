//! Rust definitions of the Linux ublk (userspace block device) kernel
//! interface: the command numbers, flags and `#[repr(C)]` structs that a ublk
//! server exchanges with the `ublk_drv` driver.
//!
//! Only the control side of the header is here: the control commands, the
//! feature flags, the device states and the two control structs. The device
//! parameters and the I/O side are not here; the next change adds them.
//!
//! Every item is written by hand to mirror the C header that `README.md`
//! names: its names, values, field order and field types. A constant is a
//! `u32` when its value fits, a `u64` when it does not, and an `i32` when it
//! is negative; that is also so for the feature flags, which the header
//! writes as 64-bit values. Nothing here talks to the kernel: the crate
//! holds only declarations.

#![allow(non_camel_case_types)]

// Control commands as plain opcodes, the older form.
pub const UBLK_CMD_GET_QUEUE_AFFINITY: u32 = 0x01;
pub const UBLK_CMD_GET_DEV_INFO: u32 = 0x02;
pub const UBLK_CMD_ADD_DEV: u32 = 0x04;
pub const UBLK_CMD_DEL_DEV: u32 = 0x05;
pub const UBLK_CMD_START_DEV: u32 = 0x06;
pub const UBLK_CMD_STOP_DEV: u32 = 0x07;
pub const UBLK_CMD_SET_PARAMS: u32 = 0x08;
pub const UBLK_CMD_GET_PARAMS: u32 = 0x09;
pub const UBLK_CMD_START_USER_RECOVERY: u32 = 0x10;
pub const UBLK_CMD_END_USER_RECOVERY: u32 = 0x11;
pub const UBLK_CMD_GET_DEV_INFO2: u32 = 0x12;

// The same commands in ioctl encoding: a direction (0x80 read, 0xc0 read and
// write), the 32-byte size of `ublksrv_ctrl_cmd`, the type `u` and the opcode.
pub const UBLK_U_CMD_GET_QUEUE_AFFINITY: u32 = 0x8020_7501;
pub const UBLK_U_CMD_GET_DEV_INFO: u32 = 0x8020_7502;
pub const UBLK_U_CMD_ADD_DEV: u32 = 0xc020_7504;
pub const UBLK_U_CMD_DEL_DEV: u32 = 0xc020_7505;
pub const UBLK_U_CMD_START_DEV: u32 = 0xc020_7506;
pub const UBLK_U_CMD_STOP_DEV: u32 = 0xc020_7507;
pub const UBLK_U_CMD_SET_PARAMS: u32 = 0xc020_7508;
pub const UBLK_U_CMD_GET_PARAMS: u32 = 0x8020_7509;
pub const UBLK_U_CMD_START_USER_RECOVERY: u32 = 0xc020_7510;
pub const UBLK_U_CMD_END_USER_RECOVERY: u32 = 0xc020_7511;
pub const UBLK_U_CMD_GET_DEV_INFO2: u32 = 0x8020_7512;
pub const UBLK_U_CMD_GET_FEATURES: u32 = 0x8020_7513;
pub const UBLK_U_CMD_DEL_DEV_ASYNC: u32 = 0x8020_7514;
pub const UBLK_U_CMD_UPDATE_SIZE: u32 = 0xc020_7515;
pub const UBLK_U_CMD_QUIESCE_DEV: u32 = 0xc020_7516;

// Size in bytes of the feature bitmap that `UBLK_U_CMD_GET_FEATURES` returns.
pub const UBLK_FEATURES_LEN: u32 = 8;

// Device feature flags, carried in the 64-bit `ublksrv_ctrl_dev_info.flags`.
pub const UBLK_F_SUPPORT_ZERO_COPY: u32 = 1;
pub const UBLK_F_URING_CMD_COMP_IN_TASK: u32 = 1 << 1;
pub const UBLK_F_NEED_GET_DATA: u32 = 1 << 2;
pub const UBLK_F_USER_RECOVERY: u32 = 1 << 3;
pub const UBLK_F_USER_RECOVERY_REISSUE: u32 = 1 << 4;
pub const UBLK_F_UNPRIVILEGED_DEV: u32 = 1 << 5;
pub const UBLK_F_CMD_IOCTL_ENCODE: u32 = 1 << 6;
pub const UBLK_F_USER_COPY: u32 = 1 << 7;
pub const UBLK_F_ZONED: u32 = 1 << 8;
pub const UBLK_F_USER_RECOVERY_FAIL_IO: u32 = 1 << 9;
pub const UBLK_F_UPDATE_SIZE: u32 = 1 << 10;
pub const UBLK_F_AUTO_BUF_REG: u32 = 1 << 11;
pub const UBLK_F_QUIESCE: u32 = 1 << 12;
pub const UBLK_F_PER_IO_DAEMON: u32 = 1 << 13;
pub const UBLK_F_BUF_REG_OFF_DAEMON: u32 = 1 << 14;

// Device states, as read from `ublksrv_ctrl_dev_info.state`.
pub const UBLK_S_DEV_DEAD: u32 = 0;
pub const UBLK_S_DEV_LIVE: u32 = 1;
pub const UBLK_S_DEV_QUIESCED: u32 = 2;
pub const UBLK_S_DEV_FAIL_IO: u32 = 3;

/// The payload of every control command.
#[derive(Debug, Default, Clone, Copy)]
#[repr(C)]
pub struct ublksrv_ctrl_cmd {
    pub dev_id: u32,
    pub queue_id: u16,
    pub len: u16,
    pub addr: u64,
    pub data: [u64; 1],
    pub dev_path_len: u16,
    pub pad: u16,
    pub reserved: u32,
}

/// What the driver knows about one device: its queues, state, owner and flags.
#[derive(Debug, Default, Clone, Copy)]
#[repr(C)]
pub struct ublksrv_ctrl_dev_info {
    pub nr_hw_queues: u16,
    pub queue_depth: u16,
    pub state: u16,
    pub pad0: u16,
    pub max_io_buf_bytes: u32,
    pub dev_id: u32,
    pub ublksrv_pid: i32,
    pub pad1: u32,
    pub flags: u64,
    pub ublksrv_flags: u64,
    pub owner_uid: u32,
    pub owner_gid: u32,
    pub reserved1: u64,
    pub reserved2: u64,
}

#[cfg(test)]
mod tests;
