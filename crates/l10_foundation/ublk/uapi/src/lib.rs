//! Rust definitions of the Linux ublk (userspace block device) kernel
//! interface: the command numbers, flags and `#[repr(C)]` structs that a ublk
//! server exchanges with the `ublk_drv` driver.
//!
//! Every item is written by hand to mirror the C header that `README.md`
//! names: its names, values, field order and field types. A constant is a
//! `u32` when its value fits, a `u64` when it does not, and an `i32` when it
//! is negative; that is also so for the feature flags, which the header
//! writes as 64-bit values; five constants do not follow the rule: the three
//! bit masks are `u64`, as the header writes them with `1ULL`, because they
//! are used on a 64-bit offset, and `UBLK_IO_RES_OK` and
//! `UBLK_IO_RES_NEED_GET_DATA` are `i32`, so that the three result codes,
//! which are compared with a signed result, have one type. Nothing here talks
//! to the kernel: the crate holds declarations and one pure function.

#![allow(non_camel_case_types, reason = "the structs keep the C header's names")]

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

// Per-request I/O commands as plain opcodes, the older form.
pub const UBLK_IO_FETCH_REQ: u32 = 0x20;
pub const UBLK_IO_COMMIT_AND_FETCH_REQ: u32 = 0x21;
pub const UBLK_IO_NEED_GET_DATA: u32 = 0x22;

// The same in ioctl encoding, with the 16-byte size of `ublksrv_io_cmd`.
pub const UBLK_U_IO_FETCH_REQ: u32 = 0xc010_7520;
pub const UBLK_U_IO_COMMIT_AND_FETCH_REQ: u32 = 0xc010_7521;
pub const UBLK_U_IO_NEED_GET_DATA: u32 = 0xc010_7522;
pub const UBLK_U_IO_REGISTER_IO_BUF: u32 = 0xc010_7523;
pub const UBLK_U_IO_UNREGISTER_IO_BUF: u32 = 0xc010_7524;

// Results the driver posts for an I/O command. ABORT is `-ENODEV`.
pub const UBLK_IO_RES_OK: i32 = 0;
pub const UBLK_IO_RES_NEED_GET_DATA: i32 = 1;
pub const UBLK_IO_RES_ABORT: i32 = -19;

// Offsets in the device's character file: where a queue's request
// descriptors are mapped, and where request data is read and written.
pub const UBLKSRV_CMD_BUF_OFFSET: u32 = 0;
pub const UBLKSRV_IO_BUF_OFFSET: u32 = 0x8000_0000;
pub const UBLK_MAX_QUEUE_DEPTH: u32 = 4096;

// How a data offset past `UBLKSRV_IO_BUF_OFFSET` is split into a position
// inside the request buffer, a request tag and a queue id.
pub const UBLK_IO_BUF_OFF: u32 = 0;
pub const UBLK_IO_BUF_BITS: u32 = 25;
pub const UBLK_IO_BUF_BITS_MASK: u64 = (1 << UBLK_IO_BUF_BITS) - 1;
pub const UBLK_TAG_OFF: u32 = UBLK_IO_BUF_BITS;
pub const UBLK_TAG_BITS: u32 = 16;
pub const UBLK_TAG_BITS_MASK: u64 = (1 << UBLK_TAG_BITS) - 1;
pub const UBLK_QID_OFF: u32 = UBLK_TAG_OFF + UBLK_TAG_BITS;
pub const UBLK_QID_BITS: u32 = 12;
pub const UBLK_QID_BITS_MASK: u64 = (1 << UBLK_QID_BITS) - 1;
pub const UBLK_MAX_NR_QUEUES: u32 = 1 << UBLK_QID_BITS;
pub const UBLKSRV_IO_BUF_TOTAL_BITS: u32 = UBLK_QID_OFF + UBLK_QID_BITS;
pub const UBLKSRV_IO_BUF_TOTAL_SIZE: u64 = 1 << UBLKSRV_IO_BUF_TOTAL_BITS;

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

// Request operations, the low 8 bits of `ublksrv_io_desc.op_flags`.
pub const UBLK_IO_OP_READ: u32 = 0;
pub const UBLK_IO_OP_WRITE: u32 = 1;
pub const UBLK_IO_OP_FLUSH: u32 = 2;
pub const UBLK_IO_OP_DISCARD: u32 = 3;
pub const UBLK_IO_OP_WRITE_SAME: u32 = 4;
pub const UBLK_IO_OP_WRITE_ZEROES: u32 = 5;
pub const UBLK_IO_OP_ZONE_OPEN: u32 = 10;
pub const UBLK_IO_OP_ZONE_CLOSE: u32 = 11;
pub const UBLK_IO_OP_ZONE_FINISH: u32 = 12;
pub const UBLK_IO_OP_ZONE_APPEND: u32 = 13;
pub const UBLK_IO_OP_ZONE_RESET_ALL: u32 = 14;
pub const UBLK_IO_OP_ZONE_RESET: u32 = 15;
pub const UBLK_IO_OP_REPORT_ZONES: u32 = 18;

// Request flags, the upper 24 bits of `ublksrv_io_desc.op_flags`.
pub const UBLK_IO_F_FAILFAST_DEV: u32 = 1 << 8;
pub const UBLK_IO_F_FAILFAST_TRANSPORT: u32 = 1 << 9;
pub const UBLK_IO_F_FAILFAST_DRIVER: u32 = 1 << 10;
pub const UBLK_IO_F_META: u32 = 1 << 11;
pub const UBLK_IO_F_FUA: u32 = 1 << 13;
pub const UBLK_IO_F_NOUNMAP: u32 = 1 << 15;
pub const UBLK_IO_F_SWAP: u32 = 1 << 16;
pub const UBLK_IO_F_NEED_REG_BUF: u32 = 1 << 17;

/// One block request, as the driver describes it to the server.
#[derive(Debug, Default, Clone, Copy)]
#[repr(C)]
pub struct ublksrv_io_desc {
    pub op_flags: u32,
    /// In the header an anonymous union (v6.18 line 423) with `nr_zones`, the
    /// name of these 4 bytes for `UBLK_IO_OP_REPORT_ZONES` (line 425).
    pub nr_sectors: u32,
    pub start_sector: u64,
    pub addr: u64,
}

// Flags of `ublk_auto_buf_reg.flags`.
pub const UBLK_AUTO_BUF_REG_FALLBACK: u32 = 1;
pub const UBLK_AUTO_BUF_REG_F_MASK: u32 = UBLK_AUTO_BUF_REG_FALLBACK;

/// Where the driver registers a request's buffer under `UBLK_F_AUTO_BUF_REG`.
#[derive(Debug, Default, Clone, Copy)]
#[repr(C)]
pub struct ublk_auto_buf_reg {
    pub index: u16,
    pub flags: u8,
    pub reserved0: u8,
    pub reserved1: u32,
}

/// Packs `buf` into the 64-bit address field of a fetch or commit command:
/// `index` in bits 0-15, `flags` in bits 16-23, `reserved0` in bits 24-31 and
/// `reserved1` in bits 32-63.
#[must_use]
pub fn ublk_auto_buf_reg_to_sqe_addr(buf: &ublk_auto_buf_reg) -> u64 {
    u64::from(buf.index)
        | (u64::from(buf.flags) << 16)
        | (u64::from(buf.reserved0) << 24)
        | (u64::from(buf.reserved1) << 32)
}

/// The payload of every I/O command.
#[derive(Debug, Default, Clone, Copy)]
#[repr(C)]
pub struct ublksrv_io_cmd {
    pub q_id: u16,
    pub tag: u16,
    pub result: i32,
    /// In the header an anonymous union (v6.18 line 511) with
    /// `zone_append_lba`: on a `UBLK_F_ZONED` device these 8 bytes pass back
    /// the block address of a `UBLK_IO_OP_ZONE_APPEND` (lines 518-524).
    pub addr: u64,
}

// Flags of `ublk_param_basic.attrs`.
pub const UBLK_ATTR_READ_ONLY: u32 = 1;
pub const UBLK_ATTR_ROTATIONAL: u32 = 1 << 1;
pub const UBLK_ATTR_VOLATILE_CACHE: u32 = 1 << 2;
pub const UBLK_ATTR_FUA: u32 = 1 << 3;

/// Basic block-device limits: block sizes as shifts, sizes in 512-byte sectors.
#[derive(Debug, Default, Clone, Copy)]
#[repr(C)]
pub struct ublk_param_basic {
    pub attrs: u32,
    pub logical_bs_shift: u8,
    pub physical_bs_shift: u8,
    pub io_opt_shift: u8,
    pub io_min_shift: u8,
    pub max_sectors: u32,
    pub chunk_sectors: u32,
    pub dev_sectors: u64,
    pub virt_boundary_mask: u64,
}

/// Discard and write-zeroes limits.
#[derive(Debug, Default, Clone, Copy)]
#[repr(C)]
pub struct ublk_param_discard {
    pub discard_alignment: u32,
    pub discard_granularity: u32,
    pub max_discard_sectors: u32,
    pub max_write_zeroes_sectors: u32,
    pub max_discard_segments: u16,
    pub reserved0: u16,
}

/// Device numbers of the character and the block device, filled by the driver.
#[derive(Debug, Default, Clone, Copy)]
#[repr(C)]
pub struct ublk_param_devt {
    pub char_major: u32,
    pub char_minor: u32,
    pub disk_major: u32,
    pub disk_minor: u32,
}

/// Limits of a zoned device.
#[derive(Debug, Default, Clone, Copy)]
#[repr(C)]
pub struct ublk_param_zoned {
    pub max_open_zones: u32,
    pub max_active_zones: u32,
    pub max_zone_append_sectors: u32,
    pub reserved: [u8; 20],
}

/// Memory alignment of request data.
#[derive(Debug, Default, Clone, Copy)]
#[repr(C)]
pub struct ublk_param_dma_align {
    pub alignment: u32,
    pub pad: [u8; 4],
}

pub const UBLK_MIN_SEGMENT_SIZE: u32 = 4096;

/// Segment limits.
#[derive(Debug, Default, Clone, Copy)]
#[repr(C)]
pub struct ublk_param_segment {
    pub seg_boundary_mask: u64,
    pub max_segment_size: u32,
    pub max_segments: u16,
    pub pad: [u8; 2],
}

// Bits of `ublk_params.types`: which parameter blocks are set.
pub const UBLK_PARAM_TYPE_BASIC: u32 = 1;
pub const UBLK_PARAM_TYPE_DISCARD: u32 = 1 << 1;
pub const UBLK_PARAM_TYPE_DEVT: u32 = 1 << 2;
pub const UBLK_PARAM_TYPE_ZONED: u32 = 1 << 3;
pub const UBLK_PARAM_TYPE_DMA_ALIGN: u32 = 1 << 4;
pub const UBLK_PARAM_TYPE_SEGMENT: u32 = 1 << 5;

/// The device parameters that `SET_PARAMS` and `GET_PARAMS` carry: 136 bytes,
/// as in Linux v6.18. A kernel whose struct is shorter (64 bytes in v6.1, 112
/// in v6.12) uses only its own size and returns no error. It clears the
/// `types` bits it does not know, so `UBLK_PARAM_TYPE_DMA_ALIGN` and
/// `UBLK_PARAM_TYPE_SEGMENT` are dropped without an error before v6.15, and
/// `GET_PARAMS` fills only the kernel's own size. `README.md` names the
/// driver lines this is read from; it was not run on a kernel.
#[derive(Debug, Default, Clone, Copy)]
#[repr(C)]
pub struct ublk_params {
    pub len: u32,
    pub types: u32,
    pub basic: ublk_param_basic,
    pub discard: ublk_param_discard,
    pub devt: ublk_param_devt,
    pub zoned: ublk_param_zoned,
    pub dma: ublk_param_dma_align,
    pub seg: ublk_param_segment,
}

#[cfg(test)]
mod tests;

/// The plain functions of `examples/gen_expected.rs`, taken in for their tests
/// only: a normal build of the library compiles none of them.
#[cfg(test)]
mod generator;

#[cfg(test)]
mod generator_tests;
