//! Tests added to the ported file. No test needs a ublk device: the commands
//! go to a scripted port, and each expected value is written here and not
//! taken from the crate.

use std::fs::{self, Permissions};
use std::future::Future;
use std::io::{self, Read, Seek, Write};
use std::num::NonZeroU64;
use std::os::unix::fs::PermissionsExt;
use std::pin::{Pin, pin};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::task::{Context, Poll, Waker};
use std::thread;
use std::time::Duration;

use super::scripted_port::{Header, Reply, ScriptedCtrlPort, Sent};
use super::*;

/// `UBLK_U_CMD_GET_FEATURES`, `_IOR('u', 0x13, struct ublksrv_ctrl_cmd)`.
const GET_FEATURES: u32 = 0x8020_7513;
/// `UBLK_U_CMD_GET_DEV_INFO`, `_IOR('u', 0x02, struct ublksrv_ctrl_cmd)`.
const GET_DEV_INFO: u32 = 0x8020_7502;
/// `UBLK_U_CMD_ADD_DEV`, `_IOWR('u', 0x04, struct ublksrv_ctrl_cmd)`.
const ADD_DEV: u32 = 0xc020_7504;
/// `UBLK_U_CMD_DEL_DEV_ASYNC`, `_IOR('u', 0x14, struct ublksrv_ctrl_cmd)`.
const DEL_DEV_ASYNC: u32 = 0x8020_7514;
/// `UBLK_U_CMD_START_DEV`, `_IOWR('u', 0x06, struct ublksrv_ctrl_cmd)`.
const START_DEV: u32 = 0xc020_7506;
/// `UBLK_U_CMD_STOP_DEV`, `_IOWR('u', 0x07, struct ublksrv_ctrl_cmd)`.
const STOP_DEV: u32 = 0xc020_7507;
/// `UBLK_U_CMD_SET_PARAMS`, `_IOWR('u', 0x08, struct ublksrv_ctrl_cmd)`.
const SET_PARAMS: u32 = 0xc020_7508;
/// `UBLK_U_CMD_GET_PARAMS`, `_IOR('u', 0x09, struct ublksrv_ctrl_cmd)`.
const GET_PARAMS: u32 = 0x8020_7509;
/// `UBLK_U_CMD_START_USER_RECOVERY`, `_IOWR('u', 0x10, struct ublksrv_ctrl_cmd)`.
const START_USER_RECOVERY: u32 = 0xc020_7510;
/// `UBLK_U_CMD_END_USER_RECOVERY`, `_IOWR('u', 0x11, struct ublksrv_ctrl_cmd)`.
const END_USER_RECOVERY: u32 = 0xc020_7511;
/// `UBLK_U_CMD_UPDATE_SIZE`, `_IOWR('u', 0x15, struct ublksrv_ctrl_cmd)`.
const UPDATE_SIZE: u32 = 0xc020_7515;

const COMMAND_END_LIMIT: Duration = Duration::from_secs(10);
pub(super) const LIMITS: CtrlLimits = CtrlLimits::new(COMMAND_END_LIMIT);

fn ctrl(script: impl IntoIterator<Item = Reply>) -> UVMUblkCtrl<ScriptedCtrlPort> {
    UVMUblkCtrlBuilder::new()
        .with_port(ScriptedCtrlPort::new(script), LIMITS)
        .of_its_own_process()
}

#[test]
fn a_command_is_the_header_in_kernel_field_order_and_then_zeros() {
    let mut payload = 0u64;
    let bytes = encode(
        ublk_sys::ublksrv_ctrl_cmd {
            dev_id: 0x0403_0201,
            queue_id: 0x0605,
            len: 0x0807,
            addr: 0x100f_0e0d_0c0b_0a09,
            data: [0x1817_1615_1413_1211],
            dev_path_len: 0x1a19,
            pad: 0x1c1b,
            reserved: 0x201f_1e1d,
        },
        &mut payload,
    );
    // `addr` and `len` are those of the payload, whatever the header held.
    assert_eq!(
        Header::parse(&bytes),
        Header {
            dev_id: 0x0403_0201,
            queue_id: 0x0605,
            len: 8,
            addr: (&raw const payload) as u64,
            data: 0x1817_1615_1413_1211,
            dev_path_len: 0x1a19,
            pad: 0x1c1b,
            reserved: 0x201f_1e1d,
        }
    );
    assert_eq!(bytes[32..], [0; 48]);
}

#[test]
fn the_handle_holds_the_builders_values_or_defaults_the_pid_and_the_cdev_path() {
    let defaults = ctrl([]);
    assert_eq!(defaults.name, "unknown");
    let info = defaults.dev_info;
    assert_eq!(
        (info.nr_hw_queues, info.queue_depth, info.max_io_buf_bytes),
        (1, 16, 256 * 1024)
    );
    assert_eq!(
        (info.dev_id, info.flags, info.ublksrv_flags),
        (u32::MAX, 0, 0)
    );
    assert_eq!(
        defaults.get_cdev_path(),
        PathBuf::from("/dev/ublkc4294967295")
    );

    let set = UVMUblkCtrlBuilder::new()
        .name("disk")
        .nr_queues(3)
        .depth(64)
        .max_io_buf_bytes(IoBufBytes::new(4096).unwrap())
        .user_recovery(true)
        .owner_tag(NonZeroU64::new(0xfeed).unwrap())
        .dev_id(7)
        .with_port(ScriptedCtrlPort::new([]), LIMITS)
        .of_its_own_process();
    assert_eq!(set.name, "disk");
    let info = set.dev_info;
    assert_eq!(
        (info.nr_hw_queues, info.queue_depth, info.max_io_buf_bytes),
        (3, 64, 4096)
    );
    assert_eq!(
        (info.dev_id, info.flags, info.ublksrv_flags),
        (7, (1 << 3) | (1 << 4), 0xfeed)
    );
    assert_eq!(u32::try_from(info.ublksrv_pid).unwrap(), std::process::id());
    // The kernel fills the other fields; the handle starts with them at 0.
    assert_eq!((info.state, info.pad0, info.pad1), (0, 0, 0));
    assert_eq!((info.owner_uid, info.owner_gid), (0, 0));
    assert_eq!((info.reserved1, info.reserved2), (0, 0));
    assert_eq!(set.get_cdev_path(), PathBuf::from("/dev/ublkc7"));
    assert_eq!(set.dev_info().dev_id, 7);
}

#[test]
fn every_switch_on_gives_the_user_recovery_flags_and_no_zero_copy_flag() {
    let flags = |builder: UVMUblkCtrlBuilder<'_>| {
        builder
            .with_port(ScriptedCtrlPort::new([]), LIMITS)
            .of_its_own_process()
            .dev_info
            .flags
    };
    assert_eq!(flags(UVMUblkCtrlBuilder::new()), 0);

    let every_switch = flags(UVMUblkCtrlBuilder::new().user_recovery(true));
    assert_eq!(every_switch, ublk_caps::USER_RECOVERY_FLAGS);
    let zero_copy =
        u64::from(ublk_sys::UBLK_F_SUPPORT_ZERO_COPY) | u64::from(ublk_sys::UBLK_F_AUTO_BUF_REG);
    assert_eq!(every_switch & zero_copy, 0);
}

#[tokio::test]
async fn get_features_sends_one_command_and_returns_the_word_the_kernel_wrote() {
    let ctrl = ctrl([Reply::writes(&0x7fff_u64.to_ne_bytes())]);
    assert_eq!(ctrl.get_features().await.unwrap(), 0x7fff);

    // `complete` of the scripted port asserted that `addr` is the address of
    // the payload that the port held.
    let sent = ctrl.port.sent();
    let [
        Sent {
            op,
            header,
            tail,
            payload,
        },
    ] = &sent[..]
    else {
        panic!("one command, got {sent:?}");
    };
    assert_eq!(*op, GET_FEATURES);
    assert_eq!(*payload, [0; 8]);
    assert_eq!(
        Header { addr: 0, ..*header },
        Header {
            queue_id: u16::MAX,
            len: 8,
            ..Header::default()
        }
    );
    assert_eq!(*tail, [0; 48]);
    // The payload went back to the call: the port freed nothing.
    assert_eq!((ctrl.port.in_flight(), ctrl.port.freed()), (0, 0));
}

#[test]
fn the_port_keeps_the_reply_buffer_of_a_dropped_call_until_the_completion() {
    let ctrl = ctrl([Reply::writes(&0x7fff_u64.to_ne_bytes()).later()]);

    // A call that is dropped before its first poll sends nothing.
    drop(ctrl.get_features());
    assert_eq!((ctrl.port.in_flight(), ctrl.port.freed()), (0, 0));

    // The first poll sends the command. The kernel does not complete it.
    let mut call = Box::pin(ctrl.get_features());
    let poll = call.as_mut().poll(&mut Context::from_waker(Waker::noop()));
    assert!(matches!(poll, Poll::Pending));
    drop(call);
    // The call is gone and the command is in flight: the port holds the
    // buffer, and did not free it.
    assert_eq!((ctrl.port.in_flight(), ctrl.port.freed()), (1, 0));

    // The kernel completes the command now and writes the reply. The write
    // lands in the buffer that the port holds, and the port frees it after.
    assert_eq!(ctrl.port.complete(), 0x7fff_u64.to_ne_bytes());
    assert_eq!((ctrl.port.in_flight(), ctrl.port.freed()), (0, 1));
    assert_eq!(ctrl.port.sent().len(), 1);
}

#[tokio::test]
async fn get_features_fails_with_the_errno_of_any_result_other_than_zero() {
    // 1 is no result that the kernel gives; upstream takes every result
    // other than 0 as the negated errno, and so does the port.
    for (res, errno) in [
        (-libc::EOPNOTSUPP, libc::EOPNOTSUPP),
        (-libc::EPERM, libc::EPERM),
        (1, -1),
    ] {
        let ctrl = ctrl([Reply::completes(res)]);
        let error = ctrl.get_features().await.unwrap_err();
        assert!(
            matches!(&error, CtrlError::Request { op: CtrlOp::GetFeatures, source } if source.raw_os_error() == Some(errno)),
            "{error:?}"
        );
        assert_eq!(error.errno(), Some(errno));
        assert_eq!(error.to_string(), "get_features ctrl request");
        assert_eq!(ctrl.port.sent().len(), 1);
    }
}

#[tokio::test]
async fn get_features_tells_a_command_that_was_not_sent_from_one_the_kernel_refused() {
    let ctrl = ctrl([Reply::not_sent(io::Error::from_raw_os_error(libc::EBADF))]);
    let error = ctrl.get_features().await.unwrap_err();
    assert!(
        matches!(&error, CtrlError::Submit { op: CtrlOp::GetFeatures, source } if source.raw_os_error() == Some(libc::EBADF)),
        "{error:?}"
    );
    assert_eq!(error.errno(), Some(libc::EBADF));
    assert_eq!(error.to_string(), "send get_features ctrl cmd to ring");
    assert_eq!(
        ctrl.port.freed(),
        1,
        "a payload that was not sent is freed once"
    );

    // A cause that is no OS error has no errno.
    let ctrl = ctrl_with_closed_ring();
    let error = ctrl.get_features().await.unwrap_err();
    assert!(matches!(error, CtrlError::Submit { .. }), "{error:?}");
    assert_eq!(error.errno(), None);
}

fn ctrl_with_closed_ring() -> UVMUblkCtrl<ScriptedCtrlPort> {
    ctrl([Reply::not_sent(io::Error::other("the ring is closed"))])
}

/// The widths of the fields of `struct ublksrv_ctrl_dev_info`, in the order
/// of `include/uapi/linux/ublk_cmd.h`: nr_hw_queues, queue_depth, state,
/// pad0, max_io_buf_bytes, dev_id, ublksrv_pid, pad1, flags, ublksrv_flags,
/// owner_uid, owner_gid, reserved1, reserved2.
const DEV_INFO_WIDTHS: [usize; 14] = [2, 2, 2, 2, 4, 4, 4, 4, 8, 8, 4, 4, 8, 8];

/// The 64 bytes of a device info with these values of its fields.
fn dev_info_bytes(fields: [u64; 14]) -> Vec<u8> {
    let mut bytes = Vec::new();
    for (value, width) in fields.into_iter().zip(DEV_INFO_WIDTHS) {
        match width {
            2 => bytes.extend(u16::try_from(value).unwrap().to_ne_bytes()),
            4 => bytes.extend(u32::try_from(value).unwrap().to_ne_bytes()),
            _ => bytes.extend(value.to_ne_bytes()),
        }
    }
    assert_eq!(bytes.len(), 64);
    bytes
}

fn dev_info_fields(info: &ublk_sys::ublksrv_ctrl_dev_info) -> [u64; 14] {
    [
        info.nr_hw_queues.into(),
        info.queue_depth.into(),
        info.state.into(),
        info.pad0.into(),
        info.max_io_buf_bytes.into(),
        info.dev_id.into(),
        u64::try_from(info.ublksrv_pid).unwrap(),
        info.pad1.into(),
        info.flags,
        info.ublksrv_flags,
        info.owner_uid.into(),
        info.owner_gid.into(),
        info.reserved1,
        info.reserved2,
    ]
}

/// The process id, read from the name that `/proc/self` points to.
fn pid() -> u64 {
    let link = std::fs::read_link("/proc/self").unwrap();
    link.to_str().unwrap().parse().unwrap()
}

/// A handle with user recovery and an owner tag. `dev_id` is the id of the
/// builder: `u32::MAX` asks the kernel to choose one.
fn ctrl_of(dev_id: u32, script: impl IntoIterator<Item = Reply>) -> UVMUblkCtrl<ScriptedCtrlPort> {
    UVMUblkCtrlBuilder::new()
        .user_recovery(true)
        .owner_tag(NonZeroU64::new(0xfeed).unwrap())
        .dev_id(dev_id)
        .with_port(ScriptedCtrlPort::new(script), LIMITS)
        .of_its_own_process()
}

/// The device info of `ctrl_of(dev_id, ..)` before any command.
fn built(dev_id: u32) -> [u64; 14] {
    let recovery = (1 << 3) | (1 << 4);
    [
        1,
        16,
        0,
        0,
        256 * 1024,
        dev_id.into(),
        pid(),
        0,
        recovery,
        0xfeed,
        0,
        0,
        0,
        0,
    ]
}

/// A device info that the scripted kernel writes. Each field differs from
/// the one of `built`, but the tag and the four fields that are 0 in both:
/// the two pads and the two reserved words.
const KERNEL_WROTE: [u64; 14] = [
    2, 32, 1, 0, 4096, 5, 4242, 0, 0x58, 0xfeed, 1000, 1001, 0, 0,
];

fn assert_refused(error: &CtrlError, op: CtrlOp, errno: i32, text: &str) {
    assert!(
        matches!(error, CtrlError::Request { op: named, source } if *named == op && source.raw_os_error() == Some(errno)),
        "{error:?}"
    );
    assert_eq!(error.errno(), Some(errno));
    assert_eq!(error.to_string(), text);
}

fn assert_not_sent(error: &CtrlError, op: CtrlOp, text: &str) {
    assert!(
        matches!(error, CtrlError::Submit { op: named, source } if *named == op && source.raw_os_error() == Some(libc::EBADF)),
        "{error:?}"
    );
    assert_eq!(error.errno(), Some(libc::EBADF));
    assert_eq!(error.to_string(), text);
}

fn assert_no_device(error: &CtrlError, op: CtrlOp, text: &str) {
    assert!(
        matches!(error, CtrlError::NoDevice { op: named } if *named == op),
        "{error:?}"
    );
    assert_eq!(error.errno(), None);
    assert_eq!(error.to_string(), text);
}

fn assert_not_started(error: &CtrlError) {
    assert!(
        matches!(
            error,
            CtrlError::NotStarted {
                op: CtrlOp::UpdateSize
            }
        ),
        "{error:?}"
    );
    assert_eq!(error.errno(), None);
    assert_eq!(error.to_string(), "update_size needs a started device");
}

/// A handle of device 7 that has started it, so that it may send
/// `update_size`. The first command of its port is START_DEV.
fn started(script: impl IntoIterator<Item = Reply>) -> UVMUblkCtrl<ScriptedCtrlPort> {
    let script = std::iter::once(Reply::completes(0)).chain(script);
    let mut ctrl = ctrl_of(7, script.collect::<Vec<_>>());
    let mut call = Box::pin(ctrl.start_dev());
    let poll = call.as_mut().poll(&mut Context::from_waker(Waker::noop()));
    assert!(matches!(poll, Poll::Ready(Ok(()))));
    drop(call);
    ctrl
}

fn ebadf() -> Reply {
    Reply::not_sent(io::Error::from_raw_os_error(libc::EBADF))
}

/// A command with no payload: `len` and `addr` are 0.
fn bare(op: u32, dev_id: u32, data: u64) -> Sent {
    Sent {
        op,
        header: Header {
            dev_id,
            queue_id: u16::MAX,
            data,
            ..Header::default()
        },
        tail: [0; 48],
        payload: Vec::new(),
    }
}

/// The number that `add_dev` picked for this command: below the driver's 2^20.
fn picked(sent: &Sent) -> u32 {
    let dev_id = sent.header.dev_id;
    assert!(dev_id < 1 << 20, "{dev_id}");
    dev_id
}

/// A caller that names no number gets a random one, not the lowest free one:
/// a taken one is followed by another, up to a bound.
#[tokio::test]
async fn a_picked_number_that_is_taken_is_followed_by_another() {
    let exists = || Reply::completes(-libc::EEXIST);
    let good = Reply::writes(&dev_info_bytes(KERNEL_WROTE));
    let mut ctrl = ctrl_of(u32::MAX, [exists(), good]);
    ctrl.add_dev().await.unwrap();
    let sent = ctrl.port.sent();
    assert_ne!(picked(&sent[0]), picked(&sent[1]));
    assert_eq!(sent[1].payload, dev_info_bytes(built(picked(&sent[1]))));
    assert_eq!(dev_info_fields(&ctrl.dev_info), KERNEL_WROTE);

    let taken = std::iter::repeat_with(exists).take(16);
    let mut ctrl = ctrl_of(u32::MAX, taken);
    let error = ctrl.add_dev().await.unwrap_err();
    assert!(
        matches!(error, CtrlError::NoFreeDeviceNumber { tries: 16 }),
        "{error:?}"
    );
    assert_eq!(dev_info_fields(&ctrl.dev_info), built(u32::MAX));
    let numbers: std::collections::HashSet<u32> = ctrl.port.sent().iter().map(picked).collect();
    // Sixteen draws from 2^20: all equal by chance is not to be expected.
    assert!(numbers.len() > 1, "{numbers:?}");

    // Any other refusal ends the call at once.
    let mut ctrl = ctrl_of(u32::MAX, [Reply::completes(-libc::EPERM)]);
    let error = ctrl.add_dev().await.unwrap_err();
    assert_refused(&error, CtrlOp::AddDev, libc::EPERM, "add_dev ctrl request");
    assert_eq!(ctrl.port.sent().len(), 1);

    // A number of the caller is asked for once, and not changed.
    let mut ctrl = ctrl_of(7, [exists()]);
    let error = ctrl.add_dev().await.unwrap_err();
    assert_refused(&error, CtrlOp::AddDev, libc::EEXIST, "add_dev ctrl request");
    assert_eq!(ctrl.port.sent()[0].header.dev_id, 7);
}

#[tokio::test]
async fn add_dev_gives_the_kernel_the_device_info_and_stores_what_the_kernel_wrote() {
    let mut ctrl = ctrl_of(u32::MAX, [Reply::writes(&dev_info_bytes(KERNEL_WROTE))]);
    ctrl.add_dev().await.unwrap();

    let sent = ctrl.port.sent();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].op, ADD_DEV);
    // `complete` of the scripted port asserted that `addr` is the address of
    // the payload that the port held.
    assert_ne!(sent[0].header.addr, 0);
    assert_eq!(
        Header {
            addr: 0,
            ..sent[0].header
        },
        Header {
            dev_id: picked(&sent[0]),
            queue_id: u16::MAX,
            len: 64,
            ..Header::default()
        }
    );
    assert_eq!(sent[0].tail, [0; 48]);
    // The kernel read the device info of the builder, with the picked number.
    assert_eq!(sent[0].payload, dev_info_bytes(built(picked(&sent[0]))));

    assert_eq!(dev_info_fields(&ctrl.dev_info), KERNEL_WROTE);
    assert_eq!(ctrl.get_cdev_path(), PathBuf::from("/dev/ublkc5"));
    assert_eq!((ctrl.port.in_flight(), ctrl.port.freed()), (0, 0));
}

#[tokio::test]
async fn add_dev_that_the_kernel_refuses_leaves_the_handle_without_a_device_id() {
    // The kernel writes the device info before the last step of ADD_DEV,
    // which can fail. Each result other than 0 is an error, also one above 0.
    for (res, errno) in [(-libc::ENOMEM, libc::ENOMEM), (1, -1)] {
        let reply = Reply::writes(&dev_info_bytes(KERNEL_WROTE)).and_completes(res);
        let mut ctrl = ctrl_of(7, [reply]);
        let error = ctrl.add_dev().await.unwrap_err();
        assert_refused(&error, CtrlOp::AddDev, errno, "add_dev ctrl request");
        assert_eq!(dev_info_fields(&ctrl.dev_info), built(u32::MAX));

        let error = ctrl.del_dev_async().await.unwrap_err();
        assert_no_device(&error, CtrlOp::DelDev, "del_dev needs a device id");
        let error = ctrl.start_dev().await.unwrap_err();
        assert_no_device(&error, CtrlOp::StartDev, "start_dev needs a device id");
        let sent = ctrl.port.sent();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].op, ADD_DEV);
    }
}

#[tokio::test]
async fn an_add_dev_after_a_refused_one_picks_a_number() {
    let mut ctrl = ctrl_of(
        7,
        [
            Reply::completes(-libc::EEXIST),
            Reply::writes(&dev_info_bytes(KERNEL_WROTE)),
        ],
    );
    ctrl.add_dev().await.unwrap_err();
    ctrl.add_dev().await.unwrap();
    let sent = ctrl.port.sent();
    assert_eq!(sent[0].header.dev_id, 7);
    assert_eq!(sent[1].payload, dev_info_bytes(built(picked(&sent[1]))));
}

#[tokio::test]
async fn a_handle_without_a_device_id_sends_no_device_command() {
    let mut handle = ctrl([]);
    let errors = [
        (CtrlOp::DelDev, handle.del_dev_async().await.unwrap_err()),
        (CtrlOp::StartDev, handle.start_dev().await.unwrap_err()),
        (CtrlOp::StopDev, handle.stop_dev().await.unwrap_err()),
        (
            CtrlOp::SetParams,
            handle
                .set_params(ublk_sys::ublk_params::default())
                .await
                .unwrap_err(),
        ),
        (CtrlOp::GetParams, handle.get_params().await.unwrap_err()),
        (CtrlOp::GetDevInfo, handle.get_dev_info().await.unwrap_err()),
        (
            CtrlOp::StartUserRecovery,
            handle
                .start_user_recovery(Duration::ZERO)
                .await
                .unwrap_err(),
        ),
        (
            CtrlOp::EndUserRecovery,
            handle.end_user_recovery().await.unwrap_err(),
        ),
        (CtrlOp::UpdateSize, handle.update_size(8).await.unwrap_err()),
    ];
    for (op, error) in errors {
        assert_no_device(&error, op, &format!("{op} needs a device id"));
    }
    assert_eq!(handle.port.sent(), Vec::new());
}

#[tokio::test]
async fn add_dev_that_is_not_sent_leaves_the_device_info() {
    let mut ctrl = ctrl_of(u32::MAX, [ebadf()]);
    let error = ctrl.add_dev().await.unwrap_err();
    assert_not_sent(&error, CtrlOp::AddDev, "send add_dev ctrl cmd to ring");
    assert_eq!(dev_info_fields(&ctrl.dev_info), built(u32::MAX));
    // The kernel never had the payload: the port freed it.
    assert_eq!((ctrl.port.in_flight(), ctrl.port.freed()), (0, 1));
}

#[test]
fn a_dropped_add_dev_leaves_the_handle_without_the_id_that_the_kernel_chose() {
    let reply = Reply::writes(&dev_info_bytes(KERNEL_WROTE)).later();
    let mut ctrl = ctrl_of(u32::MAX, [reply]);

    let mut call = Box::pin(ctrl.add_dev());
    let poll = call.as_mut().poll(&mut Context::from_waker(Waker::noop()));
    assert!(matches!(poll, Poll::Pending));
    drop(call);
    assert_eq!((ctrl.port.in_flight(), ctrl.port.freed()), (1, 0));

    // The kernel makes the device and writes its id, 5, to the copy that
    // the port holds. The port frees the copy.
    assert_eq!(ctrl.port.complete(), dev_info_bytes(KERNEL_WROTE));
    assert_eq!((ctrl.port.in_flight(), ctrl.port.freed()), (0, 1));
    // The handle did not get it.
    assert_eq!(dev_info_fields(&ctrl.dev_info), built(u32::MAX));
    assert_eq!(ctrl.get_cdev_path(), PathBuf::from("/dev/ublkc4294967295"));
}

#[tokio::test]
async fn get_dev_info_stores_what_the_kernel_wrote() {
    let mut ctrl = ctrl_of(7, [Reply::writes(&dev_info_bytes(KERNEL_WROTE))]);
    ctrl.get_dev_info().await.unwrap();

    let sent = ctrl.port.sent();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].op, GET_DEV_INFO);
    assert_ne!(sent[0].header.addr, 0);
    // No queue id: upstream leaves it at 0 for this command.
    assert_eq!(
        Header {
            addr: 0,
            ..sent[0].header
        },
        Header {
            dev_id: 7,
            len: 64,
            ..Header::default()
        }
    );
    assert_eq!(sent[0].tail, [0; 48]);
    assert_eq!(sent[0].payload, dev_info_bytes(built(7)));

    assert_eq!(dev_info_fields(&ctrl.dev_info), KERNEL_WROTE);
    assert_eq!((ctrl.port.in_flight(), ctrl.port.freed()), (0, 0));
}

#[tokio::test]
async fn get_dev_info_fails_with_the_errno_and_keeps_what_the_kernel_wrote() {
    // Each result other than 0 is an error, also one above 0.
    for (res, errno) in [(-libc::EFAULT, libc::EFAULT), (1, -1)] {
        let reply = Reply::writes(&dev_info_bytes(KERNEL_WROTE)).and_completes(res);
        let mut ctrl = ctrl_of(7, [reply]);
        let error = ctrl.get_dev_info().await.unwrap_err();
        assert_refused(
            &error,
            CtrlOp::GetDevInfo,
            errno,
            "get_dev_info ctrl request",
        );
        assert_eq!(dev_info_fields(&ctrl.dev_info), KERNEL_WROTE);
    }

    let mut ctrl = ctrl_of(7, [ebadf()]);
    let error = ctrl.get_dev_info().await.unwrap_err();
    assert_not_sent(
        &error,
        CtrlOp::GetDevInfo,
        "send get_dev_info ctrl cmd to ring",
    );
    assert_eq!(dev_info_fields(&ctrl.dev_info), built(7));
}

#[test]
fn a_dropped_get_dev_info_leaves_the_device_info_of_the_handle() {
    let reply = Reply::writes(&dev_info_bytes(KERNEL_WROTE)).later();
    let mut ctrl = ctrl_of(7, [reply]);

    let mut call = Box::pin(ctrl.get_dev_info());
    let poll = call.as_mut().poll(&mut Context::from_waker(Waker::noop()));
    assert!(matches!(poll, Poll::Pending));
    drop(call);
    assert_eq!((ctrl.port.in_flight(), ctrl.port.freed()), (1, 0));

    assert_eq!(ctrl.port.complete(), dev_info_bytes(KERNEL_WROTE));
    assert_eq!((ctrl.port.in_flight(), ctrl.port.freed()), (0, 1));
    assert_eq!(dev_info_fields(&ctrl.dev_info), built(7));
}

/// A refused delete deleted nothing. One whose answer is lost may still come,
/// also to a new device with the number.
#[tokio::test]
async fn a_delete_is_sent_again_after_a_refusal_and_not_after_a_lost_answer() {
    let refused = Reply::completes(-libc::EBUSY);
    let mut ctrl = ctrl_of(7, [refused, Reply::completes(0)]);
    ctrl.del_dev_async().await.unwrap_err();
    ctrl.del_dev_async().await.unwrap();
    assert_eq!(without_reads(ctrl.port.sent()).len(), 2);

    // The next device of the handle gets another number, which can be deleted.
    let lost = Reply::completes(0).and_is_lost();
    let mut ctrl = ctrl_of(7, [lost, Reply::completes(0), Reply::completes(0)]);
    ctrl.del_dev_async().await.unwrap_err();
    ctrl.add_dev().await.unwrap();
    assert_ne!(ctrl.dev_info().dev_id, 7);
    ctrl.del_dev_async().await.unwrap();
    assert_eq!(without_reads(ctrl.port.sent()).len(), 3);
}

#[tokio::test]
async fn start_dev_sends_the_process_id_and_retries_on_eintr() {
    let mut ctrl = ctrl_of(
        7,
        [
            Reply::completes(-libc::EINTR),
            Reply::completes(0),
            Reply::completes(0),
        ],
    );
    ctrl.start_dev().await.unwrap();
    // `data[0]` is the id of the process that serves the device.
    assert_eq!(
        without_reads(ctrl.port.sent()),
        vec![bare(START_DEV, 7, pid()); 2]
    );
    assert_eq!(reads(&ctrl.port.sent()), 1);
}

#[tokio::test]
async fn start_dev_fails_with_the_errno_of_any_other_result() {
    for (res, errno) in [(-libc::EEXIST, libc::EEXIST), (libc::EINTR, -libc::EINTR)] {
        let mut ctrl = ctrl_of(7, [Reply::completes(res)]);
        let error = ctrl.start_dev().await.unwrap_err();
        assert_refused(&error, CtrlOp::StartDev, errno, "start_dev ctrl request");
        assert_eq!(ctrl.port.sent().len(), 1);
    }

    let mut ctrl = ctrl_of(7, [ebadf()]);
    let error = ctrl.start_dev().await.unwrap_err();
    assert_not_sent(&error, CtrlOp::StartDev, "send start_dev ctrl cmd to ring");
    assert_eq!(ctrl.port.sent().len(), 1);
}

#[tokio::test]
async fn stop_dev_sends_one_command_and_does_not_retry() {
    let mut ctrl = ctrl_of(7, [Reply::completes(0)]);
    ctrl.stop_dev().await.unwrap();
    assert_eq!(ctrl.port.sent(), vec![bare(STOP_DEV, 7, 0)]);

    // Upstream's stop_dev has no retry: EINTR is an error like any other
    // result that is not 0, also one above 0.
    for (res, errno) in [(-libc::EINTR, libc::EINTR), (libc::EINTR, -libc::EINTR)] {
        let mut ctrl = ctrl_of(7, [Reply::completes(res)]);
        let error = ctrl.stop_dev().await.unwrap_err();
        assert_refused(&error, CtrlOp::StopDev, errno, "stop_dev ctrl request");
        assert_eq!(ctrl.port.sent().len(), 1);
    }

    let mut ctrl = ctrl_of(7, [ebadf()]);
    let error = ctrl.stop_dev().await.unwrap_err();
    assert_not_sent(&error, CtrlOp::StopDev, "send stop_dev ctrl cmd to ring");
}

/// `i32::MIN` has no negation in an `i32`.
#[tokio::test]
async fn a_result_with_no_negation_is_a_refused_request() {
    let mut ctrl = ctrl_of(7, [Reply::completes(i32::MIN)]);
    let error = ctrl.stop_dev().await.unwrap_err();
    assert_refused(&error, CtrlOp::StopDev, i32::MAX, "stop_dev ctrl request");
}

/// The parameters whose fields have the bytes of `bytes` at the offsets of
/// `struct ublk_params` in `include/uapi/linux/ublk_cmd.h`. The struct has
/// no field at the offsets 116 to 119: they are padding.
fn params_at(bytes: &[u8; 136]) -> ublk_sys::ublk_params {
    let u16_at = |at: usize| u16::from_ne_bytes(bytes[at..at + 2].try_into().unwrap());
    let u32_at = |at: usize| u32::from_ne_bytes(bytes[at..at + 4].try_into().unwrap());
    let u64_at = |at: usize| u64::from_ne_bytes(bytes[at..at + 8].try_into().unwrap());
    ublk_sys::ublk_params {
        len: u32_at(0),
        types: u32_at(4),
        basic: ublk_sys::ublk_param_basic {
            attrs: u32_at(8),
            logical_bs_shift: bytes[12],
            physical_bs_shift: bytes[13],
            io_opt_shift: bytes[14],
            io_min_shift: bytes[15],
            max_sectors: u32_at(16),
            chunk_sectors: u32_at(20),
            dev_sectors: u64_at(24),
            virt_boundary_mask: u64_at(32),
        },
        discard: ublk_sys::ublk_param_discard {
            discard_alignment: u32_at(40),
            discard_granularity: u32_at(44),
            max_discard_sectors: u32_at(48),
            max_write_zeroes_sectors: u32_at(52),
            max_discard_segments: u16_at(56),
            reserved0: u16_at(58),
        },
        devt: ublk_sys::ublk_param_devt {
            char_major: u32_at(60),
            char_minor: u32_at(64),
            disk_major: u32_at(68),
            disk_minor: u32_at(72),
        },
        zoned: ublk_sys::ublk_param_zoned {
            max_open_zones: u32_at(76),
            max_active_zones: u32_at(80),
            max_zone_append_sectors: u32_at(84),
            reserved: bytes[88..108].try_into().unwrap(),
        },
        dma: ublk_sys::ublk_param_dma_align {
            alignment: u32_at(108),
            pad: bytes[112..116].try_into().unwrap(),
        },
        seg: ublk_sys::ublk_param_segment {
            seg_boundary_mask: u64_at(120),
            max_segment_size: u32_at(128),
            max_segments: u16_at(132),
            pad: bytes[134..136].try_into().unwrap(),
        },
    }
}

/// 136 bytes that start with `len` and `types`. Each other byte is `fill`
/// of its offset.
fn params_bytes(len: u32, types: u32, fill: impl Fn(usize) -> usize) -> [u8; 136] {
    let mut bytes: [u8; 136] = std::array::from_fn(|at| u8::try_from(fill(at)).unwrap());
    bytes[0..4].copy_from_slice(&len.to_ne_bytes());
    bytes[4..8].copy_from_slice(&types.to_ne_bytes());
    bytes
}

/// The one command of `sent`, with `addr` set to 0: `complete` of the
/// scripted port asserted that `addr` was the address of the payload.
fn only(sent: Vec<Sent>) -> Sent {
    let [command] = <[Sent; 1]>::try_from(sent).expect("one command");
    Sent {
        header: Header {
            addr: 0,
            ..command.header
        },
        ..command
    }
}

#[tokio::test]
async fn set_params_gives_the_kernel_each_field_at_its_offset_and_zeros_in_the_padding() {
    // No byte of the fields is 0, and no two are equal. `types` is
    // `UBLK_PARAM_TYPE_BASIC | UBLK_PARAM_TYPE_DISCARD`.
    let mut bytes = params_bytes(136, 0x3, |at| at + 1);
    let mut ctrl = ctrl_of(7, [Reply::completes(0)]);
    ctrl.set_params(params_at(&bytes)).await.unwrap();

    bytes[116..120].fill(0);
    assert_eq!(
        only(ctrl.port.sent()),
        Sent {
            op: SET_PARAMS,
            // Upstream sets no `queue_id` for this command.
            header: Header {
                dev_id: 7,
                len: 136,
                ..Header::default()
            },
            tail: [0; 48],
            payload: bytes.to_vec(),
        }
    );
    assert_eq!((ctrl.port.in_flight(), ctrl.port.freed()), (0, 0));

    // `len` of the parameters is the caller's, as upstream: `set_params`
    // does not write it. `len` of the header is the size of the payload.
    let mut ctrl = ctrl_of(7, [Reply::completes(0)]);
    let short = ublk_sys::ublk_params {
        len: 8,
        ..Default::default()
    };
    ctrl.set_params(short).await.unwrap();
    let sent = only(ctrl.port.sent());
    assert_eq!(sent.header.len, 136);
    assert_eq!(sent.payload, params_bytes(8, 0, |_| 0));
}

#[tokio::test]
async fn set_params_fails_with_the_errno_of_any_result_other_than_zero() {
    for (res, errno) in [(-libc::EINVAL, libc::EINVAL), (1, -1)] {
        let mut ctrl = ctrl_of(7, [Reply::completes(res)]);
        let error = ctrl
            .set_params(ublk_sys::ublk_params::default())
            .await
            .unwrap_err();
        assert_refused(&error, CtrlOp::SetParams, errno, "set_params ctrl request");
        assert_eq!(ctrl.port.sent().len(), 1);
    }

    let mut ctrl = ctrl_of(7, [ebadf()]);
    let error = ctrl
        .set_params(ublk_sys::ublk_params::default())
        .await
        .unwrap_err();
    assert_not_sent(
        &error,
        CtrlOp::SetParams,
        "send set_params ctrl cmd to ring",
    );
}

#[tokio::test]
async fn get_params_returns_the_parameters_that_the_kernel_wrote() {
    // `types` is `UBLK_PARAM_TYPE_BASIC | UBLK_PARAM_TYPE_DISCARD |
    // UBLK_PARAM_TYPE_DEVT`.
    let wrote = params_bytes(136, 0x7, |at| 255 - at);
    let ctrl = ctrl_of(7, [Reply::writes(&wrote)]);
    let params = ctrl.get_params().await.unwrap();
    assert_eq!((params.len, params.types), (136, 0x7));
    assert_eq!(format!("{params:?}"), format!("{:?}", params_at(&wrote)));

    // What the kernel read: `len` is the size of the payload, and each
    // other byte is 0.
    assert_eq!(
        only(ctrl.port.sent()),
        Sent {
            op: GET_PARAMS,
            header: Header {
                dev_id: 7,
                queue_id: u16::MAX,
                len: 136,
                ..Header::default()
            },
            tail: [0; 48],
            payload: params_bytes(136, 0, |_| 0).to_vec(),
        }
    );
    assert_eq!((ctrl.port.in_flight(), ctrl.port.freed()), (0, 0));

    // A kernel that writes fewer bytes than the payload has: the fields
    // after them are 0.
    let ctrl = ctrl_of(7, [Reply::writes(&wrote[..112])]);
    let params = ctrl.get_params().await.unwrap();
    let mut first_112 = wrote;
    first_112[112..].fill(0);
    assert_eq!(
        format!("{params:?}"),
        format!("{:?}", params_at(&first_112))
    );
    assert_eq!(
        params.dma.alignment,
        u32::from_ne_bytes([147, 146, 145, 144])
    );
    assert_eq!(
        (params.seg.seg_boundary_mask, params.seg.max_segment_size),
        (0, 0)
    );
}

#[tokio::test]
async fn get_params_fails_with_the_errno_of_any_result_other_than_zero() {
    // The kernel wrote parameters and then failed the command: the call
    // returns the error and no parameters.
    for (res, errno) in [(-libc::EINVAL, libc::EINVAL), (1, -1)] {
        let wrote = params_bytes(136, 0x7, |at| 255 - at);
        let ctrl = ctrl_of(7, [Reply::writes(&wrote).and_completes(res)]);
        let error = ctrl.get_params().await.unwrap_err();
        assert_refused(&error, CtrlOp::GetParams, errno, "get_params ctrl request");
        assert_eq!(ctrl.port.sent().len(), 1);
    }

    let ctrl = ctrl_of(7, [ebadf()]);
    let error = ctrl.get_params().await.unwrap_err();
    assert_not_sent(
        &error,
        CtrlOp::GetParams,
        "send get_params ctrl cmd to ring",
    );
}

/// `-EBUSY`: the answer of the kernel while the server before this one has
/// the device.
fn busy() -> Reply {
    Reply::completes(-libc::EBUSY)
}

// The time of tokio is paused from the start of the test: it moves only to
// the end of a pause, so the test reads exact times.
#[tokio::test(start_paused = true)]
async fn start_user_recovery_sends_the_command_again_after_20_ms_while_the_kernel_answers_ebusy() {
    let start = tokio::time::Instant::now();
    let mut ctrl = ctrl_of(7, [busy(), busy(), Reply::completes(0)]);
    ctrl.start_user_recovery(Duration::from_secs(1))
        .await
        .unwrap();
    assert_eq!(start.elapsed(), Duration::from_millis(40));
    assert_eq!(ctrl.port.sent(), vec![bare(START_USER_RECOVERY, 7, 0); 3]);
    assert_eq!((ctrl.port.in_flight(), ctrl.port.freed()), (0, 0));
}

#[tokio::test(start_paused = true)]
async fn start_user_recovery_fails_with_ebusy_when_the_timeout_is_over() {
    // Commands at 0 and 20 ms. The pause after the second one ends at the
    // deadline, and no command is sent there.
    let start = tokio::time::Instant::now();
    let mut ctrl = ctrl_of(7, [busy(), busy()]);
    let error = ctrl
        .start_user_recovery(Duration::from_millis(40))
        .await
        .unwrap_err();
    assert_refused(
        &error,
        CtrlOp::StartUserRecovery,
        libc::EBUSY,
        "start_user_recovery ctrl request",
    );
    assert_eq!(start.elapsed(), Duration::from_millis(40));
    assert_eq!(ctrl.port.sent(), vec![bare(START_USER_RECOVERY, 7, 0); 2]);

    // A timeout of 0: the time of the first answer is the deadline, and is
    // not before it. One command, no pause.
    let start = tokio::time::Instant::now();
    let mut ctrl = ctrl_of(7, [busy()]);
    let error = ctrl.start_user_recovery(Duration::ZERO).await.unwrap_err();
    assert_eq!(error.errno(), Some(libc::EBUSY));
    assert_eq!(start.elapsed(), Duration::ZERO);
    assert_eq!(ctrl.port.sent().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn start_user_recovery_with_the_longest_timeout_retries_until_the_kernel_answers_0() {
    let start = tokio::time::Instant::now();
    let mut ctrl = ctrl_of(7, [busy(), busy(), busy(), Reply::completes(0)]);
    ctrl.start_user_recovery(Duration::MAX).await.unwrap();
    assert_eq!(start.elapsed(), Duration::from_millis(60));
    assert_eq!(ctrl.port.sent(), vec![bare(START_USER_RECOVERY, 7, 0); 4]);
}

#[tokio::test(start_paused = true)]
async fn start_user_recovery_retries_eintr_with_no_pause_before_the_deadline() {
    let start = tokio::time::Instant::now();
    // The longest timeout sets no deadline.
    for timeout in [Duration::from_secs(1), Duration::MAX] {
        let mut ctrl = ctrl_of(
            7,
            [
                Reply::completes(-libc::EINTR),
                Reply::completes(0),
                Reply::completes(-libc::EINTR),
                Reply::completes(0),
                Reply::completes(0),
            ],
        );
        ctrl.start_user_recovery(timeout).await.unwrap();
        assert_eq!(
            without_reads(ctrl.port.sent()),
            vec![bare(START_USER_RECOVERY, 7, 0); 3]
        );
        assert_eq!(reads(&ctrl.port.sent()), 2);
    }
    assert_eq!(start.elapsed(), Duration::ZERO);
}

fn assert_recovery_unknown(error: &CtrlError) {
    let text = "start_user_recovery ctrl cmd: the outcome is unknown";
    assert_lost(error, CtrlOp::StartUserRecovery, text);
}

#[tokio::test(start_paused = true)]
async fn start_user_recovery_sends_nothing_after_eintr_at_the_deadline() {
    // The first command is sent also when the deadline is its start.
    let mut ctrl = ctrl_of(7, [Reply::completes(-libc::EINTR)]);
    let error = ctrl.start_user_recovery(Duration::ZERO).await.unwrap_err();
    assert_recovery_unknown(&error);
    assert_eq!(ctrl.port.sent(), vec![bare(START_USER_RECOVERY, 7, 0)]);

    // The answer comes when the deadline is reached.
    let mut ctrl = ctrl_of(7, [Reply::completes(-libc::EINTR).later()]);
    let port = Arc::clone(&ctrl.port);
    let timeout = Duration::from_secs(1);
    let mut call = pin!(ctrl.start_user_recovery(timeout));
    let mut context = Context::from_waker(Waker::noop());
    assert!(call.as_mut().poll(&mut context).is_pending());
    tokio::time::advance(timeout).await;
    port.complete();
    assert_recovery_unknown(&call.await.unwrap_err());
    assert_eq!(port.sent(), vec![bare(START_USER_RECOVERY, 7, 0)]);
}

#[tokio::test(start_paused = true)]
async fn start_user_recovery_fails_at_once_with_the_errno_of_any_other_result() {
    // 16 and 4 are EBUSY and EINTR and not their negations: no retry.
    let start = tokio::time::Instant::now();
    for (res, errno) in [
        (-libc::EINVAL, libc::EINVAL),
        (libc::EBUSY, -libc::EBUSY),
        (libc::EINTR, -libc::EINTR),
    ] {
        let mut ctrl = ctrl_of(7, [Reply::completes(res)]);
        let error = ctrl
            .start_user_recovery(Duration::from_secs(1))
            .await
            .unwrap_err();
        assert_refused(
            &error,
            CtrlOp::StartUserRecovery,
            errno,
            "start_user_recovery ctrl request",
        );
        assert_eq!(ctrl.port.sent().len(), 1);
    }

    let mut ctrl = ctrl_of(7, [ebadf()]);
    let error = ctrl
        .start_user_recovery(Duration::from_secs(1))
        .await
        .unwrap_err();
    assert_not_sent(
        &error,
        CtrlOp::StartUserRecovery,
        "send start_user_recovery ctrl cmd to ring",
    );
    assert_eq!(start.elapsed(), Duration::ZERO);
}

#[tokio::test]
async fn end_user_recovery_sends_the_process_id_and_retries_on_eintr() {
    let mut ctrl = ctrl_of(
        7,
        [
            Reply::completes(-libc::EINTR),
            Reply::completes(0),
            Reply::completes(0),
        ],
    );
    ctrl.end_user_recovery().await.unwrap();
    // `data[0]` is the id of the process that serves the device from now.
    assert_eq!(
        without_reads(ctrl.port.sent()),
        vec![bare(END_USER_RECOVERY, 7, pid()); 2]
    );
    assert_eq!(reads(&ctrl.port.sent()), 1);
}

#[tokio::test]
async fn end_user_recovery_fails_with_the_errno_of_any_other_result() {
    // EBUSY is not retried here; 4 is EINTR and not its negation.
    for (res, errno) in [(-libc::EBUSY, libc::EBUSY), (libc::EINTR, -libc::EINTR)] {
        let mut ctrl = ctrl_of(7, [Reply::completes(res)]);
        let error = ctrl.end_user_recovery().await.unwrap_err();
        assert_refused(
            &error,
            CtrlOp::EndUserRecovery,
            errno,
            "end_user_recovery ctrl request",
        );
        assert_eq!(ctrl.port.sent().len(), 1);
    }

    let mut ctrl = ctrl_of(7, [ebadf()]);
    let error = ctrl.end_user_recovery().await.unwrap_err();
    assert_not_sent(
        &error,
        CtrlOp::EndUserRecovery,
        "send end_user_recovery ctrl cmd to ring",
    );
    assert_eq!(ctrl.port.sent().len(), 1);
}

#[tokio::test]
async fn update_size_sends_one_command_with_the_new_size() {
    let ctrl = started([Reply::completes(0)]);
    ctrl.update_size(0x0102_0304_0506_0708).await.unwrap();
    // `data[0]` is the new size in sectors. The command has no payload.
    assert_eq!(
        ctrl.port.sent(),
        vec![
            bare(START_DEV, 7, pid()),
            bare(UPDATE_SIZE, 7, 0x0102_0304_0506_0708)
        ]
    );
    assert_eq!((ctrl.port.in_flight(), ctrl.port.freed()), (0, 0));
}

#[test]
fn update_size_sends_nothing_before_the_first_poll() {
    let ctrl = started([Reply::completes(0).later()]);
    let mut call = Box::pin(ctrl.update_size(8));
    // A command that the call sent would be in flight now.
    assert_eq!(ctrl.port.in_flight(), 0);

    let mut context = Context::from_waker(Waker::noop());
    assert!(matches!(call.as_mut().poll(&mut context), Poll::Pending));
    assert_eq!(ctrl.port.in_flight(), 1);
    ctrl.port.complete();
    assert!(matches!(
        call.as_mut().poll(&mut context),
        Poll::Ready(Ok(()))
    ));
    assert_eq!(
        ctrl.port.sent(),
        vec![bare(START_DEV, 7, pid()), bare(UPDATE_SIZE, 7, 8)]
    );
}

#[tokio::test]
async fn update_size_names_the_device_that_the_handle_had_at_the_call() {
    let mut ctrl = started([Reply::completes(0)]);
    let call = ctrl.update_size(8);
    // The future does not borrow the handle: the handle can change.
    ctrl.dev_info.dev_id = 9;
    call.await.unwrap();
    assert_eq!(
        ctrl.port.sent(),
        vec![bare(START_DEV, 7, pid()), bare(UPDATE_SIZE, 7, 8)]
    );
}

#[tokio::test]
async fn update_size_reaches_the_port_after_the_handle_is_dropped() {
    let ctrl = started([Reply::completes(0)]);
    let port = Arc::clone(&ctrl.port);
    let call = ctrl.update_size(8);
    drop(ctrl);
    // The future has a share of the port, next to the one of the test.
    assert_eq!(Arc::strong_count(&port), 2);

    // `spawn` takes a future that is `Send` and `'static`.
    tokio::spawn(call).await.unwrap().unwrap();
    assert_eq!(
        port.sent(),
        vec![bare(START_DEV, 7, pid()), bare(UPDATE_SIZE, 7, 8)]
    );
    assert_eq!(Arc::strong_count(&port), 1);
}

#[tokio::test]
async fn update_size_fails_with_the_errno_of_any_result_and_does_not_retry() {
    // Upstream's update_size has no retry: EINTR is an error like any other
    // result that is not 0, also one above 0. A second command would find
    // no reply in the script.
    for (res, errno) in [
        (-libc::EINTR, libc::EINTR),
        (-libc::EOPNOTSUPP, libc::EOPNOTSUPP),
        (libc::EINTR, -libc::EINTR),
    ] {
        let ctrl = started([Reply::completes(res)]);
        let error = ctrl.update_size(8).await.unwrap_err();
        assert_refused(
            &error,
            CtrlOp::UpdateSize,
            errno,
            "update_size ctrl request",
        );
        assert_eq!(ctrl.port.sent().len(), 2);
    }
}

#[tokio::test]
async fn update_size_before_a_start_sends_nothing() {
    let ctrl = ctrl_of(7, []);
    assert_not_started(&ctrl.update_size(8).await.unwrap_err());
    assert_eq!(ctrl.port.sent(), Vec::new());
}

#[tokio::test]
async fn update_size_is_sent_after_end_user_recovery() {
    let mut ctrl = ctrl_of(7, [Reply::completes(0), Reply::completes(0)]);
    ctrl.end_user_recovery().await.unwrap();
    ctrl.update_size(8).await.unwrap();
    assert_eq!(
        ctrl.port.sent(),
        vec![bare(END_USER_RECOVERY, 7, pid()), bare(UPDATE_SIZE, 7, 8)]
    );
}

#[tokio::test]
async fn update_size_after_stop_dev_or_del_dev_sends_nothing() {
    let mut stopped = started([Reply::completes(0)]);
    stopped.stop_dev().await.unwrap();
    assert_not_started(&stopped.update_size(8).await.unwrap_err());
    assert_eq!(stopped.port.sent().len(), 2);

    let mut deleted = started([Reply::completes(0)]);
    deleted.del_dev_async().await.unwrap();
    assert_not_started(&deleted.update_size(8).await.unwrap_err());
    assert_eq!(deleted.port.sent().len(), 2);
}

#[tokio::test]
async fn update_size_after_a_start_that_the_kernel_refused_sends_nothing() {
    let mut ctrl = ctrl_of(7, [Reply::completes(-libc::EEXIST)]);
    ctrl.start_dev().await.unwrap_err();
    assert_not_started(&ctrl.update_size(8).await.unwrap_err());
    assert_eq!(ctrl.port.sent().len(), 1);
}

#[tokio::test]
async fn update_size_after_a_refused_end_user_recovery_sends_nothing() {
    let mut ctrl = ctrl_of(7, [Reply::completes(-libc::EINVAL)]);
    ctrl.end_user_recovery().await.unwrap_err();
    assert_not_started(&ctrl.update_size(8).await.unwrap_err());
    assert_eq!(ctrl.port.sent().len(), 1);
}

#[tokio::test]
async fn update_size_after_an_add_dev_of_the_handle_sends_nothing() {
    let mut kernel_wrote = KERNEL_WROTE;
    kernel_wrote[5] = 9;
    let ops = |sent: &[Sent]| sent.iter().map(|sent| sent.op).collect::<Vec<_>>();

    // A refused add_dev leaves no device id. A caller can write the public
    // field, but the handle has started no device.
    let mut ctrl = started([Reply::completes(-libc::EEXIST)]);
    ctrl.add_dev().await.unwrap_err();
    let error = ctrl.update_size(8).await.unwrap_err();
    assert_no_device(&error, CtrlOp::UpdateSize, "update_size needs a device id");
    ctrl.dev_info.dev_id = 5;
    assert_not_started(&ctrl.update_size(8).await.unwrap_err());
    assert_eq!(ops(&ctrl.port.sent()), [START_DEV, ADD_DEV]);

    // A refused add_dev, then one that completes: the kernel chose device 9,
    // which this handle never started.
    let mut ctrl = started([
        Reply::completes(-libc::EEXIST),
        Reply::writes(&dev_info_bytes(kernel_wrote)),
    ]);
    ctrl.add_dev().await.unwrap_err();
    ctrl.add_dev().await.unwrap();
    assert_not_started(&ctrl.update_size(8).await.unwrap_err());
    let sent = ctrl.port.sent();
    assert_eq!(ops(&sent), [START_DEV, ADD_DEV, ADD_DEV]);
    picked(&sent[2]);

    let mut ctrl = started([Reply::writes(&dev_info_bytes(kernel_wrote))]);
    ctrl.add_dev().await.unwrap();
    assert_not_started(&ctrl.update_size(8).await.unwrap_err());
    assert_eq!(ops(&ctrl.port.sent()), [START_DEV, ADD_DEV]);

    // An add_dev that was not sent leaves the handle started.
    let mut ctrl = started([ebadf(), Reply::completes(0)]);
    ctrl.add_dev().await.unwrap_err();
    ctrl.update_size(8).await.unwrap();
    assert_eq!(ops(&ctrl.port.sent()), [START_DEV, ADD_DEV, UPDATE_SIZE]);
}

#[tokio::test]
async fn update_size_tells_a_command_that_was_not_sent() {
    let ctrl = started([ebadf()]);
    let error = ctrl.update_size(8).await.unwrap_err();
    assert_not_sent(
        &error,
        CtrlOp::UpdateSize,
        "send update_size ctrl cmd to ring",
    );
    assert_eq!(ctrl.port.sent().len(), 2);
}

#[tokio::test]
async fn the_owner_tag_keeps_its_64_bits_on_the_handle_and_in_add_dev() {
    const TAG: u64 = 0xfedc_ba98_7654_3210;
    let mut ctrl = UVMUblkCtrlBuilder::new()
        .owner_tag(NonZeroU64::new(TAG).unwrap())
        .dev_id(7)
        .with_port(ScriptedCtrlPort::new([Reply::completes(0)]), LIMITS)
        .of_its_own_process();
    let on_handle = ctrl.dev_info.ublksrv_flags;
    assert_eq!(on_handle, TAG);

    ctrl.add_dev().await.unwrap();
    let sent = only(ctrl.port.sent());
    assert_eq!(sent.op, ADD_DEV);
    // `ublksrv_flags` is the 8 bytes at offset 32 of the device info.
    assert_eq!(sent.payload[32..40], TAG.to_ne_bytes());
    let after = ctrl.dev_info.ublksrv_flags;
    assert_eq!(after, TAG);
}

#[test]
fn a_command_without_payload_has_address_0_and_length_0_whatever_the_header_held() {
    let bytes = encode(
        ublk_sys::ublksrv_ctrl_cmd {
            len: 0x0807,
            addr: 0x100f_0e0d_0c0b_0a09,
            ..Default::default()
        },
        &mut (),
    );
    assert_eq!(Header::parse(&bytes), Header::default());
    assert_eq!(bytes, [0; 80]);
}

#[tokio::test]
async fn a_result_of_i32_min_is_an_error_of_the_call_and_no_panic() {
    let ctrl = ctrl([Reply::completes(i32::MIN)]);
    let error = ctrl.get_features().await.unwrap_err();
    assert!(
        matches!(
            error,
            CtrlError::Request {
                op: CtrlOp::GetFeatures,
                ..
            }
        ),
        "{error:?}"
    );
    assert_eq!(ctrl.port.sent().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn start_user_recovery_with_the_longest_timeout_sends_the_command_and_does_not_panic() {
    let mut ctrl = ctrl_of(7, [busy(), Reply::completes(0)]);
    ctrl.start_user_recovery(Duration::MAX).await.unwrap();
    assert_eq!(ctrl.port.sent(), vec![bare(START_USER_RECOVERY, 7, 0); 2]);
}

#[test]
fn the_port_keeps_the_parameters_of_a_dropped_set_params_until_the_completion() {
    let mut bytes = params_bytes(136, 0x3, |at| at + 1);
    let mut ctrl = ctrl_of(7, [Reply::completes(0).later()]);

    let mut call = Box::pin(ctrl.set_params(params_at(&bytes)));
    let poll = call.as_mut().poll(&mut Context::from_waker(Waker::noop()));
    assert!(matches!(poll, Poll::Pending));
    drop(call);
    assert_eq!((ctrl.port.in_flight(), ctrl.port.freed()), (1, 0));

    // The kernel reads the parameters now, from the copy that the port
    // holds: each field, and zeros in the padding.
    bytes[116..120].fill(0);
    assert_eq!(ctrl.port.complete(), bytes);
    assert_eq!((ctrl.port.in_flight(), ctrl.port.freed()), (0, 1));
    assert_eq!(ctrl.port.sent().len(), 1);
}

#[test]
fn the_port_keeps_the_reply_buffer_of_a_dropped_get_params_until_the_completion() {
    let wrote = params_bytes(136, 0x7, |at| 255 - at);
    let ctrl = ctrl_of(7, [Reply::writes(&wrote).later()]);

    let mut call = Box::pin(ctrl.get_params());
    let poll = call.as_mut().poll(&mut Context::from_waker(Waker::noop()));
    assert!(matches!(poll, Poll::Pending));
    drop(call);
    assert_eq!((ctrl.port.in_flight(), ctrl.port.freed()), (1, 0));

    // The kernel writes the parameters now, to the buffer that the port
    // holds, and the port frees it after.
    assert_eq!(ctrl.port.complete(), wrote);
    assert_eq!((ctrl.port.in_flight(), ctrl.port.freed()), (0, 1));
    assert_eq!(ctrl.port.sent().len(), 1);
}

#[test]
fn two_update_size_calls_in_flight_on_one_handle_each_get_the_result_of_their_command() {
    let ctrl = started([
        Reply::completes(-libc::EBUSY).later(),
        Reply::completes(0).later(),
    ]);
    let mut first = Box::pin(ctrl.update_size(8));
    let mut second = Box::pin(ctrl.update_size(16));
    let mut context = Context::from_waker(Waker::noop());
    assert!(matches!(first.as_mut().poll(&mut context), Poll::Pending));
    assert!(matches!(second.as_mut().poll(&mut context), Poll::Pending));
    assert_eq!(ctrl.port.in_flight(), 2);

    // The port completes the older command first. The calls are polled in
    // the other order.
    ctrl.port.complete();
    ctrl.port.complete();
    assert!(matches!(
        second.as_mut().poll(&mut context),
        Poll::Ready(Ok(()))
    ));
    let Poll::Ready(Err(error)) = first.as_mut().poll(&mut context) else {
        panic!("the first call has the result of the first command");
    };
    assert_refused(
        &error,
        CtrlOp::UpdateSize,
        libc::EBUSY,
        "update_size ctrl request",
    );
    assert_eq!(
        ctrl.port.sent(),
        vec![
            bare(START_DEV, 7, pid()),
            bare(UPDATE_SIZE, 7, 8),
            bare(UPDATE_SIZE, 7, 16)
        ]
    );
    assert_eq!((ctrl.port.in_flight(), ctrl.port.freed()), (0, 0));
}

#[test]
fn two_get_features_calls_in_flight_have_separate_buffers_and_each_reads_its_own() {
    let ctrl = ctrl([
        Reply::writes(&0x11_u64.to_ne_bytes()).later(),
        Reply::writes(&0x22_u64.to_ne_bytes()).later(),
    ]);
    let mut first = Box::pin(ctrl.get_features());
    let mut second = Box::pin(ctrl.get_features());
    let mut context = Context::from_waker(Waker::noop());
    assert!(matches!(first.as_mut().poll(&mut context), Poll::Pending));
    assert!(matches!(second.as_mut().poll(&mut context), Poll::Pending));
    assert_eq!(ctrl.port.in_flight(), 2);

    // `complete` asserts for each command that its header names the buffer
    // that the port holds for it.
    assert_eq!(ctrl.port.complete(), 0x11_u64.to_ne_bytes());
    assert_eq!(ctrl.port.complete(), 0x22_u64.to_ne_bytes());
    assert!(matches!(
        second.as_mut().poll(&mut context),
        Poll::Ready(Ok(0x22))
    ));
    assert!(matches!(
        first.as_mut().poll(&mut context),
        Poll::Ready(Ok(0x11))
    ));

    let sent = ctrl.port.sent();
    assert_eq!(sent.len(), 2);
    assert_ne!(sent[0].header.addr, 0);
    assert_ne!(sent[1].header.addr, 0);
    assert_ne!(sent[0].header.addr, sent[1].header.addr);
    assert_eq!((ctrl.port.in_flight(), ctrl.port.freed()), (0, 0));
}

#[tokio::test]
async fn a_kernel_that_writes_half_a_device_info_changes_only_those_fields_of_the_handle() {
    let wrote = dev_info_bytes(KERNEL_WROTE);
    let mut ctrl = ctrl_of(7, [Reply::writes(&wrote[..32])]);
    ctrl.get_dev_info().await.unwrap();

    // The first 32 bytes are the nine fields up to `flags`. The owner ids
    // differ between `built` and `KERNEL_WROTE`: they stay those of `built`.
    let mut expected = built(7);
    expected[..9].copy_from_slice(&KERNEL_WROTE[..9]);
    assert_eq!(dev_info_fields(&ctrl.dev_info), expected);
    assert_eq!((ctrl.port.in_flight(), ctrl.port.freed()), (0, 0));
}

#[tokio::test]
async fn a_call_after_a_command_that_was_not_sent_sends_the_command_again() {
    let mut ctrl = ctrl_of(
        u32::MAX,
        [ebadf(), Reply::writes(&dev_info_bytes(KERNEL_WROTE))],
    );
    let error = ctrl.add_dev().await.unwrap_err();
    assert_not_sent(&error, CtrlOp::AddDev, "send add_dev ctrl cmd to ring");
    ctrl.add_dev().await.unwrap();

    let sent = ctrl.port.sent();
    assert_eq!(sent.len(), 2);
    for command in &sent {
        assert_eq!(command.op, ADD_DEV);
        assert_eq!(
            Header {
                addr: 0,
                ..command.header
            },
            Header {
                dev_id: picked(command),
                queue_id: u16::MAX,
                len: 64,
                ..Header::default()
            }
        );
        assert_eq!(command.payload, dev_info_bytes(built(picked(command))));
    }
    assert_eq!(dev_info_fields(&ctrl.dev_info), KERNEL_WROTE);
    // The port freed the payload of the command that was not sent.
    assert_eq!((ctrl.port.in_flight(), ctrl.port.freed()), (0, 1));
}

#[tokio::test(start_paused = true)]
async fn start_user_recovery_ends_its_pause_at_the_deadline_and_sends_no_more() {
    // A deadline inside the first pause, and one inside the second.
    for (timeout, commands) in [(5, 1), (25, 2)] {
        let timeout = Duration::from_millis(timeout);
        let start = tokio::time::Instant::now();
        let script = (0..commands).map(|_| busy()).collect::<Vec<_>>();
        let mut ctrl = ctrl_of(7, script);
        let error = ctrl.start_user_recovery(timeout).await.unwrap_err();
        assert_refused(
            &error,
            CtrlOp::StartUserRecovery,
            libc::EBUSY,
            "start_user_recovery ctrl request",
        );
        assert_eq!(start.elapsed(), timeout);
        assert_eq!(
            ctrl.port.sent(),
            vec![bare(START_USER_RECOVERY, 7, 0); commands]
        );
    }
}

#[test]
fn a_reply_that_is_not_later_completes_its_own_command_and_not_the_oldest() {
    let ctrl = ctrl([
        Reply::writes(&0x11_u64.to_ne_bytes()).later(),
        Reply::writes(&0x22_u64.to_ne_bytes()),
    ]);
    let mut first = Box::pin(ctrl.get_features());
    let mut second = Box::pin(ctrl.get_features());
    let mut context = Context::from_waker(Waker::noop());
    assert!(first.as_mut().poll(&mut context).is_pending());
    assert!(matches!(
        second.as_mut().poll(&mut context),
        Poll::Ready(Ok(0x22))
    ));
    assert!(first.as_mut().poll(&mut context).is_pending());
    assert_eq!(ctrl.port.complete(), 0x11_u64.to_ne_bytes());
    assert!(matches!(
        first.as_mut().poll(&mut context),
        Poll::Ready(Ok(0x11))
    ));
}

fn assert_lost(error: &CtrlError, op: CtrlOp, text: &str) {
    assert!(
        matches!(error, CtrlError::Lost { op: named } if *named == op),
        "{error:?}"
    );
    assert_eq!(error.errno(), None);
    assert_eq!(error.to_string(), text);
}

fn lost() -> Reply {
    Reply::completes(0).and_is_lost()
}

#[test]
fn the_control_file_opens_for_reading_and_writing() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("control");
    fs::write(&path, b"old").unwrap();
    let mut file = open_ctrl_file(&path).unwrap();
    file.write_all(b"new").unwrap();
    file.rewind().unwrap();
    let mut read = String::new();
    file.read_to_string(&mut read).unwrap();
    assert_eq!(read, "new");
}

fn assert_not_opened(path: &Path, kind: io::ErrorKind) {
    let error = open_ctrl_file(path).unwrap_err();
    assert_eq!((error.path.as_path(), error.source.kind()), (path, kind));
    assert_eq!(
        error.to_string(),
        format!("failed to open {}", path.display())
    );
}

#[test]
fn a_missing_control_file_is_an_error_with_its_path_and_cause() {
    let dir = tempfile::tempdir().unwrap();
    assert_not_opened(&dir.path().join("control"), io::ErrorKind::NotFound);
}

#[test]
fn a_control_file_without_read_or_write_permission_is_an_error() {
    if !pplx_space_test_env::unprivileged_or_skip("be refused the open of a file of mode 000") {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("control");
    fs::write(&path, b"").unwrap();
    // No permission, read only, write only: the open asks for both.
    for mode in [0o000, 0o400, 0o200] {
        fs::set_permissions(&path, Permissions::from_mode(mode)).unwrap();
        assert_not_opened(&path, io::ErrorKind::PermissionDenied);
    }
}

#[test]
fn an_io_buffer_size_is_a_multiple_of_4096_from_4096_to_32_mib() {
    use IoBufBytesError::{NotAMultipleOf4096, TooLarge, TooSmall};

    const MAX: u32 = 33_554_432;
    assert_eq!((IoBufBytes::MIN, IoBufBytes::MAX), (4096, MAX));
    for bytes in [4096, 8192, MAX - 4096, MAX] {
        assert_eq!(IoBufBytes::new(bytes).map(IoBufBytes::get), Ok(bytes));
    }
    for (bytes, error) in [
        (0, TooSmall(0)),
        (4095, TooSmall(4095)),
        (4097, NotAMultipleOf4096(4097)),
        (MAX + 1, TooLarge(MAX + 1)),
        (MAX + 4096, TooLarge(MAX + 4096)),
        (u32::MAX, TooLarge(u32::MAX)),
    ] {
        assert_eq!(IoBufBytes::new(bytes), Err(error));
    }
}

#[test]
fn the_default_io_buffer_size_is_upstreams_and_is_valid() {
    assert_eq!(IoBufBytes::DEFAULT.get(), 256 * 1024);
    assert_eq!(IoBufBytes::new(256 * 1024), Ok(IoBufBytes::DEFAULT));
}

// A caller can tell whether the kernel may have run the command.
#[tokio::test]
async fn a_lost_completion_is_lost_and_a_command_not_sent_is_submit() {
    let mut ctrl = ctrl_of(7, [lost()]);
    let error = ctrl.add_dev().await.unwrap_err();
    let text = "add_dev ctrl cmd: the outcome is unknown";
    assert_lost(&error, CtrlOp::AddDev, text);
    let mut ctrl = ctrl_of(7, [ebadf()]);
    let error = ctrl.add_dev().await.unwrap_err();
    assert_not_sent(&error, CtrlOp::AddDev, "send add_dev ctrl cmd to ring");
    let mut ctrl = ctrl_of(7, [lost()]);
    let error = ctrl.del_dev_async().await.unwrap_err();
    let text = "del_dev ctrl cmd: the outcome is unknown";
    assert_lost(&error, CtrlOp::DelDev, text);
    let mut ctrl = ctrl_of(7, [ebadf()]);
    let error = ctrl.del_dev_async().await.unwrap_err();
    assert_not_sent(&error, CtrlOp::DelDev, "send del_dev ctrl cmd to ring");
    let mut ctrl = ctrl_of(7, [lost()]);
    let error = ctrl.stop_dev().await.unwrap_err();
    let text = "stop_dev ctrl cmd: the outcome is unknown";
    assert_lost(&error, CtrlOp::StopDev, text);
    let ctrl = ctrl_of(7, [lost()]);
    let error = ctrl.get_features().await.unwrap_err();
    let text = "get_features ctrl cmd: the outcome is unknown";
    assert_lost(&error, CtrlOp::GetFeatures, text);
}

#[tokio::test]
async fn no_command_is_sent_again_after_a_lost_completion() {
    // An interrupted command, the read that shows the device is the handle's,
    // and the command again, whose completion is lost.
    for command in 0..3 {
        let script = [eintr(), seen(my_pid(), 0xfeed), lost()];
        let mut ctrl = ctrl_of(7, script);
        let ended = match command {
            0 => ctrl.start_dev().await,
            1 => ctrl.start_user_recovery(Duration::from_secs(1)).await,
            _ => ctrl.end_user_recovery().await,
        };
        assert!(matches!(ended, Err(CtrlError::Lost { .. })), "{ended:?}");
        // The command, its one repeat, one read between them and nothing after.
        let sent = ctrl.port.sent();
        assert_eq!(sent.len(), 3);
        assert_eq!(without_reads(sent).len(), 2);
    }
}

// The kernel writes the device info and the completion is lost: the handle
// cannot use what the kernel wrote, and the port cannot free the buffer.
#[tokio::test]
async fn add_dev_with_a_lost_completion_keeps_the_device_info_and_the_payload() {
    let reply = Reply::writes(&dev_info_bytes(KERNEL_WROTE)).and_is_lost();
    let mut ctrl = ctrl_of(u32::MAX, [reply]);
    let error = ctrl.add_dev().await.unwrap_err();
    let text = "add_dev ctrl cmd: the outcome is unknown";
    assert_lost(&error, CtrlOp::AddDev, text);
    assert_eq!(dev_info_fields(&ctrl.dev_info), built(u32::MAX));
    assert_eq!((ctrl.port.lost(), ctrl.port.freed()), (1, 0));
}

#[tokio::test]
async fn get_dev_info_with_a_lost_completion_keeps_the_device_info_and_the_payload() {
    let reply = Reply::writes(&dev_info_bytes(KERNEL_WROTE)).and_is_lost();
    let mut ctrl = ctrl_of(7, [reply]);
    let error = ctrl.get_dev_info().await.unwrap_err();
    let text = "get_dev_info ctrl cmd: the outcome is unknown";
    assert_lost(&error, CtrlOp::GetDevInfo, text);
    assert_eq!(dev_info_fields(&ctrl.dev_info), built(7));
    assert_eq!((ctrl.port.lost(), ctrl.port.freed()), (1, 0));
}

#[tokio::test]
async fn a_lost_completion_confirms_nothing() {
    // A delete keeps the number, and the handle sends no second delete.
    let mut ctrl = ctrl_of(7, [lost()]);
    ctrl.del_dev_async().await.unwrap_err();
    assert_eq!(dev_info_fields(&ctrl.dev_info), built(7));
    ctrl.del_dev_async().await.unwrap_err();
    assert_eq!(ctrl.port.sent(), vec![bare(DEL_DEV_ASYNC, 7, 0)]);

    // Neither way to start a device counts.
    let mut ctrl = ctrl_of(7, [lost()]);
    ctrl.start_dev().await.unwrap_err();
    assert_not_started(&ctrl.update_size(8).await.unwrap_err());
    let mut ctrl = ctrl_of(7, [lost()]);
    ctrl.end_user_recovery().await.unwrap_err();
    assert_not_started(&ctrl.update_size(8).await.unwrap_err());
    assert_eq!(ctrl.port.sent().len(), 1);

    // An add_dev leaves the handle without the device that the kernel made.
    let reply = Reply::writes(&dev_info_bytes(KERNEL_WROTE)).and_is_lost();
    let mut ctrl = ctrl_of(u32::MAX, [reply]);
    ctrl.add_dev().await.unwrap_err();
    assert_eq!(dev_info_fields(&ctrl.dev_info), built(u32::MAX));
    assert_eq!((ctrl.port.lost(), ctrl.port.freed()), (1, 0));
}

fn assert_resize_refused<F>(mut call: Pin<&mut F>)
where
    F: Future<Output = Result<(), CtrlError>>,
{
    let Poll::Ready(Err(error)) = call.as_mut().poll(&mut Context::from_waker(Waker::noop()))
    else {
        panic!("the resize has no result at its first poll");
    };
    assert_no_device(&error, CtrlOp::UpdateSize, "update_size needs a device id");
}

#[test]
fn an_update_size_made_before_a_delete_sends_nothing_during_or_after_it() {
    let mut context = Context::from_waker(Waker::noop());
    let mut ctrl = started([
        Reply::completes(0).later(),
        Reply::writes(&dev_info_bytes(KERNEL_WROTE)),
    ]);
    let during = ctrl.update_size(8);
    let after = ctrl.update_size(16);
    let after_add = ctrl.update_size(32);
    let port = Arc::clone(&ctrl.port);
    {
        let mut delete = pin!(ctrl.del_dev_async());
        assert!(delete.as_mut().poll(&mut context).is_pending());
        assert_resize_refused(pin!(during));
        port.complete();
        assert!(matches!(
            delete.as_mut().poll(&mut context),
            Poll::Ready(Ok(()))
        ));
    }
    assert_resize_refused(pin!(after));
    assert!(matches!(
        pin!(ctrl.add_dev()).poll(&mut context),
        Poll::Ready(Ok(()))
    ));
    assert_resize_refused(pin!(after_add));
    let ops: Vec<_> = port.sent().iter().map(|sent| sent.op).collect();
    assert_eq!(ops, [START_DEV, DEL_DEV_ASYNC, ADD_DEV]);
}

#[tokio::test]
async fn a_delete_that_the_kernel_did_not_act_on_lets_an_earlier_update_size_send() {
    for reply in [Reply::completes(-libc::EPERM), ebadf()] {
        let mut ctrl = started([reply, Reply::completes(0)]);
        let resize = ctrl.update_size(8);
        ctrl.del_dev_async().await.unwrap_err();
        resize.await.unwrap();
        assert_eq!(ctrl.port.sent()[2], bare(UPDATE_SIZE, 7, 8));
    }
}

#[tokio::test(start_paused = true)]
async fn a_delete_that_may_have_happened_keeps_an_earlier_update_size_unsent() {
    // No answer: the driver may have marked the device. A later delete does
    // not lift it.
    for deletes in [1, 2] {
        let mut ctrl = started([lost()]);
        let resize = ctrl.update_size(8);
        for _ in 0..deletes {
            ctrl.del_dev_async().await.unwrap_err();
        }
        assert_resize_refused(pin!(resize));
        assert_resize_refused(pin!(ctrl.update_size(16)));
        assert_eq!(ctrl.port.sent().len(), 2);
    }

    // A delete that is dropped with its command in flight.
    let mut ctrl = started([Reply::completes(0).later()]);
    let resize = ctrl.update_size(8);
    {
        let mut delete = pin!(ctrl.del_dev_async());
        let mut context = Context::from_waker(Waker::noop());
        assert!(delete.as_mut().poll(&mut context).is_pending());
    }
    assert_resize_refused(pin!(resize));
    assert_eq!(ctrl.port.sent().len(), 2);
}

#[tokio::test]
async fn update_size_holds_the_delete_flag_while_the_port_takes_the_command() {
    let ctrl = started([Reply::completes(0)]);
    let flag = Arc::clone(&ctrl.deleting);
    let held = Arc::new(AtomicBool::new(false));
    let seen = Arc::clone(&held);
    ctrl.port
        .on_submit(move |_| seen.store(flag.try_lock().is_err(), Ordering::Relaxed));
    ctrl.update_size(8).await.unwrap();
    assert!(held.load(Ordering::Relaxed));
}

/// The commands that change the device, without the reads of its info.
fn without_reads(mut sent: Vec<Sent>) -> Vec<Sent> {
    sent.retain(|command| command.op != GET_DEV_INFO);
    sent
}

fn reads(sent: &[Sent]) -> usize {
    sent.iter()
        .filter(|command| command.op == GET_DEV_INFO)
        .count()
}

/// The reply to `GET_DEV_INFO` for device 7 with this server id and tag.
fn seen(pid: i32, tag: u64) -> Reply {
    let mut bytes = Vec::new();
    for field in [1u16, 16, 0, 0] {
        bytes.extend(field.to_ne_bytes());
    }
    for field in [4096u32, 7, pid.cast_unsigned(), 0] {
        bytes.extend(field.to_ne_bytes());
    }
    for field in [0, tag, 0, 0, 0] {
        bytes.extend(u64::to_ne_bytes(field));
    }
    Reply::writes(&bytes)
}

fn eintr() -> Reply {
    Reply::completes(-libc::EINTR)
}

fn my_pid() -> i32 {
    nix::unistd::getpid().as_raw()
}

/// Another device, no device, and no answer.
fn not_ours() -> [Reply; 5] {
    [
        seen(my_pid(), 0xbeef),
        seen(my_pid().wrapping_add(1), 0xfeed),
        seen(-1, 0xbeef),
        Reply::completes(-libc::ENODEV),
        Reply::completes(-libc::EPERM),
    ]
}

#[tokio::test]
async fn after_an_eintr_the_other_commands_are_not_sent_to_a_device_that_is_not_ours() {
    for reply in not_ours() {
        let mut ctrl = ctrl_of(7, [eintr(), reply]);
        let ended = ctrl.start_dev().await;
        assert!(matches!(ended, Err(CtrlError::Lost { .. })), "{ended:?}");
        assert_eq!(without_reads(ctrl.port.sent()).len(), 1);
    }
    for reply in not_ours() {
        let mut ctrl = ctrl_of(7, [eintr(), reply]);
        let ended = ctrl.end_user_recovery().await;
        assert!(matches!(ended, Err(CtrlError::Lost { .. })), "{ended:?}");
        assert_eq!(without_reads(ctrl.port.sent()).len(), 1);
    }
    for reply in not_ours() {
        let mut ctrl = ctrl_of(7, [eintr(), reply]);
        let ended = ctrl.start_user_recovery(Duration::from_secs(1)).await;
        assert!(matches!(ended, Err(CtrlError::Lost { .. })), "{ended:?}");
        assert_eq!(without_reads(ctrl.port.sent()).len(), 1);
    }
}

/// A device that was never started and a stopped one read -1 for their
/// server: the tag alone is no proof.
#[tokio::test]
async fn after_an_eintr_no_command_is_sent_again_to_a_device_that_reads_minus_one() {
    let mut ctrl = ctrl_of(7, [eintr(), seen(-1, 0xfeed)]);
    let ended = ctrl.start_dev().await;
    assert!(matches!(ended, Err(CtrlError::Lost { .. })), "{ended:?}");
    assert_eq!(without_reads(ctrl.port.sent()).len(), 1);

    let mut ctrl = ctrl_of(7, [eintr(), seen(-1, 0xfeed)]);
    let ended = ctrl.end_user_recovery().await;
    assert!(matches!(ended, Err(CtrlError::Lost { .. })), "{ended:?}");
    assert_eq!(without_reads(ctrl.port.sent()).len(), 1);

    let mut ctrl = ctrl_of(7, [eintr(), seen(-1, 0xfeed)]);
    let ended = ctrl.start_user_recovery(Duration::from_secs(1)).await;
    assert!(matches!(ended, Err(CtrlError::Lost { .. })), "{ended:?}");
    assert_eq!(without_reads(ctrl.port.sent()).len(), 1);
}

/// A device in recovery still holds the id of the old server, which has
/// ended: another process can have that id by now.
#[tokio::test]
async fn after_an_eintr_the_pid_that_was_read_is_no_proof() {
    let old = my_pid().wrapping_add(1);
    for command in 0..3 {
        let mut ctrl = ctrl_of(7, [seen(old, 0xfeed), eintr(), seen(old, 0xfeed)]);
        ctrl.get_dev_info().await.unwrap();
        let ended = match command {
            0 => ctrl.start_dev().await,
            1 => ctrl.end_user_recovery().await,
            _ => ctrl.start_user_recovery(Duration::from_secs(1)).await,
        };
        assert!(matches!(ended, Err(CtrlError::Lost { .. })), "{ended:?}");
        assert_eq!(without_reads(ctrl.port.sent()).len(), 1);
    }
}

/// After the recovery the old server's id is another process's, if any.
#[tokio::test]
async fn a_recovery_by_the_handle_renews_the_kept_server_id() {
    let old = my_pid().wrapping_add(1);
    let mut ctrl = ctrl_of(7, [seen(old, 0xfeed), Reply::completes(0)]);
    ctrl.get_dev_info().await.unwrap();
    ctrl.end_user_recovery().await.unwrap();
    assert_eq!(ctrl.dev_info().ublksrv_pid, my_pid());

    // Also when the command ended well after the handle asked for its end.
    let mut ctrl = ctrl_of(7, [seen(old, 0xfeed), Reply::completes(0).later()]);
    ctrl.get_dev_info().await.unwrap();
    {
        let mut call = pin!(ctrl.end_user_recovery());
        let mut context = Context::from_waker(Waker::noop());
        assert!(call.as_mut().poll(&mut context).is_pending());
    }
    ctrl.port.complete();
    let end = ctrl.end_waiting_command(COMMAND_END_LIMIT).await;
    assert_eq!(end, CommandEnd::Live);
    assert_eq!(ctrl.dev_info().ublksrv_pid, my_pid());
}

/// A refused `add_dev` made nothing, and the device of the handle stays.
#[tokio::test]
async fn a_refused_add_dev_keeps_the_id_of_a_device_that_the_handle_made_or_recovered() {
    let exists = || Reply::completes(-libc::EEXIST);

    let mut made = ctrl_of(7, [Reply::completes(0), exists()]);
    made.add_dev().await.unwrap();
    let id = made.dev_info().dev_id;
    made.add_dev().await.unwrap_err();
    assert_eq!(made.dev_info().dev_id, id);

    let mut recovering = ctrl_of(7, [Reply::completes(0), exists()]);
    recovering
        .start_user_recovery(Duration::from_secs(1))
        .await
        .unwrap();
    recovering.add_dev().await.unwrap_err();
    assert_eq!(recovering.dev_info().dev_id, 7);

    let mut resumed = ctrl_of(7, [Reply::completes(0), exists()]);
    resumed.end_user_recovery().await.unwrap();
    resumed.add_dev().await.unwrap_err();
    assert_eq!(resumed.dev_info().dev_id, 7);
}

#[tokio::test]
async fn a_handle_with_no_owner_tag_adds_no_device() {
    let port = ScriptedCtrlPort::new([]);
    let mut ctrl = UVMUblkCtrlBuilder::new()
        .with_port(port, LIMITS)
        .of_its_own_process();
    let added = ctrl.add_dev().await;
    assert!(
        matches!(added, Err(CtrlError::NoOwnerTag { op: CtrlOp::AddDev })),
        "{added:?}"
    );
    assert!(ctrl.port.sent().is_empty());
}

/// A stop that waits for ever, or whose answer was lost: no delete follows and
/// no second stop, from this handle or another one of the process.
#[tokio::test]
async fn nothing_that_ends_a_device_is_sent_beside_a_stop_with_no_known_end() {
    for reply in [Reply::completes(0).later(), lost()] {
        let mut ctrl = ctrl_of(7, [reply]);
        {
            let mut stop = pin!(ctrl.stop_dev());
            let mut context = Context::from_waker(Waker::noop());
            assert!(!matches!(
                stop.as_mut().poll(&mut context),
                Poll::Ready(Ok(()))
            ));
        }
        let mut other = ctrl_of(7, []);
        other.numbers = Arc::clone(&ctrl.numbers);
        for ended in [
            ctrl.del_dev_async().await,
            ctrl.stop_dev().await,
            other.del_dev_async().await,
            other.stop_dev().await,
        ] {
            assert!(
                matches!(ended, Err(CtrlError::EndNotKnown { .. })),
                "{ended:?}"
            );
        }
        assert_eq!(ctrl.port.so_far().len(), 1);
        assert_eq!(other.port.so_far().len(), 0);
    }

    // A stop that the driver refused has ended.
    let mut ctrl = ctrl_of(7, [Reply::completes(-libc::EPERM), Reply::completes(0)]);
    ctrl.stop_dev().await.unwrap_err();
    ctrl.del_dev_async().await.unwrap();
    assert_eq!(ctrl.port.so_far().len(), 2);
}

/// The kernel holds a `START_DEV` whose caller went away: a second one is
/// not sent beside it.
#[tokio::test(start_paused = true)]
async fn a_second_start_beside_a_waiting_one_is_not_sent() {
    let mut ctrl = ctrl_of(7, [Reply::completes(0).later()]);
    let mut call = Box::pin(ctrl.start_dev());
    let poll = call.as_mut().poll(&mut Context::from_waker(Waker::noop()));
    assert!(poll.is_pending());
    drop(call);
    let error = ctrl.start_dev().await.unwrap_err();
    assert!(
        matches!(
            error,
            CtrlError::Waiting {
                op: CtrlOp::StartDev
            }
        ),
        "{error:?}"
    );
    assert_eq!(ctrl.port.sent().len(), 1);
}

#[tokio::test]
async fn an_add_dev_after_a_delete_sends_the_settings_and_nothing_that_the_kernel_wrote() {
    let mut ctrl = ctrl_of(
        u32::MAX,
        [
            Reply::writes(&dev_info_bytes(KERNEL_WROTE)),
            Reply::writes(&dev_info_bytes(KERNEL_WROTE)),
            Reply::completes(0),
            Reply::writes(&dev_info_bytes(KERNEL_WROTE)),
        ],
    );
    ctrl.add_dev().await.unwrap();
    ctrl.get_dev_info().await.unwrap();
    ctrl.del_dev_async().await.unwrap();
    ctrl.add_dev().await.unwrap();
    let sent = ctrl.port.sent();
    assert_eq!(sent[3].op, ADD_DEV);
    // Another number than the deleted one, which was 5.
    let picked = u32::from_ne_bytes(sent[3].payload[12..16].try_into().unwrap());
    assert_ne!(picked, 5);
    assert_eq!(sent[3].payload, dev_info_bytes(built(picked)));
}

#[tokio::test]
async fn a_delete_that_finds_no_device_gives_up_the_id_and_blocks_an_older_resize() {
    let mut ctrl = ctrl_of(
        u32::MAX,
        [
            Reply::writes(&dev_info_bytes(KERNEL_WROTE)),
            Reply::completes(0),
            Reply::completes(-libc::ENODEV),
        ],
    );
    ctrl.add_dev().await.unwrap();
    ctrl.start_dev().await.unwrap();
    let resize = ctrl.update_size(8);
    let error = ctrl.del_dev_async().await.unwrap_err();
    assert_refused(&error, CtrlOp::DelDev, libc::ENODEV, "del_dev ctrl request");
    let error = resize.await.unwrap_err();
    assert_no_device(&error, CtrlOp::UpdateSize, "update_size needs a device id");
    let error = ctrl.del_dev_async().await.unwrap_err();
    assert_no_device(&error, CtrlOp::DelDev, "del_dev needs a device id");
    assert_eq!(ctrl.port.sent().len(), 3);
}

#[tokio::test]
async fn a_first_add_dev_with_no_answer_gives_up_the_id_of_the_builder() {
    let lost = Reply::completes(0).and_is_lost();
    for reply in [ebadf(), lost] {
        let mut ctrl = ctrl_of(7, [reply]);
        ctrl.add_dev().await.unwrap_err();
        assert_eq!(dev_info_fields(&ctrl.dev_info), built(u32::MAX));
    }

    // Dropped while the command is in flight.
    let mut ctrl = ctrl_of(7, [Reply::completes(0).later()]);
    let mut call = Box::pin(ctrl.add_dev());
    let poll = call.as_mut().poll(&mut Context::from_waker(Waker::noop()));
    assert!(matches!(poll, Poll::Pending));
    drop(call);
    assert_eq!(dev_info_fields(&ctrl.dev_info), built(u32::MAX));
}

/// Starts a recovery with a timeout of 40 ms and `script`, whose last reply
/// is marked `later`. That reply comes `late` after the deadline. Checks that
/// the call ends there, and returns its error and the number of commands.
async fn recovery_answered_late(script: Vec<Reply>, late: Duration) -> (CtrlError, usize) {
    let timeout = Duration::from_millis(40);
    let start = tokio::time::Instant::now();
    let mut ctrl = ctrl_of(7, script);
    let port = Arc::clone(&ctrl.port);
    let mut call = pin!(ctrl.start_user_recovery(timeout));
    let mut context = Context::from_waker(Waker::noop());
    assert!(call.as_mut().poll(&mut context).is_pending());
    tokio::time::advance(timeout + late).await;
    port.complete();
    let error = call.await.unwrap_err();
    assert_eq!(start.elapsed(), timeout + late);
    (error, port.sent().len())
}

#[tokio::test]
async fn a_delete_dropped_before_its_first_poll_changes_nothing() {
    let mut ctrl = started([Reply::completes(0)]);
    let resize = ctrl.update_size(8);
    drop(ctrl.del_dev_async());
    resize.await.unwrap();
    assert_eq!(dev_info_fields(&ctrl.dev_info), built(7));
    assert_eq!(ctrl.port.sent()[1], bare(UPDATE_SIZE, 7, 8));
}

#[test]
fn a_delete_waits_until_the_port_has_taken_a_resize() {
    let mut ctrl = started([Reply::completes(0), Reply::completes(0)]);
    let resize = ctrl.update_size(8);
    let port = Arc::clone(&ctrl.port);
    let (begin, begun) = mpsc::channel();
    let (end, ended) = mpsc::channel();
    let ended = Mutex::new(ended);
    port.on_submit(move |op| {
        if op == UPDATE_SIZE {
            begin.send(()).unwrap();
            // The delete can reach the port only if the resize lets it. The
            // wait ends at once then, and after the time limit otherwise.
            let _ = ended
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_millis(500));
        }
    });
    let delete = thread::spawn(move || {
        begun.recv().unwrap();
        let mut context = Context::from_waker(Waker::noop());
        let poll = pin!(ctrl.del_dev_async()).poll(&mut context);
        assert!(matches!(poll, Poll::Ready(Ok(()))));
        end.send(()).unwrap();
    });
    let mut context = Context::from_waker(Waker::noop());
    let poll = pin!(resize).poll(&mut context);
    assert!(matches!(poll, Poll::Ready(Ok(()))));
    delete.join().unwrap();
    let ops: Vec<_> = port.sent().iter().map(|sent| sent.op).collect();
    assert_eq!(ops, [START_DEV, UPDATE_SIZE, DEL_DEV_ASYNC]);
}

/// With the test of `add_dev`, `del_dev`, `stop_dev` and `get_features`
/// above, this covers each command.
#[tokio::test]
async fn a_lost_completion_names_its_command_and_the_port_keeps_the_payload() {
    let kept = |ctrl: &UVMUblkCtrl<ScriptedCtrlPort>| {
        assert_eq!((ctrl.port.lost(), ctrl.port.freed()), (1, 0));
    };
    let mut ctrl = ctrl_of(7, [lost()]);
    let error = ctrl.start_dev().await.unwrap_err();
    let text = "start_dev ctrl cmd: the outcome is unknown";
    assert_lost(&error, CtrlOp::StartDev, text);
    kept(&ctrl);
    let mut ctrl = ctrl_of(7, [lost()]);
    let error = ctrl.end_user_recovery().await.unwrap_err();
    let text = "end_user_recovery ctrl cmd: the outcome is unknown";
    assert_lost(&error, CtrlOp::EndUserRecovery, text);
    kept(&ctrl);
    let mut ctrl = ctrl_of(7, [lost()]);
    let timeout = Duration::from_secs(1);
    let error = ctrl.start_user_recovery(timeout).await.unwrap_err();
    assert_recovery_unknown(&error);
    kept(&ctrl);
    let mut ctrl = ctrl_of(7, [lost()]);
    let params = ublk_sys::ublk_params::default();
    let error = ctrl.set_params(params).await.unwrap_err();
    let text = "set_params ctrl cmd: the outcome is unknown";
    assert_lost(&error, CtrlOp::SetParams, text);
    kept(&ctrl);
    let ctrl = ctrl_of(7, [lost()]);
    let Err(error) = ctrl.get_params().await else {
        panic!("a lost completion gives no parameters");
    };
    let text = "get_params ctrl cmd: the outcome is unknown";
    assert_lost(&error, CtrlOp::GetParams, text);
    kept(&ctrl);

    // The handle does not take what the kernel wrote.
    let reply = Reply::writes(&dev_info_bytes(KERNEL_WROTE)).and_is_lost();
    let mut ctrl = ctrl_of(7, [reply]);
    let error = ctrl.get_dev_info().await.unwrap_err();
    let text = "get_dev_info ctrl cmd: the outcome is unknown";
    assert_lost(&error, CtrlOp::GetDevInfo, text);
    assert_eq!(dev_info_fields(&ctrl.dev_info), built(7));
    kept(&ctrl);

    // The handle stays started: a later resize is sent.
    let ctrl = started([lost(), Reply::completes(0)]);
    let error = ctrl.update_size(8).await.unwrap_err();
    let text = "update_size ctrl cmd: the outcome is unknown";
    assert_lost(&error, CtrlOp::UpdateSize, text);
    kept(&ctrl);
    ctrl.update_size(16).await.unwrap();
    assert_eq!(ctrl.port.sent().len(), 3);
}

#[tokio::test]
async fn a_new_device_of_the_handle_can_be_resized_after_a_delete() {
    // A delete that succeeded, and one whose completion is lost.
    for (delete, deleted) in [(Reply::completes(0), true), (lost(), false)] {
        let mut ctrl = started([
            delete,
            Reply::writes(&dev_info_bytes(KERNEL_WROTE)),
            Reply::completes(0),
            Reply::completes(0),
        ]);
        assert_eq!(ctrl.del_dev_async().await.is_ok(), deleted);
        ctrl.add_dev().await.unwrap();
        ctrl.start_dev().await.unwrap();
        ctrl.update_size(8).await.unwrap();
        assert_eq!(ctrl.port.sent()[4], bare(UPDATE_SIZE, 5, 8));
    }
}

#[tokio::test]
async fn del_dev_fails_with_the_errno_of_any_other_result() {
    // 4 is EINTR and not its negation: no retry.
    for (res, errno) in [
        (-libc::EBUSY, libc::EBUSY),
        (-libc::EINVAL, libc::EINVAL),
        (-libc::ENODEV, libc::ENODEV),
        (libc::EINTR, -libc::EINTR),
    ] {
        let mut ctrl = ctrl_of(7, [Reply::completes(res)]);
        let error = ctrl.del_dev_async().await.unwrap_err();
        assert_refused(&error, CtrlOp::DelDev, errno, "del_dev ctrl request");
        assert_eq!(ctrl.port.sent().len(), 1);
    }

    // A command that is not sent is not sent again.
    let mut ctrl = ctrl_of(7, [ebadf()]);
    let error = ctrl.del_dev_async().await.unwrap_err();
    assert_not_sent(&error, CtrlOp::DelDev, "send del_dev ctrl cmd to ring");
    assert_eq!(ctrl.port.sent().len(), 1);
}

#[tokio::test]
async fn end_user_recovery_is_lost_when_the_command_sent_again_after_eintr_is_not_sent() {
    let mut ctrl = ctrl_of(
        7,
        [Reply::completes(-libc::EINTR), Reply::completes(0), ebadf()],
    );
    let error = ctrl.end_user_recovery().await.unwrap_err();
    let text = "end_user_recovery ctrl cmd: the outcome is unknown";
    assert_lost(&error, CtrlOp::EndUserRecovery, text);
    assert_eq!(ctrl.port.sent().len(), 3);
    assert_not_started(&ctrl.update_size(8).await.unwrap_err());
}

#[tokio::test]
async fn start_dev_is_lost_when_the_command_sent_again_after_eintr_is_not_sent() {
    let mut ctrl = ctrl_of(
        7,
        [Reply::completes(-libc::EINTR), Reply::completes(0), ebadf()],
    );
    let error = ctrl.start_dev().await.unwrap_err();
    let text = "start_dev ctrl cmd: the outcome is unknown";
    assert_lost(&error, CtrlOp::StartDev, text);
    assert_eq!(ctrl.port.sent().len(), 3);
    assert_not_started(&ctrl.update_size(8).await.unwrap_err());
}

#[tokio::test(start_paused = true)]
async fn start_user_recovery_is_lost_when_a_command_after_eintr_is_not_sent() {
    let eintr = || Reply::completes(-libc::EINTR);
    // Right after the EINTR, and after an EBUSY that followed it.
    let read = || Reply::completes(0);
    for script in [
        vec![eintr(), read(), ebadf()],
        vec![eintr(), read(), busy(), ebadf()],
    ] {
        let commands = script.len();
        let mut ctrl = ctrl_of(7, script);
        let timeout = Duration::from_secs(1);
        let error = ctrl.start_user_recovery(timeout).await.unwrap_err();
        assert_recovery_unknown(&error);
        assert_eq!(ctrl.port.sent().len(), commands);
    }

    // With no EINTR before it, no command can have acted.
    let mut ctrl = ctrl_of(7, [busy(), ebadf()]);
    let timeout = Duration::from_secs(1);
    let error = ctrl.start_user_recovery(timeout).await.unwrap_err();
    let text = "send start_user_recovery ctrl cmd to ring";
    assert_not_sent(&error, CtrlOp::StartUserRecovery, text);
}

#[tokio::test(start_paused = true)]
async fn start_user_recovery_does_not_pause_after_ebusy_past_the_deadline() {
    // A pause of 0 would end at the next step of the clock, 1 ms.
    let late = Duration::from_nanos(1);
    let (error, commands) = recovery_answered_late(vec![busy().later()], late).await;
    let text = "start_user_recovery ctrl request";
    assert_refused(&error, CtrlOp::StartUserRecovery, libc::EBUSY, text);
    assert_eq!(commands, 1);
}

#[tokio::test(start_paused = true)]
async fn start_user_recovery_takes_a_refusal_after_eintr_at_the_deadline_as_the_outcome() {
    for errno in [libc::EBUSY, libc::ENODEV, libc::EINVAL] {
        let script = vec![
            Reply::completes(-libc::EINTR),
            Reply::completes(0),
            Reply::completes(-errno).later(),
        ];
        let (error, commands) = recovery_answered_late(script, Duration::ZERO).await;
        let text = "start_user_recovery ctrl request";
        assert_refused(&error, CtrlOp::StartUserRecovery, errno, text);
        assert_eq!(commands, 3);
    }
}

/// The source gives the deleted number to a later call, and to a later try of
/// one call: neither asks for it.
#[tokio::test]
async fn no_later_add_dev_picks_the_number_of_the_deleted_device() {
    let mut ctrl = ctrl_of(
        u32::MAX,
        [
            Reply::writes(&dev_info_bytes(KERNEL_WROTE)),
            Reply::completes(0),
            Reply::completes(-libc::EINVAL),
            Reply::completes(-libc::EEXIST),
            Reply::writes(&dev_info_bytes(KERNEL_WROTE)),
        ],
    );
    ctrl.add_dev().await.unwrap();
    ctrl.del_dev_async().await.unwrap();
    // The device had the number 5.
    super::NEXT_RANDOM.set(Some(5));
    ctrl.add_dev().await.unwrap_err();
    super::NEXT_RANDOM.set(Some(5));
    ctrl.add_dev().await.unwrap();
    let asked: Vec<u32> = ctrl.port.sent()[2..]
        .iter()
        .map(|sent| u32::from_ne_bytes(sent.payload[12..16].try_into().unwrap()))
        .collect();
    assert_eq!(asked[..2], [6, 6]);
    assert_ne!(asked[2], 5);
}
