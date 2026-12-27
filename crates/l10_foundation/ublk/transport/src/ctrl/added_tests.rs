//! Tests added to the ported file. No test needs a ublk device: the commands
//! go to a scripted port, and each expected value is written here and not
//! taken from the crate.

use std::future::Future;
use std::io;
use std::pin::{Pin, pin};
use std::sync::mpsc;
use std::task::{Context, Poll, Waker};
use std::thread;

use super::scripted_port::{Header, Reply, ScriptedCtrlPort, Sent};
use super::*;

/// `UBLK_U_CMD_GET_FEATURES`, `_IOR('u', 0x13, struct ublksrv_ctrl_cmd)`.
const GET_FEATURES: u32 = 0x8020_7513;
/// `UBLK_U_CMD_GET_DEV_INFO`, `_IOR('u', 0x02, struct ublksrv_ctrl_cmd)`.
const GET_DEV_INFO: u32 = 0x8020_7502;
/// `UBLK_U_CMD_ADD_DEV`, `_IOWR('u', 0x04, struct ublksrv_ctrl_cmd)`.
const ADD_DEV: u32 = 0xc020_7504;
/// `UBLK_U_CMD_DEL_DEV`, `_IOWR('u', 0x05, struct ublksrv_ctrl_cmd)`.
const DEL_DEV: u32 = 0xc020_7505;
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

fn ctrl(script: impl IntoIterator<Item = Reply>) -> UVMUblkCtrl<ScriptedCtrlPort> {
    UVMUblkCtrlBuilder::new().with_port(ScriptedCtrlPort::new(script))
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
        .max_io_buf_bytes(4096)
        .user_recovery(true)
        .owner_tag(0xfeed)
        .dev_id(7)
        .with_port(ScriptedCtrlPort::new([]));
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
        builder.with_port(ScriptedCtrlPort::new([])).dev_info.flags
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
        .owner_tag(0xfeed)
        .dev_id(dev_id)
        .with_port(ScriptedCtrlPort::new(script))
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
            dev_id: u32::MAX,
            queue_id: u16::MAX,
            len: 64,
            ..Header::default()
        }
    );
    assert_eq!(sent[0].tail, [0; 48]);
    // The kernel read the device info of the builder.
    assert_eq!(sent[0].payload, dev_info_bytes(built(u32::MAX)));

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

        let error = ctrl.del_dev().await.unwrap_err();
        assert_no_device(&error, CtrlOp::DelDev, "del_dev needs a device id");
        let error = ctrl.start_dev().await.unwrap_err();
        assert_no_device(&error, CtrlOp::StartDev, "start_dev needs a device id");
        let sent = ctrl.port.sent();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].op, ADD_DEV);
    }
}

#[tokio::test]
async fn an_add_dev_after_a_refused_one_asks_the_kernel_to_choose_the_id() {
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
    assert_eq!(
        (sent[0].header.dev_id, sent[1].header.dev_id),
        (7, u32::MAX)
    );
    assert_eq!(sent[1].payload, dev_info_bytes(built(u32::MAX)));
}

#[tokio::test]
async fn a_handle_without_a_device_id_sends_no_device_command() {
    let mut handle = ctrl([]);
    let errors = [
        (CtrlOp::DelDev, handle.del_dev().await.unwrap_err()),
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

#[tokio::test]
async fn del_dev_sends_the_command_again_while_the_kernel_answers_eintr() {
    let mut ctrl = ctrl_of(
        7,
        [
            Reply::completes(-libc::EINTR),
            Reply::completes(-libc::EINTR),
            Reply::completes(0),
        ],
    );
    ctrl.del_dev().await.unwrap();
    assert_eq!(ctrl.port.sent(), vec![bare(DEL_DEV, 7, 0); 3]);
    assert_eq!((ctrl.port.in_flight(), ctrl.port.freed()), (0, 0));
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
        let error = ctrl.del_dev().await.unwrap_err();
        assert_refused(&error, CtrlOp::DelDev, errno, "del_dev ctrl request");
        assert_eq!(ctrl.port.sent().len(), 1);
    }

    // A command that is not sent is not sent again.
    let mut ctrl = ctrl_of(7, [ebadf()]);
    let error = ctrl.del_dev().await.unwrap_err();
    assert_not_sent(&error, CtrlOp::DelDev, "send del_dev ctrl cmd to ring");
    assert_eq!(ctrl.port.sent().len(), 1);
}

#[tokio::test]
async fn del_dev_after_eintr_fails_with_any_errno_but_enodev() {
    for errno in [libc::EBUSY, libc::EINVAL] {
        let mut ctrl = ctrl_of(
            7,
            [Reply::completes(-libc::EINTR), Reply::completes(-errno)],
        );
        let error = ctrl.del_dev().await.unwrap_err();
        assert_refused(&error, CtrlOp::DelDev, errno, "del_dev ctrl request");
        assert_eq!(ctrl.port.sent().len(), 2);
    }
}

#[tokio::test]
async fn start_dev_sends_the_process_id_and_retries_on_eintr() {
    let mut ctrl = ctrl_of(7, [Reply::completes(-libc::EINTR), Reply::completes(0)]);
    ctrl.start_dev().await.unwrap();
    // `data[0]` is the id of the process that serves the device.
    assert_eq!(ctrl.port.sent(), vec![bare(START_DEV, 7, pid()); 2]);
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
                Reply::completes(-libc::EINTR),
                Reply::completes(0),
            ],
        );
        ctrl.start_user_recovery(timeout).await.unwrap();
        assert_eq!(ctrl.port.sent(), vec![bare(START_USER_RECOVERY, 7, 0); 3]);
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
    let mut ctrl = ctrl_of(7, [Reply::completes(-libc::EINTR), Reply::completes(0)]);
    ctrl.end_user_recovery().await.unwrap();
    // `data[0]` is the id of the process that serves the device from now.
    assert_eq!(ctrl.port.sent(), vec![bare(END_USER_RECOVERY, 7, pid()); 2]);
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
    deleted.del_dev().await.unwrap();
    let error = deleted.update_size(8).await.unwrap_err();
    assert_no_device(&error, CtrlOp::UpdateSize, "update_size needs a device id");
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
    assert_eq!(sent[2].header.dev_id, u32::MAX);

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
        .owner_tag(TAG)
        .dev_id(7)
        .with_port(ScriptedCtrlPort::new([Reply::completes(0)]));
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
fn a_del_dev_that_is_dropped_while_its_retry_is_in_flight_sends_no_further_command() {
    let mut ctrl = ctrl_of(
        7,
        [
            Reply::completes(-libc::EINTR),
            Reply::completes(-libc::EINTR).later(),
        ],
    );

    // The first command is answered with EINTR inside the first poll, and
    // the call sends the second, which stays in flight.
    let mut call = Box::pin(ctrl.del_dev());
    let poll = call.as_mut().poll(&mut Context::from_waker(Waker::noop()));
    assert!(matches!(poll, Poll::Pending));
    drop(call);
    assert_eq!(ctrl.port.in_flight(), 1);

    // The second answer is EINTR too. The call is gone: a third command
    // would find no reply in the script, and would be in flight.
    assert_eq!(ctrl.port.complete(), Vec::<u8>::new());
    assert_eq!(ctrl.port.in_flight(), 0);
    assert_eq!(ctrl.port.sent(), vec![bare(DEL_DEV, 7, 0); 2]);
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
async fn a_call_after_a_command_that_was_not_sent_sends_the_same_command_again() {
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
                dev_id: u32::MAX,
                queue_id: u16::MAX,
                len: 64,
                ..Header::default()
            }
        );
        assert_eq!(command.payload, dev_info_bytes(built(u32::MAX)));
    }
    assert_eq!(dev_info_fields(&ctrl.dev_info), KERNEL_WROTE);
    // The port freed the payload of the command that was not sent.
    assert_eq!((ctrl.port.in_flight(), ctrl.port.freed()), (0, 1));
}

/// The driver marks a device as deleted and then waits until its number is
/// free. A signal ends that wait with EINTR. The command that `del_dev` sends
/// again then finds no device: the delete worked.
#[tokio::test]
async fn del_dev_takes_enodev_after_eintr_as_a_device_that_is_deleted() {
    let mut ctrl = ctrl_of(
        7,
        [
            Reply::completes(-libc::EINTR),
            Reply::completes(-libc::ENODEV),
        ],
    );
    let result = ctrl.del_dev().await;
    assert!(result.is_ok(), "{result:?}");
    assert_eq!(ctrl.port.sent(), vec![bare(DEL_DEV, 7, 0); 2]);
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

#[tokio::test]
async fn a_del_dev_that_succeeds_leaves_the_handle_without_a_device_id() {
    // Both ways in which `del_dev` succeeds.
    for script in [vec![0], vec![-libc::EINTR, -libc::ENODEV]] {
        let commands = script.len();
        let mut ctrl = ctrl_of(
            7,
            script.into_iter().map(Reply::completes).collect::<Vec<_>>(),
        );
        ctrl.del_dev().await.unwrap();
        assert_eq!(dev_info_fields(&ctrl.dev_info), built(u32::MAX));

        let error = ctrl.del_dev().await.unwrap_err();
        assert_no_device(&error, CtrlOp::DelDev, "del_dev needs a device id");
        let error = ctrl.start_dev().await.unwrap_err();
        assert_no_device(&error, CtrlOp::StartDev, "start_dev needs a device id");
        let error = ctrl.get_dev_info().await.unwrap_err();
        assert_no_device(&error, CtrlOp::GetDevInfo, "get_dev_info needs a device id");
        assert_eq!(ctrl.port.sent(), vec![bare(DEL_DEV, 7, 0); commands]);
    }
}

#[tokio::test]
async fn get_cdev_path_after_a_del_dev_that_succeeds_names_no_device() {
    let mut ctrl = ctrl_of(7, vec![Reply::completes(0)]);
    ctrl.del_dev().await.unwrap();
    assert_eq!(
        ctrl.get_cdev_path(),
        std::path::Path::new("/dev/ublkc4294967295")
    );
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
    let error = ctrl.del_dev().await.unwrap_err();
    let text = "del_dev ctrl cmd: the outcome is unknown";
    assert_lost(&error, CtrlOp::DelDev, text);
    let mut ctrl = ctrl_of(7, [ebadf()]);
    let error = ctrl.del_dev().await.unwrap_err();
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
    let script = || [Reply::completes(-libc::EINTR), lost()];
    let mut ctrl = ctrl_of(7, script());
    ctrl.del_dev().await.unwrap_err();
    assert_eq!(ctrl.port.sent().len(), 2);
    let mut ctrl = ctrl_of(7, script());
    ctrl.start_dev().await.unwrap_err();
    assert_eq!(ctrl.port.sent().len(), 2);
    let mut ctrl = ctrl_of(7, script());
    ctrl.start_user_recovery(Duration::from_secs(1))
        .await
        .unwrap_err();
    assert_eq!(ctrl.port.sent().len(), 2);
    let mut ctrl = ctrl_of(7, script());
    ctrl.end_user_recovery().await.unwrap_err();
    assert_eq!(ctrl.port.sent().len(), 2);
}

#[tokio::test]
async fn a_lost_completion_confirms_nothing() {
    // A delete keeps the number, and the handle sends no second delete.
    let mut ctrl = ctrl_of(7, [lost()]);
    ctrl.del_dev().await.unwrap_err();
    assert_eq!(dev_info_fields(&ctrl.dev_info), built(7));
    ctrl.del_dev().await.unwrap_err();
    assert_eq!(ctrl.port.sent(), vec![bare(DEL_DEV, 7, 0)]);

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
        let mut delete = pin!(ctrl.del_dev());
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
    assert_eq!(ops, [START_DEV, DEL_DEV, ADD_DEV]);
}

#[tokio::test]
async fn a_delete_that_the_kernel_did_not_act_on_lets_an_earlier_update_size_send() {
    for reply in [Reply::completes(-libc::EPERM), ebadf()] {
        let mut ctrl = started([reply, Reply::completes(0)]);
        let resize = ctrl.update_size(8);
        ctrl.del_dev().await.unwrap_err();
        resize.await.unwrap();
        assert_eq!(ctrl.port.sent()[2], bare(UPDATE_SIZE, 7, 8));
    }
}

#[tokio::test]
async fn a_delete_that_may_have_happened_keeps_an_earlier_update_size_unsent() {
    // No answer, and a refusal after an EINTR: the driver may have marked
    // the device. A later delete does not lift it.
    let eintr = Reply::completes(-libc::EINTR);
    for (script, deletes) in [
        (vec![lost()], 1),
        (vec![lost()], 2),
        (vec![eintr, Reply::completes(-libc::EPERM)], 2),
    ] {
        let commands = script.len();
        let mut ctrl = started(script);
        let resize = ctrl.update_size(8);
        for _ in 0..deletes {
            ctrl.del_dev().await.unwrap_err();
        }
        assert_resize_refused(pin!(resize));
        assert_resize_refused(pin!(ctrl.update_size(16)));
        assert_eq!(ctrl.port.sent().len(), 1 + commands);
    }

    // A delete that is dropped with its command in flight.
    let mut ctrl = started([Reply::completes(0).later()]);
    let resize = ctrl.update_size(8);
    {
        let mut delete = pin!(ctrl.del_dev());
        let mut context = Context::from_waker(Waker::noop());
        assert!(delete.as_mut().poll(&mut context).is_pending());
    }
    assert_resize_refused(pin!(resize));
    assert_eq!(ctrl.port.sent().len(), 2);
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
        let poll = pin!(ctrl.del_dev()).poll(&mut context);
        assert!(matches!(poll, Poll::Ready(Ok(()))));
        end.send(()).unwrap();
    });
    let mut context = Context::from_waker(Waker::noop());
    let poll = pin!(resize).poll(&mut context);
    assert!(matches!(poll, Poll::Ready(Ok(()))));
    delete.join().unwrap();
    let ops: Vec<_> = port.sent().iter().map(|sent| sent.op).collect();
    assert_eq!(ops, [START_DEV, UPDATE_SIZE, DEL_DEV]);
}

#[tokio::test]
async fn del_dev_is_lost_when_the_command_sent_again_after_eintr_is_not_sent() {
    let mut ctrl = ctrl_of(7, [Reply::completes(-libc::EINTR), ebadf()]);
    let error = ctrl.del_dev().await.unwrap_err();
    let text = "del_dev ctrl cmd: the outcome is unknown";
    assert_lost(&error, CtrlOp::DelDev, text);
    assert_eq!(ctrl.port.sent(), vec![bare(DEL_DEV, 7, 0); 2]);
}

#[tokio::test(start_paused = true)]
async fn start_user_recovery_is_lost_when_a_command_after_eintr_is_not_sent() {
    let eintr = || Reply::completes(-libc::EINTR);
    // Right after the EINTR, and after an EBUSY that followed it.
    for script in [vec![eintr(), ebadf()], vec![eintr(), busy(), ebadf()]] {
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

#[tokio::test]
async fn a_second_add_dev_that_fails_keeps_the_device_of_the_handle() {
    let added = || Reply::writes(&dev_info_bytes(KERNEL_WROTE));
    let mut other = KERNEL_WROTE;
    other[5] = 9;
    let refused = || Reply::writes(&dev_info_bytes(other)).and_completes(-libc::EEXIST);
    let mut ctrl = ctrl_of(
        u32::MAX,
        [
            added(),
            Reply::completes(0),
            refused(),
            Reply::completes(0),
            lost(),
            Reply::completes(0).later(),
            Reply::completes(0),
            Reply::completes(0),
        ],
    );
    ctrl.add_dev().await.unwrap();
    ctrl.start_dev().await.unwrap();

    let error = ctrl.add_dev().await.unwrap_err();
    assert_refused(&error, CtrlOp::AddDev, libc::EEXIST, "add_dev ctrl request");
    assert_eq!(dev_info_fields(&ctrl.dev_info), KERNEL_WROTE);
    // The device stays started.
    ctrl.update_size(8).await.unwrap();

    // One whose completion is lost, and one that is dropped.
    ctrl.add_dev().await.unwrap_err();
    {
        let mut call = pin!(ctrl.add_dev());
        let mut context = Context::from_waker(Waker::noop());
        assert!(call.as_mut().poll(&mut context).is_pending());
    }
    assert_eq!(dev_info_fields(&ctrl.dev_info), KERNEL_WROTE);

    ctrl.stop_dev().await.unwrap();
    ctrl.del_dev().await.unwrap();
    let sent = ctrl.port.sent();
    assert_eq!((sent[6].op, sent[6].header.dev_id), (STOP_DEV, 5));
    assert_eq!((sent[7].op, sent[7].header.dev_id), (DEL_DEV, 5));

    // After a delete that may have happened, the number may not be the
    // handle's any more: a refused add_dev drops it.
    let mut ctrl = ctrl_of(u32::MAX, [added(), lost(), refused()]);
    ctrl.add_dev().await.unwrap();
    ctrl.del_dev().await.unwrap_err();
    ctrl.add_dev().await.unwrap_err();
    let error = ctrl.del_dev().await.unwrap_err();
    assert_no_device(&error, CtrlOp::DelDev, "del_dev needs a device id");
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
        assert_eq!(ctrl.del_dev().await.is_ok(), deleted);
        ctrl.add_dev().await.unwrap();
        ctrl.start_dev().await.unwrap();
        ctrl.update_size(8).await.unwrap();
        assert_eq!(ctrl.port.sent()[4], bare(UPDATE_SIZE, 5, 8));
    }
}

#[tokio::test]
async fn a_delete_dropped_before_its_first_poll_changes_nothing() {
    let mut ctrl = started([Reply::completes(0)]);
    let resize = ctrl.update_size(8);
    drop(ctrl.del_dev());
    resize.await.unwrap();
    assert_eq!(dev_info_fields(&ctrl.dev_info), built(7));
    assert_eq!(ctrl.port.sent()[1], bare(UPDATE_SIZE, 7, 8));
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

#[tokio::test(start_paused = true)]
async fn start_user_recovery_does_not_pause_after_ebusy_past_the_deadline() {
    // A pause of 0 would end at the next step of the clock, 1 ms.
    let late = Duration::from_nanos(1);
    let (error, commands) = recovery_answered_late(vec![busy().later()], late).await;
    let text = "start_user_recovery ctrl request";
    assert_refused(&error, CtrlOp::StartUserRecovery, libc::EBUSY, text);
    assert_eq!(commands, 1);
}

// The last answer decides: a refusal after `EINTR` is a known outcome.
#[tokio::test(start_paused = true)]
async fn start_user_recovery_takes_a_refusal_after_eintr_at_the_deadline_as_the_outcome() {
    for errno in [libc::EBUSY, libc::ENODEV, libc::EINVAL] {
        let script = vec![
            Reply::completes(-libc::EINTR),
            Reply::completes(-errno).later(),
        ];
        let (error, commands) = recovery_answered_late(script, Duration::ZERO).await;
        let text = "start_user_recovery ctrl request";
        assert_refused(&error, CtrlOp::StartUserRecovery, errno, text);
        assert_eq!(commands, 2);
    }
}

#[tokio::test]
async fn start_dev_is_lost_when_the_command_sent_again_after_eintr_is_not_sent() {
    let mut ctrl = ctrl_of(7, [Reply::completes(-libc::EINTR), ebadf()]);
    let error = ctrl.start_dev().await.unwrap_err();
    let text = "start_dev ctrl cmd: the outcome is unknown";
    assert_lost(&error, CtrlOp::StartDev, text);
    assert_eq!(ctrl.port.sent().len(), 2);
    assert_not_started(&ctrl.update_size(8).await.unwrap_err());
}

#[tokio::test]
async fn end_user_recovery_is_lost_when_the_command_sent_again_after_eintr_is_not_sent() {
    let mut ctrl = ctrl_of(7, [Reply::completes(-libc::EINTR), ebadf()]);
    let error = ctrl.end_user_recovery().await.unwrap_err();
    let text = "end_user_recovery ctrl cmd: the outcome is unknown";
    assert_lost(&error, CtrlOp::EndUserRecovery, text);
    assert_eq!(ctrl.port.sent().len(), 2);
    assert_not_started(&ctrl.update_size(8).await.unwrap_err());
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
    ctrl.del_dev().await.unwrap();
    ctrl.add_dev().await.unwrap();
    let sent = ctrl.port.sent();
    assert_eq!(sent[3].op, ADD_DEV);
    assert_eq!(sent[3].payload, dev_info_bytes(built(u32::MAX)));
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
    let error = ctrl.del_dev().await.unwrap_err();
    assert_refused(&error, CtrlOp::DelDev, libc::ENODEV, "del_dev ctrl request");
    let error = resize.await.unwrap_err();
    assert_no_device(&error, CtrlOp::UpdateSize, "update_size needs a device id");
    let error = ctrl.del_dev().await.unwrap_err();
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
