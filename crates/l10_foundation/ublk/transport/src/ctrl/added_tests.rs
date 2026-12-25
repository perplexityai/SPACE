//! Tests added to the ported file. No test needs a ublk device: the commands
//! go to a scripted port, and each expected value is written here and not
//! taken from the crate.

use std::future::Future;
use std::io;
use std::task::{Context, Poll, Waker};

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
        .zero_copy(true)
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
        (7, 1 << 11, 0xfeed)
    );
    assert_eq!(u32::try_from(info.ublksrv_pid).unwrap(), std::process::id());
    // The kernel fills the other fields; the handle starts with them at 0.
    assert_eq!((info.state, info.pad0, info.pad1), (0, 0, 0));
    assert_eq!((info.owner_uid, info.owner_gid), (0, 0));
    assert_eq!((info.reserved1, info.reserved2), (0, 0));
    assert_eq!(set.get_cdev_path(), PathBuf::from("/dev/ublkc7"));
}

#[test]
fn zero_copy_off_clears_its_bit_and_no_other() {
    let both = UVMUblkCtrlBuilder::new()
        .user_recovery(true)
        .zero_copy(true);
    assert_eq!(both.ctrl_flags, (1 << 3) | (1 << 4) | (1 << 11));
    assert_eq!(both.zero_copy(false).ctrl_flags, (1 << 3) | (1 << 4));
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
async fn add_dev_that_the_kernel_refuses_keeps_what_the_kernel_wrote() {
    // The kernel writes the device info before the last step of ADD_DEV,
    // which can fail. Upstream's handle then holds what the kernel wrote.
    // Each result other than 0 is an error, also one above 0.
    for (res, errno) in [(-libc::ENOMEM, libc::ENOMEM), (1, -1)] {
        let reply = Reply::writes(&dev_info_bytes(KERNEL_WROTE)).and_completes(res);
        let mut ctrl = ctrl_of(u32::MAX, [reply]);
        let error = ctrl.add_dev().await.unwrap_err();
        assert_refused(&error, CtrlOp::AddDev, errno, "add_dev ctrl request");
        assert_eq!(dev_info_fields(&ctrl.dev_info), KERNEL_WROTE);
        assert_eq!(ctrl.port.sent().len(), 1);
    }
}

#[tokio::test]
async fn add_dev_that_is_not_sent_leaves_the_device_info() {
    let mut ctrl = ctrl_of(u32::MAX, [ebadf()]);
    let error = ctrl.add_dev().await.unwrap_err();
    assert_not_sent(&error, CtrlOp::AddDev, "send add_dev ctrl cmd to ring");
    assert_eq!(dev_info_fields(&ctrl.dev_info), built(u32::MAX));
    assert_eq!((ctrl.port.in_flight(), ctrl.port.freed()), (0, 0));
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
    for (res, errno) in [(-libc::EBUSY, libc::EBUSY), (libc::EINTR, -libc::EINTR)] {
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
