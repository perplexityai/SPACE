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
    let [Sent { op, header, tail }] = sent[..] else {
        panic!("one command, got {sent:?}");
    };
    assert_eq!(op, GET_FEATURES);
    assert_eq!(
        Header { addr: 0, ..header },
        Header {
            queue_id: u16::MAX,
            len: 8,
            ..Header::default()
        }
    );
    assert_eq!(tail, [0; 48]);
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
