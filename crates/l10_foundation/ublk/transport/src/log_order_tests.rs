//! A subscriber can block at any log, so the record of a failure is made
//! before its log. Each test looks for the record from inside the log.
//!
//! The ring of the failed fetch is the real one, on a plain file. The other
//! ring is a script: no plain file gives a request or a panic of a slot job.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::fmt;
use std::io::Write;
use std::sync::{Arc, Once, mpsc};
use std::time::Duration;

use pplx_space_ublk_uapi as ublk_sys;
use tokio::sync::{oneshot, watch};
use tracing::field::{Field, Visit};
use tracing::{Event, Metadata, Subscriber, span};

use crate::failure::publish;
use crate::queue::ring::sealed;
use crate::queue_thread::spawn_queue;
use crate::served::{CharDev, numbers};
use crate::server_lock::taken;
use crate::uring::Ring;
use crate::{
    DeviceTarget, IOBuffer, QueueReport, QueueRing, QueueThreads, ServeFailure, ServeFailureKind,
    ServerLock, UVMUblkQueue, UVMUblkTarget, WriteGuard, WriteMethod, basic_params,
};

type OnLog = Box<dyn FnMut(&str)>;

thread_local! {
    static ON_LOG: RefCell<Option<OnLog>> = const { RefCell::new(None) };
}

/// Calls `on_log` with the message of each event of this thread. The
/// subscriber is the global one: a scoped one can miss an event whose callsite
/// another test registers at the same time.
pub(crate) fn on_log(on_log: impl FnMut(&str) + 'static) {
    static GLOBAL: Once = Once::new();
    GLOBAL.call_once(|| tracing::subscriber::set_global_default(Logs).unwrap());
    ON_LOG.set(Some(Box::new(on_log)));
}

/// What `recorded` said at each log of `message` on this thread.
fn at_log(message: &'static str, recorded: impl Fn() -> bool + 'static) -> mpsc::Receiver<bool> {
    let (seen, at) = mpsc::channel();
    on_log(move |logged| {
        if logged == message {
            seen.send(recorded()).unwrap();
        }
    });
    at
}

struct Logs;

impl Subscriber for Logs {
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _: &span::Attributes<'_>) -> span::Id {
        span::Id::from_u64(1)
    }

    fn record(&self, _: &span::Id, _: &span::Record<'_>) {}

    fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}

    fn event(&self, event: &Event<'_>) {
        struct Message(String);
        impl Visit for Message {
            fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
                if field.name() == "message" {
                    self.0 = format!("{value:?}");
                }
            }
        }
        let mut message = Message(String::new());
        event.record(&mut message);
        ON_LOG.with_borrow_mut(|on_log| {
            if let Some(on_log) = on_log {
                on_log(&message.0);
            }
        });
    }

    fn enter(&self, _: &span::Id) {}

    fn exit(&self, _: &span::Id) {}
}

/// Answers each command with the next number of the script, and panics when
/// there is none. Keeps the number that each command carries.
struct Script(RefCell<VecDeque<i32>>, mpsc::Sender<i32>);

impl sealed::Sealed for Script {}

impl QueueRing for Script {
    unsafe fn send_io_cmd(
        &self,
        _: u32,
        cmd: [u8; 16],
        done: Box<dyn FnOnce(std::io::Result<i32>) + Send>,
    ) {
        let result = i32::from_ne_bytes(cmd[4..8].try_into().unwrap());
        self.1.send(result).unwrap();
        let next = self.0.borrow_mut().pop_front();
        done(Ok(next.expect("no answer in the script")));
    }
}

/// Gives each request `answer`, and panics when there is none.
struct Target {
    lock: Option<&'static ServerLock>,
    answer: Option<i32>,
}

impl UVMUblkTarget for Target {
    const DEV_NAME: &'static str = "log-order";

    fn write_method(&self) -> WriteMethod {
        WriteMethod::SystemCall
    }

    fn write_guard(&self) -> WriteGuard {
        self.lock.map_or(WriteGuard::ReadOnly, WriteGuard::Lock)
    }

    fn ublk_dev_params(&self, info: &ublk_sys::ublksrv_ctrl_dev_info) -> ublk_sys::ublk_params {
        basic_params(8, info.max_io_buf_bytes, self.lock.is_none(), false)
    }

    async fn handle_io_request(
        &self,
        _: u16,
        _: u16,
        _: ublk_sys::ublksrv_io_desc,
        _: &mut IOBuffer,
    ) -> i32 {
        self.answer.expect("a panic of the target")
    }
}

/// A queue of one slot and 4096 bytes.
fn one_slot() -> ublk_sys::ublksrv_ctrl_dev_info {
    ublk_sys::ublksrv_ctrl_dev_info {
        nr_hw_queues: 1,
        queue_depth: 1,
        max_io_buf_bytes: 4096,
        ..Default::default()
    }
}

/// A plain file in the place of the char device, with one request of 8 sectors
/// and the operation `op` in its first descriptor.
fn descriptors(op: u32) -> std::fs::File {
    let mut file = tempfile::tempfile().unwrap();
    let mut bytes = vec![0; 4096];
    bytes[..4].copy_from_slice(&op.to_ne_bytes());
    bytes[4..8].copy_from_slice(&8u32.to_ne_bytes());
    file.write_all(&bytes).unwrap();
    file
}

/// Serves one slot on a scripted ring, with a report as a worker has it.
/// Returns the number of each command.
fn serve(
    op: u32,
    script: &[i32],
    target: Target,
    failures: watch::Sender<Option<ServeFailure>>,
) -> Vec<i32> {
    let file = descriptors(op);
    let (sent, commands) = mpsc::channel();
    let ring = Script(RefCell::new(script.iter().copied().collect()), sent);
    // SAFETY: the script gives the buffer to no kernel.
    let queue = unsafe { UVMUblkQueue::new(0, one_slot(), &file, ring) }.unwrap();
    let (done, _result) = oneshot::channel();
    let (report, _call) = QueueReport::new(0, failures, done, Duration::from_secs(10), None);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    runtime.block_on(report.run_slots(queue, DeviceTarget::from(Arc::new(target))));
    report.end(Err(crate::QueueWorkError::NoResult));
    commands.try_iter().collect()
}

fn lock() -> (tempfile::TempDir, &'static ServerLock) {
    use std::os::unix::fs::PermissionsExt;
    let only_ours = std::fs::Permissions::from_mode(0o700);
    let dir = tempfile::Builder::new()
        .permissions(only_ours)
        .tempdir()
        .unwrap();
    let written = dir.path().join("written");
    std::fs::File::create(&written).unwrap();
    let lock = taken(&written);
    (dir, lock)
}

#[test]
fn a_failure_is_stored_before_its_log() {
    let (failures, stored) = watch::channel(None);
    let seen = at_log("ublk queue failed", move || stored.borrow().is_some());
    let failure = ServeFailure {
        qid: 0,
        tag: None,
        kind: ServeFailureKind::Spawn,
        cause: String::new(),
    };
    publish(&failures, None, failure);
    assert_eq!(seen.try_iter().collect::<Vec<_>>(), [true]);
}

/// The kernel refuses a command for a plain file, so the fetch of the real ring
/// fails.
#[test]
fn a_failed_slot_is_told_before_its_log() {
    let (failures, stored) = watch::channel(None);
    let (seen, at_log) = mpsc::channel();
    let make = move || {
        on_log(move |message| {
            if message == "ublk queue slot failed" {
                seen.send(stored.borrow().is_some()).unwrap();
            }
        });
        Ring::new(64)
    };
    let dev_id = u32::MAX - 17;
    let info = ublk_sys::ublksrv_ctrl_dev_info {
        dev_id,
        ..one_slot()
    };
    let served = numbers().serve(dev_id).unwrap();
    let cdev = Arc::new(CharDev::new(descriptors(0), served));
    let (done, result) = oneshot::channel();
    let limit = Duration::from_secs(10);
    let (report, call) = QueueReport::new(0, failures, done, limit, None);
    let threads = QueueThreads {
        end_limit: limit,
        submit_limit: limit,
    };
    let target = DeviceTarget::from(Arc::new(Target {
        lock: None,
        answer: None,
    }));
    spawn_queue(threads, make, 0, info, cdev, target, report).unwrap();
    call.succeeded();
    let end = result.blocking_recv().unwrap().unwrap();
    assert_eq!(end.failed.len(), 1, "{end:?}");
    assert_eq!(at_log.try_iter().collect::<Vec<_>>(), [true]);
}

#[test]
fn a_panic_of_the_target_is_told_before_its_log() {
    let (failures, stored) = watch::channel(None);
    let seen = at_log(
        "the target panicked: the device fails each request",
        move || stored.borrow().is_some(),
    );
    let target = Target {
        lock: None,
        answer: None,
    };
    serve(
        ublk_sys::UBLK_IO_OP_READ,
        &[0, -libc::ENODEV],
        target,
        failures,
    );
    assert_eq!(seen.try_iter().collect::<Vec<_>>(), [true]);
}

#[test]
fn a_slot_job_that_panics_is_told_before_its_log() {
    let (failures, stored) = watch::channel(None);
    let seen = at_log("join slot_task failed", move || stored.borrow().is_some());
    let target = Target {
        lock: None,
        answer: None,
    };
    serve(ublk_sys::UBLK_IO_OP_READ, &[], target, failures);
    assert_eq!(seen.try_iter().collect::<Vec<_>>(), [true]);
}

#[test]
fn a_failed_write_is_recorded_before_its_log() {
    for (answer, message) in [
        (
            -libc::ENOSPC,
            "the target failed the request: answered with EIO",
        ),
        (
            512,
            "the target did another number of bytes: answered with EIO",
        ),
    ] {
        let (_dir, lock) = lock();
        let seen = at_log(message, move || lock.is_flush_failed());
        let target = Target {
            lock: Some(lock),
            answer: Some(answer),
        };
        let (failures, _stored) = watch::channel(None);
        serve(
            ublk_sys::UBLK_IO_OP_WRITE,
            &[0, -libc::ENODEV],
            target,
            failures,
        );
        assert_eq!(seen.try_iter().collect::<Vec<_>>(), [true], "{message}");
    }
}

/// A control: the number that the kernel gets did not change with the order of
/// the logs, so this passes with and without that change.
#[test]
fn control_the_committed_number_of_each_operation_and_result() {
    const EIO: i32 = -libc::EIO;
    const NOSPC: i32 = -libc::ENOSPC;
    const NOTSUP: i32 = -libc::EOPNOTSUPP;
    // The number of the target and the number committed, for a success, a
    // short count, an errno and "not supported".
    let data = [(4096, 4096), (512, EIO)];
    let passed = [(0, 0), (512, 512), (NOSPC, NOSPC), (NOTSUP, NOTSUP)];
    let cases = [
        (
            ublk_sys::UBLK_IO_OP_READ,
            [data[0], data[1], passed[2], passed[3]],
        ),
        (
            ublk_sys::UBLK_IO_OP_WRITE,
            [data[0], data[1], (NOSPC, EIO), (NOTSUP, EIO)],
        ),
        (
            ublk_sys::UBLK_IO_OP_FLUSH,
            [passed[0], passed[1], (NOSPC, EIO), (NOTSUP, EIO)],
        ),
        (ublk_sys::UBLK_IO_OP_DISCARD, passed),
        (ublk_sys::UBLK_IO_OP_WRITE_ZEROES, passed),
    ];
    for (op, results) in cases {
        for (answer, committed) in results {
            let (_dir, lock) = lock();
            let target = Target {
                lock: Some(lock),
                answer: Some(answer),
            };
            let (failures, _stored) = watch::channel(None);
            // The fetch gets the request, the commit gets the end.
            let commands = serve(op, &[0, -libc::ENODEV], target, failures);
            assert_eq!(commands.get(1), Some(&committed), "op {op}, {answer}");
        }
    }
}
