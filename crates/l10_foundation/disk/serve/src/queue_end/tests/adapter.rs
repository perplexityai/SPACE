//! The lifecycle of a [`ServingDevice`] that holds the real adapter of the
//! transport, `UVMUblkDev`. The kernel and the queue workers are stand-ins:
//! nothing here says anything about a real ublk device.

use std::num::NonZeroU64;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::sync::{Arc, Mutex};
use std::task::{Context, RawWaker, RawWakerVTable, Wake, Waker};
use std::thread;
use std::time::Duration;

use pplx_space_ublk_transport::test_support::{HeldWorkers, Reply, ScriptedCtrlPort};
use pplx_space_ublk_transport::{
    CtrlLimits, DevError, DevLimits, IOBuffer, QueueEnd, QueueError, QueueReport, QueueWorkError,
    ServeFailure, ServeFailureKind, SlotError, SlotTaskError, UVMUblkCtrlBuilder, UVMUblkDev,
    UVMUblkDevBuilder, UVMUblkTarget, WriteGuard, WriteMethod, basic_params, ublk_caps,
};
use pplx_space_ublk_uapi as ublk_sys;
use tempfile::NamedTempFile;
use tokio::time::timeout;
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Record};
use tracing::{Event, Id, Metadata, Subscriber};

use super::*;

const DEV_ID: u32 = 7;
const DEPTH: u16 = 4;
const SECTORS: u64 = 8;
const IO_BUF_BYTES: u32 = 4096;
const OWNER: NonZeroU64 = NonZeroU64::MIN;

/// A read-only target that is asked for nothing.
struct NoIoTarget;

impl UVMUblkTarget for NoIoTarget {
    const DEV_NAME: &'static str = "no-io";

    fn write_guard(&self) -> WriteGuard {
        WriteGuard::ReadOnly
    }

    fn write_method(&self) -> WriteMethod {
        WriteMethod::NoWrites
    }

    fn ublk_dev_params(&self, _info: &ublk_sys::ublksrv_ctrl_dev_info) -> ublk_sys::ublk_params {
        basic_params(SECTORS, IO_BUF_BYTES, true, false)
    }

    async fn handle_io_request(
        &self,
        _qid: u16,
        _tag: u16,
        _io_desc: ublk_sys::ublksrv_io_desc,
        _buf: &mut IOBuffer,
    ) -> i32 {
        -libc::EIO
    }
}

type Device = UVMUblkDev<NoIoTarget, Arc<ScriptedCtrlPort>, HeldWorkers>;
type Serving = ServingDevice<Device>;

/// A limit that nothing in these tests reaches.
const LONG: Duration = Duration::from_secs(10);
/// The limit of the tests that wait for one.
const SHORT: Duration = Duration::from_millis(200);

/// Runs this module's test `name` in a process of its own, with `queues`.
fn child(name: &str, queues: u16) -> (Option<i32>, String) {
    in_child_with(&format!("adapter::{name}"), &queues.to_string())
}

fn queues() -> Option<u16> {
    let queues = std::env::var(CHILD).ok()?.parse().ok()?;
    say_started();
    Some(queues)
}

/// The parent's part: the child of each number of queues ends with `code` and
/// says `line`.
fn assert_child(name: &str, code: i32, line: &str) {
    // At once, so that a test takes as long as one of them.
    thread::scope(|scope| {
        for queues in [1, 2, 4] {
            scope.spawn(move || {
                let (got, stderr) = child(name, queues);
                assert_eq!(got, Some(code), "{queues} queues: {stderr}");
                assert!(stderr.contains(line), "{queues} queues: {stderr}");
            });
        }
    });
}

/// As [`assert_child`] with 75, for an end whose line cannot be written. An end
/// for any other reason comes before stderr is held, and writes its line.
fn assert_child_without_a_line(name: &str) {
    thread::scope(|scope| {
        for queues in [1, 2, 4] {
            scope.spawn(move || {
                let (code, stderr) = child(name, queues);
                assert_eq!(code, Some(75), "{queues} queues: {stderr}");
                assert!(!stderr.contains(ENDED), "{queues} queues: {stderr}");
            });
        }
    });
}

/// The reply that writes the device info, with the state `state`.
fn info(queues: u16, state: u32) -> Reply {
    let mut bytes = Vec::new();
    let state = u16::try_from(state).expect("a small state");
    for field in [queues, DEPTH, state, 0] {
        bytes.extend(field.to_ne_bytes());
    }
    for field in [IO_BUF_BYTES, DEV_ID, 1, 0] {
        bytes.extend(field.to_ne_bytes());
    }
    for field in [ublk_caps::USER_RECOVERY_FLAGS, OWNER.get(), 0, 0, 0] {
        bytes.extend(field.to_ne_bytes());
    }
    Reply::writes(&bytes)
}

/// The reply to `GET_PARAMS`: the parameters of [`NoIoTarget`] up to the end of
/// their basic group.
fn params() -> Reply {
    let params = basic_params(SECTORS, IO_BUF_BYTES, true, false);
    let basic = params.basic;
    let mut bytes = Vec::new();
    for field in [params.len, params.types, basic.attrs] {
        bytes.extend(field.to_ne_bytes());
    }
    bytes.extend([
        basic.logical_bs_shift,
        basic.physical_bs_shift,
        basic.io_opt_shift,
        basic.io_min_shift,
    ]);
    for field in [basic.max_sectors, basic.chunk_sectors] {
        bytes.extend(field.to_ne_bytes());
    }
    bytes.extend(basic.dev_sectors.to_ne_bytes());
    Reply::writes(&bytes)
}

type Builder = UVMUblkDevBuilder<NoIoTarget, Arc<ScriptedCtrlPort>, HeldWorkers>;

/// A builder whose port gives `replies` and whose char device is `cdev`.
fn builder(
    cdev: &Path,
    queues: u16,
    replies: impl IntoIterator<Item = Reply>,
) -> (Builder, Arc<ScriptedCtrlPort>, HeldWorkers) {
    let port = Arc::new(ScriptedCtrlPort::new(replies));
    let workers = HeldWorkers::default();
    let ctrl = UVMUblkCtrlBuilder::new()
        .dev_id(DEV_ID)
        .owner_tag(OWNER)
        .nr_queues(queues)
        .depth(DEPTH)
        .with_port(Arc::clone(&port), CtrlLimits::new(LONG));
    let limits = DevLimits {
        queue_setup: LONG,
        cdev_open: Duration::from_secs(1),
    };
    let builder = UVMUblkDevBuilder::new(ctrl, workers.clone(), limits)
        .set_target(NoIoTarget)
        .open_in_place_of_cdev(cdev.to_path_buf());
    (builder, port, workers)
}

struct Built {
    device: Device,
    port: Arc<ScriptedCtrlPort>,
    workers: HeldWorkers,
    /// Stands for the char device, so it has to live as long as the device.
    _cdev: NamedTempFile,
}

/// An added device that was not started. `start` reads it, sends `SET_PARAMS`
/// and then `START_DEV`, which get the replies of `start`.
async fn added_with(queues: u16, start: Vec<Reply>) -> Built {
    let cdev = NamedTempFile::new().expect("a file");
    let dead = info(queues, ublk_sys::UBLK_S_DEV_DEAD);
    let replies = std::iter::once(dead).chain(start);
    let (builder, port, workers) = builder(cdev.path(), queues, replies);
    let device = builder.build().await.expect("add");
    Built {
        device,
        port,
        workers,
        _cdev: cdev,
    }
}

async fn new_device(queues: u16, start_dev: Reply) -> Built {
    let dead = info(queues, ublk_sys::UBLK_S_DEV_DEAD);
    added_with(queues, vec![dead, ok(), start_dev]).await
}

/// A device attached to by user recovery. `resume` reads it and sends
/// `END_USER_RECOVERY`, which get the replies of `resume`.
async fn recovered_with(queues: u16, resume: Vec<Reply>) -> Built {
    let cdev = NamedTempFile::new().expect("a file");
    let quiesced = || info(queues, ublk_sys::UBLK_S_DEV_QUIESCED);
    let recover = [quiesced(), params(), ok(), quiesced()];
    let (builder, port, workers) = builder(cdev.path(), queues, recover.into_iter().chain(resume));
    let device = builder.recover(LONG, OWNER).await.expect("recover");
    Built {
        device,
        port,
        workers,
        _cdev: cdev,
    }
}

async fn old_device(queues: u16, end_recovery: Reply) -> Built {
    let quiesced = info(queues, ublk_sys::UBLK_S_DEV_QUIESCED);
    recovered_with(queues, vec![quiesced, end_recovery]).await
}

/// The commands that the port gets from now on.
fn commands(port: &ScriptedCtrlPort) -> Arc<Mutex<Vec<u32>>> {
    let sent = Arc::new(Mutex::new(Vec::new()));
    let record = Arc::clone(&sent);
    port.on_submit(move |command| record.lock().expect("commands").push(command));
    sent
}

fn ok() -> Reply {
    Reply::completes(0)
}

type StartedDevice = (
    Serving,
    Arc<ScriptedCtrlPort>,
    Vec<QueueReport>,
    NamedTempFile,
);

async fn started(queues: u16) -> StartedDevice {
    let Built {
        device,
        port,
        workers,
        _cdev,
    } = new_device(queues, ok()).await;
    let (serving, started) = ServingDevice::start(device, LONG).await;
    assert!(started.user_recovery);
    let reports = workers.take();
    assert_eq!(reports.len(), usize::from(queues), "one report a queue");
    (serving, port, reports, _cdev)
}

fn clean() -> Result<QueueEnd, QueueWorkError> {
    Ok(QueueEnd {
        slots: 4,
        failed: Vec::new(),
        panicked: 0,
    })
}

fn end_all(reports: Vec<QueueReport>, how: fn() -> Result<QueueEnd, QueueWorkError>) {
    for report in reports {
        report.end(how());
    }
}

/// Ends the first queue on a thread of its own, as its worker does, and leaves
/// the others running.
fn end_first_on_its_thread(
    mut reports: Vec<QueueReport>,
    how: Result<QueueEnd, QueueWorkError>,
) -> Vec<QueueReport> {
    let first = reports.remove(0);
    thread::spawn(move || first.end(how))
        .join()
        .expect("the worker");
    reports
}

/// A subscriber whose caller never comes back from the event `.0`.
struct BlocksOn(&'static str);

struct Message(String);

impl Visit for Message {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            self.0 = format!("{value:?}");
        }
    }
}

impl Subscriber for BlocksOn {
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }

    fn record(&self, _: &Id, _: &Record<'_>) {}

    fn record_follows_from(&self, _: &Id, _: &Id) {}

    fn event(&self, event: &Event<'_>) {
        let mut message = Message(String::new());
        event.record(&mut message);
        if message.0 == self.0 {
            loop {
                thread::park();
            }
        }
    }

    fn enter(&self, _: &Id) {}

    fn exit(&self, _: &Id) {}
}

fn block_log(message: &'static str) {
    tracing::subscriber::set_global_default(BlocksOn(message)).expect("no subscriber yet");
}

/// The event that the transport logs when a queue that failed is looked at.
const LOOKED_AT: &str = "queue task failed";
/// The event that the transport logs before it tells a failure.
const TOLD: &str = "ublk queue failed";

fn end_with_success() -> ! {
    // SAFETY: `_exit` takes any status and does not return.
    unsafe { libc::_exit(0) }
}

// Success, and what is ready when.

/// The stop is asked first and the queues end after it, as when another
/// process stops the device.
async fn stop_and_end(serving: Serving, reports: Vec<QueueReport>) {
    let mut stop = std::pin::pin!(serving.stop());
    assert!(
        timeout(Duration::from_millis(20), stop.as_mut())
            .await
            .is_err(),
        "no queue has ended"
    );
    end_all(reports, clean);
    stop.await;
}

#[test]
fn a_started_device_stops_with_success_and_no_more_commands() {
    let Some(queues) = queues() else {
        return assert_child(
            "a_started_device_stops_with_success_and_no_more_commands",
            0,
            "",
        );
    };
    run(async {
        let (serving, port, reports, _cdev) = started(queues).await;
        let after = commands(&port);
        stop_and_end(serving, reports).await;
        // No stop and no delete of the device, also from its drop.
        assert_eq!(*after.lock().expect("commands"), Vec::<u32>::new());
    });
}

#[test]
fn a_recovered_device_stops_with_success_and_no_more_commands() {
    let Some(queues) = queues() else {
        return assert_child(
            "a_recovered_device_stops_with_success_and_no_more_commands",
            0,
            "",
        );
    };
    run(async {
        let Built {
            device,
            port,
            workers,
            _cdev,
        } = old_device(queues, ok()).await;
        let sent = commands(&port);
        let serving = ServingDevice::resume(device, LONG).await;
        let resumed = [
            ublk_sys::UBLK_U_CMD_GET_DEV_INFO,
            ublk_sys::UBLK_U_CMD_END_USER_RECOVERY,
        ];
        assert_eq!(*sent.lock().expect("commands"), resumed);
        stop_and_end(serving, workers.take()).await;
        assert_eq!(*sent.lock().expect("commands"), resumed);
    });
}

#[test]
fn start_is_not_ready_before_start_dev_completes() {
    let Some(queues) = queues() else {
        return assert_child("start_is_not_ready_before_start_dev_completes", 0, "");
    };
    run(async {
        let new = new_device(queues, ok().later()).await;
        let sent = commands(&new.port);
        let mut start = std::pin::pin!(ServingDevice::start(new.device, LONG));
        assert!(timeout(SHORT, start.as_mut()).await.is_err(), "not ready");
        assert_eq!(
            sent.lock().expect("commands").last(),
            Some(&ublk_sys::UBLK_U_CMD_START_DEV)
        );
        new.port.complete();
        let (serving, started) = start.await;
        assert!(started.user_recovery);
        let reports = new.workers.take();
        stop_and_end(serving, reports).await;
        end_with_success();
    });
}

#[test]
fn resume_is_not_ready_before_end_user_recovery_completes() {
    let Some(queues) = queues() else {
        return assert_child(
            "resume_is_not_ready_before_end_user_recovery_completes",
            0,
            "",
        );
    };
    run(async {
        let old = old_device(queues, ok().later()).await;
        let mut resume = std::pin::pin!(ServingDevice::resume(old.device, LONG));
        assert!(timeout(SHORT, resume.as_mut()).await.is_err(), "not ready");
        old.port.complete();
        let serving = resume.await;
        stop_and_end(serving, old.workers.take()).await;
        end_with_success();
    });
}

// Failures, delays and drops.

#[test]
fn a_start_dev_that_fails_ends_the_process() {
    let Some(queues) = queues() else {
        return assert_child(
            "a_start_dev_that_fails_ends_the_process",
            75,
            "after Start:",
        );
    };
    run(async {
        let new = new_device(queues, Reply::completes(-libc::EIO)).await;
        let _serving = ServingDevice::start(new.device, LONG).await;
        end_with_success();
    });
}

#[test]
fn an_end_of_recovery_that_fails_ends_the_process() {
    let Some(queues) = queues() else {
        return assert_child(
            "an_end_of_recovery_that_fails_ends_the_process",
            75,
            "after Recover:",
        );
    };
    run(async {
        let old = old_device(queues, Reply::completes(-libc::EIO)).await;
        let _serving = ServingDevice::resume(old.device, LONG).await;
        end_with_success();
    });
}

#[test]
fn a_read_of_the_device_that_fails_at_the_start_ends_the_process() {
    let Some(queues) = queues() else {
        return assert_child(
            "a_read_of_the_device_that_fails_at_the_start_ends_the_process",
            75,
            "after Start:",
        );
    };
    run(async {
        let new = added_with(queues, vec![Reply::completes(-libc::EIO)]).await;
        let _serving = ServingDevice::start(new.device, LONG).await;
        end_with_success();
    });
}

#[test]
fn parameters_that_are_refused_end_the_process() {
    let Some(queues) = queues() else {
        return assert_child(
            "parameters_that_are_refused_end_the_process",
            75,
            "after Start:",
        );
    };
    run(async {
        let dead = info(queues, ublk_sys::UBLK_S_DEV_DEAD);
        let new = added_with(queues, vec![dead, Reply::completes(-libc::EINVAL)]).await;
        let _serving = ServingDevice::start(new.device, LONG).await;
        end_with_success();
    });
}

#[test]
fn a_read_of_the_device_that_fails_at_the_resume_ends_the_process() {
    let Some(queues) = queues() else {
        return assert_child(
            "a_read_of_the_device_that_fails_at_the_resume_ends_the_process",
            75,
            "after Recover:",
        );
    };
    run(async {
        let old = recovered_with(queues, vec![Reply::completes(-libc::EIO)]).await;
        let _serving = ServingDevice::resume(old.device, LONG).await;
        end_with_success();
    });
}

#[test]
fn a_start_dev_with_no_end_ends_the_process_at_the_limit() {
    let Some(queues) = queues() else {
        return assert_child(
            "a_start_dev_with_no_end_ends_the_process_at_the_limit",
            75,
            "after Start: the limit passed",
        );
    };
    run(async {
        let new = new_device(queues, ok().later()).await;
        let _serving = ServingDevice::start(new.device, SHORT).await;
        end_with_success();
    });
}

#[test]
fn an_end_of_recovery_with_no_end_ends_the_process_at_the_limit() {
    let Some(queues) = queues() else {
        return assert_child(
            "an_end_of_recovery_with_no_end_ends_the_process_at_the_limit",
            75,
            "after Recover: the limit passed",
        );
    };
    run(async {
        let old = old_device(queues, ok().later()).await;
        let _serving = ServingDevice::resume(old.device, SHORT).await;
        end_with_success();
    });
}

#[test]
fn a_dropped_start_of_the_adapter_ends_the_process() {
    let Some(queues) = queues() else {
        return assert_child(
            "a_dropped_start_of_the_adapter_ends_the_process",
            75,
            "was dropped",
        );
    };
    run(async {
        let new = new_device(queues, ok().later()).await;
        let dropped = timeout(SHORT, ServingDevice::start(new.device, LONG)).await;
        assert!(dropped.is_err(), "the start has no end");
        end_with_success();
    });
}

#[test]
fn a_dropped_resume_of_the_adapter_ends_the_process() {
    let Some(queues) = queues() else {
        return assert_child(
            "a_dropped_resume_of_the_adapter_ends_the_process",
            75,
            "was dropped",
        );
    };
    run(async {
        let old = old_device(queues, ok().later()).await;
        let dropped = timeout(SHORT, ServingDevice::resume(old.device, LONG)).await;
        assert!(dropped.is_err(), "the resume has no end");
        end_with_success();
    });
}

/// Ends the first queue while `START_DEV` is in the port.
fn end_at_the_command(new: &Built, command: u32, how: fn() -> Result<QueueEnd, QueueWorkError>) {
    let workers = new.workers.clone();
    let kept = std::sync::Mutex::new(Vec::new());
    new.port.on_submit(move |sent| {
        if sent == command {
            *kept.lock().expect("reports") = end_first_on_its_thread(workers.take(), how());
        }
    });
}

#[test]
fn a_queue_that_fails_while_the_device_starts_ends_the_process() {
    let Some(queues) = queues() else {
        return assert_child(
            "a_queue_that_fails_while_the_device_starts_ends_the_process",
            75,
            "a queue failed: ServeFailure { qid: 0, tag: None, kind: WorkerLost",
        );
    };
    run(async {
        let new = new_device(queues, ok()).await;
        end_at_the_command(&new, ublk_sys::UBLK_U_CMD_START_DEV, || {
            Err(QueueWorkError::NoResult)
        });
        let _serving = ServingDevice::start(new.device, LONG).await;
        end_with_success();
    });
}

/// Serves a started device after `event` has happened to its queues.
fn serve_after(queues: u16, event: fn(Vec<QueueReport>) -> Vec<QueueReport>) {
    run(async {
        let (mut serving, _port, reports, _cdev) = started(queues).await;
        let _running = event(reports);
        serve(&mut serving).await;
    });
}

#[test]
fn a_queue_that_fails_while_serving_ends_the_process() {
    let Some(queues) = queues() else {
        return assert_child(
            "a_queue_that_fails_while_serving_ends_the_process",
            75,
            "a queue failed",
        );
    };
    serve_after(queues, |reports| {
        end_first_on_its_thread(reports, Err(QueueWorkError::NoResult))
    });
}

#[test]
fn a_queue_that_ends_while_serving_ends_the_process() {
    let Some(queues) = queues() else {
        return assert_child(
            "a_queue_that_ends_while_serving_ends_the_process",
            75,
            "queue 0 ended",
        );
    };
    serve_after(queues, |reports| end_first_on_its_thread(reports, clean()));
}

#[test]
fn a_worker_that_is_lost_while_serving_ends_the_process() {
    let Some(queues) = queues() else {
        return assert_child(
            "a_worker_that_is_lost_while_serving_ends_the_process",
            75,
            "a queue failed: Some(ServeFailure { qid: 0, tag: None, kind: WorkerLost",
        );
    };
    serve_after(queues, |mut reports| {
        drop(reports.remove(0));
        reports
    });
}

#[test]
fn queues_that_fail_at_once_end_the_process() {
    let Some(queues) = queues() else {
        // Any of the queues can be the one that is told.
        return assert_child(
            "queues_that_fail_at_once_end_the_process",
            75,
            "a queue failed: Some(ServeFailure { qid: ",
        );
    };
    serve_after(queues, |reports| {
        let barrier = Arc::new(std::sync::Barrier::new(reports.len()));
        let workers: Vec<_> = reports
            .into_iter()
            .map(|report| {
                let barrier = Arc::clone(&barrier);
                thread::spawn(move || {
                    barrier.wait();
                    report.end(Err(QueueWorkError::NoResult));
                })
            })
            .collect();
        for worker in workers {
            worker.join().expect("the worker");
        }
        Vec::new()
    });
}

#[test]
fn a_queue_that_failed_before_the_stop_ends_the_process() {
    let Some(queues) = queues() else {
        return assert_child(
            "a_queue_that_failed_before_the_stop_ends_the_process",
            75,
            "a queue failed",
        );
    };
    run(async {
        let (serving, _port, reports, _cdev) = started(queues).await;
        let _running = end_first_on_its_thread(reports, Err(QueueWorkError::NoResult));
        let _device = serving.into_stopping().await;
        end_with_success();
    });
}

/// The queues end as `how` while the stop waits.
fn end_during_the_stop(queues: u16, how: fn() -> Result<QueueEnd, QueueWorkError>) {
    run(async {
        let (serving, _port, reports, _cdev) = started(queues).await;
        let mut stop = std::pin::pin!(serving.stop());
        assert!(
            timeout(Duration::from_millis(20), stop.as_mut())
                .await
                .is_err()
        );
        end_all(reports, how);
        stop.await;
        end_with_success();
    });
}

#[test]
fn an_uncreated_queue_during_the_stop_ends_the_process() {
    let Some(queues) = queues() else {
        return assert_child(
            "an_uncreated_queue_during_the_stop_ends_the_process",
            75,
            "after Stop:",
        );
    };
    end_during_the_stop(queues, || {
        Err(QueueWorkError::Queue(QueueError::NoPageSize))
    });
}

#[test]
fn a_worker_with_no_result_during_the_stop_ends_the_process() {
    let Some(queues) = queues() else {
        return assert_child(
            "a_worker_with_no_result_during_the_stop_ends_the_process",
            75,
            "after Stop:",
        );
    };
    end_during_the_stop(queues, || Err(QueueWorkError::NoResult));
}

#[test]
fn an_end_that_is_not_known_during_the_stop_ends_the_process() {
    let Some(queues) = queues() else {
        return assert_child(
            "an_end_that_is_not_known_during_the_stop_ends_the_process",
            75,
            "after Stop:",
        );
    };
    end_during_the_stop(queues, || Err(QueueWorkError::EndNotKnown));
}

#[test]
fn a_panic_of_a_queue_during_the_stop_ends_the_process() {
    let Some(queues) = queues() else {
        return assert_child(
            "a_panic_of_a_queue_during_the_stop_ends_the_process",
            75,
            "after Stop:",
        );
    };
    end_during_the_stop(queues, || {
        Ok(QueueEnd {
            slots: 4,
            failed: Vec::new(),
            panicked: 1,
        })
    });
}

#[test]
fn a_slot_that_is_lost_during_the_stop_ends_the_process() {
    let Some(queues) = queues() else {
        return assert_child(
            "a_slot_that_is_lost_during_the_stop_ends_the_process",
            75,
            "after Stop:",
        );
    };
    end_during_the_stop(queues, || {
        Ok(QueueEnd {
            slots: 4,
            failed: vec![(
                0,
                SlotTaskError::Slot {
                    tag: 0,
                    source: SlotError::BufferTooShort { len: 0, need: 1 },
                },
            )],
            panicked: 0,
        })
    });
}

#[test]
fn queues_that_end_after_the_limit_of_the_stop_are_not_a_stop() {
    let Some(queues) = queues() else {
        return assert_child(
            "queues_that_end_after_the_limit_of_the_stop_are_not_a_stop",
            75,
            "had no end",
        );
    };
    run(async {
        let (serving, _port, reports, _cdev) = started(queues).await;
        thread::spawn(move || {
            thread::sleep(SHORT * 3);
            end_all(reports, clean);
        });
        serving.stop_within(SHORT).await;
        end_with_success();
    });
}

#[test]
fn a_dropped_stop_of_the_adapter_ends_the_process() {
    let Some(queues) = queues() else {
        return assert_child(
            "a_dropped_stop_of_the_adapter_ends_the_process",
            75,
            "the stop was dropped before its end",
        );
    };
    run(async {
        let (serving, _port, _reports, _cdev) = started(queues).await;
        let dropped = timeout(Duration::from_millis(20), serving.stop()).await;
        assert!(dropped.is_err(), "no queue has ended");
        end_with_success();
    });
}

// A failure that the wait of the transport does not read.

type Hook = Box<dyn FnOnce() + Send>;

/// How often a waker was cloned, and what runs at the second time.
struct AtSecondClone(AtomicUsize, Mutex<Option<Hook>>);

/// A waker that wakes nothing and runs `hook` while it is cloned for the second
/// time. In a poll of a stop that was polled before, the transport clones it
/// first to look for a failure and then to wait for the end of the first queue.
fn waker_that_runs(hook: Hook) -> Waker {
    fn clone(data: *const ()) -> RawWaker {
        // SAFETY: `data` is the leaked `AtSecondClone` below.
        let at = unsafe { &*data.cast::<AtSecondClone>() };
        if at.0.fetch_add(1, Ordering::SeqCst) == 1 {
            let hook = at.1.lock().expect("hook").take().expect("run once");
            hook();
        }
        RawWaker::new(data, &VTABLE)
    }
    fn ignore(_: *const ()) {}
    static VTABLE: RawWakerVTable = RawWakerVTable::new(clone, ignore, ignore, ignore);
    let at: &'static AtSecondClone = Box::leak(Box::new(AtSecondClone(
        AtomicUsize::new(0),
        Mutex::new(Some(hook)),
    )));
    let data = std::ptr::from_ref(at).cast::<()>();
    // SAFETY: the data lives for ever, can be shared between threads, and no
    // function of the table frees it.
    unsafe { Waker::from_raw(RawWaker::new(data, &VTABLE)) }
}

/// The transport looks for a failure and then at the ends. The queues fail
/// between the two looks, so its wait gives every end and the failure is still
/// unread. The reason is that failure, not what the first queue ended with.
#[test]
fn a_failure_told_during_the_stop_is_the_reason() {
    let Some(queues) = queues() else {
        return thread::scope(|scope| {
            for queues in [1_u16, 2, 4] {
                scope.spawn(move || {
                    let name = "a_failure_told_during_the_stop_is_the_reason";
                    let (code, stderr) = child(name, queues);
                    assert_eq!(code, Some(75), "{queues} queues: {stderr}");
                    let told = DevError::ServeFailed(ServeFailure {
                        qid: queues - 1,
                        tag: None,
                        kind: ServeFailureKind::WorkerLost,
                        cause: QueueWorkError::NoResult.to_string(),
                    });
                    let line = format!("after Stop: {told}");
                    assert!(stderr.contains(&line), "{queues} queues: {stderr}");
                });
            }
        });
    };
    run(async {
        let (serving, _port, mut reports, _cdev) = started(queues).await;
        let mut stop = std::pin::pin!(serving.stop());
        let first =
            poll_fn(|_| Poll::Ready(stop.as_mut().poll(&mut Context::from_waker(Waker::noop()))))
                .await;
        assert!(first.is_pending(), "no queue has ended");
        let waker = waker_that_runs(Box::new(move || {
            // The last queue fails first, so it is the one that is told.
            let last = reports.pop().expect("a queue");
            last.end(Err(QueueWorkError::NoResult));
            if !reports.is_empty() {
                reports.remove(0).end(Err(QueueWorkError::EndNotKnown));
            }
            end_all(reports, clean);
        }));
        let _ =
            poll_fn(|_| Poll::Ready(stop.as_mut().poll(&mut Context::from_waker(&waker)))).await;
        end_with_success();
    });
}

// A log that blocks its caller.

/// One queue has ended with `EndNotKnown` and nobody has looked at it yet.
async fn ended_and_not_looked_at(queues: u16) -> (Serving, Vec<QueueReport>, NamedTempFile) {
    let (serving, _port, reports, cdev) = started(queues).await;
    let running = end_first_on_its_thread(reports, Err(QueueWorkError::EndNotKnown));
    block_log(LOOKED_AT);
    (serving, running, cdev)
}

/// The first finding of the review: the look at the queues logs, and can block.
#[test]
fn a_stop_whose_look_at_the_queues_blocks_ends_at_the_limit() {
    let Some(queues) = queues() else {
        return assert_child(
            "a_stop_whose_look_at_the_queues_blocks_ends_at_the_limit",
            75,
            "had no end",
        );
    };
    run(async {
        let (serving, _running, _cdev) = ended_and_not_looked_at(queues).await;
        serving.stop_within(SHORT).await;
        end_with_success();
    });
}

#[test]
fn a_start_whose_log_blocks_ends_at_the_limit() {
    let Some(queues) = queues() else {
        return assert_child(
            "a_start_whose_log_blocks_ends_at_the_limit",
            75,
            "had no end",
        );
    };
    run(async {
        // The command stays in the port, so the transport looks at the queue
        // that failed.
        let new = new_device(queues, ok().later()).await;
        end_at_the_command(&new, ublk_sys::UBLK_U_CMD_START_DEV, || {
            Err(QueueWorkError::NoResult)
        });
        block_log(LOOKED_AT);
        let _serving = ServingDevice::start(new.device, SHORT).await;
        end_with_success();
    });
}

#[test]
fn a_resume_whose_log_blocks_ends_at_the_limit() {
    let Some(queues) = queues() else {
        return assert_child(
            "a_resume_whose_log_blocks_ends_at_the_limit",
            75,
            "had no end",
        );
    };
    run(async {
        // The command stays in the port, so the transport looks at the queue
        // that failed.
        let old = old_device(queues, ok().later()).await;
        end_at_the_command(&old, ublk_sys::UBLK_U_CMD_END_USER_RECOVERY, || {
            Err(QueueWorkError::NoResult)
        });
        block_log(LOOKED_AT);
        let _serving = ServingDevice::resume(old.device, SHORT).await;
        end_with_success();
    });
}

/// The transport logs a failure before it tells it, on the thread of the
/// queue. Only the limit of the stop then ends the process.
#[test]
fn a_stop_with_a_queue_whose_log_blocks_ends_at_the_limit() {
    let Some(queues) = queues() else {
        return assert_child(
            "a_stop_with_a_queue_whose_log_blocks_ends_at_the_limit",
            75,
            "had no end",
        );
    };
    run(async {
        let (serving, _port, mut reports, _cdev) = started(queues).await;
        block_log(TOLD);
        let first = reports.remove(0);
        thread::spawn(move || first.end(Err(QueueWorkError::NoResult)));
        serving.stop_within(SHORT).await;
        end_with_success();
    });
}

// A panic whose line is still being written.

#[test]
fn a_start_of_the_adapter_does_not_return_while_a_panic_is_reported() {
    let Some(queues) = queues() else {
        return assert_child_without_a_line(
            "a_start_of_the_adapter_does_not_return_while_a_panic_is_reported",
        );
    };
    run(async {
        let new = new_device(queues, ok()).await;
        new.port.on_submit(|sent| {
            if sent == ublk_sys::UBLK_U_CMD_START_DEV {
                panic_and_hold_its_report();
            }
        });
        let _serving = ServingDevice::start(new.device, LONG).await;
        end_with_success();
    });
}

#[test]
fn a_resume_of_the_adapter_does_not_return_while_a_panic_is_reported() {
    let Some(queues) = queues() else {
        return assert_child_without_a_line(
            "a_resume_of_the_adapter_does_not_return_while_a_panic_is_reported",
        );
    };
    run(async {
        let old = old_device(queues, ok()).await;
        old.port.on_submit(|sent| {
            if sent == ublk_sys::UBLK_U_CMD_END_USER_RECOVERY {
                panic_and_hold_its_report();
            }
        });
        let _serving = ServingDevice::resume(old.device, LONG).await;
        end_with_success();
    });
}

#[test]
fn a_hand_over_of_the_adapter_does_not_return_while_a_panic_is_reported() {
    let Some(queues) = queues() else {
        return assert_child_without_a_line(
            "a_hand_over_of_the_adapter_does_not_return_while_a_panic_is_reported",
        );
    };
    run(async {
        let (serving, _port, _reports, _cdev) = started(queues).await;
        panic_and_hold_its_report();
        let _device = serving.into_stopping().await;
        end_with_success();
    });
}

#[test]
fn a_stop_of_the_adapter_does_not_return_while_a_panic_is_reported() {
    let Some(queues) = queues() else {
        return assert_child_without_a_line(
            "a_stop_of_the_adapter_does_not_return_while_a_panic_is_reported",
        );
    };
    run(async {
        let (serving, _port, reports, _cdev) = started(queues).await;
        let mut stop = std::pin::pin!(serving.stop());
        assert!(
            timeout(Duration::from_millis(20), stop.as_mut())
                .await
                .is_err()
        );
        panic_and_hold_its_report();
        end_all(reports, clean);
        stop.await;
        end_with_success();
    });
}

// A drop at any wait.

const SWEEP: &str = "a_call_dropped_at_any_wait_ends_the_process";
/// Written by a child just before it drops a call that has not returned.
const NOT_RETURNED: &str = "the call is dropped before it returned";
/// Written by a child whose call returned, before the number of the poll.
const RETURNED: &str = "the call returned at poll ";

struct Woken(AtomicBool);

impl Wake for Woken {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// Polls `call` at most `polls` times and drops it. `event` gives the one thing
/// that the call waits for, before each poll after the first.
fn poll_then_drop<F: Future>(call: F, polls: usize, mut event: impl FnMut()) -> Option<F::Output> {
    let woken = Arc::new(Woken(AtomicBool::new(false)));
    let waker = Waker::from(Arc::clone(&woken));
    let mut cx = Context::from_waker(&waker);
    let mut call = std::pin::pin!(call);
    for poll in 1..=polls {
        if poll > 1 {
            event();
            assert!(woken.0.swap(false, Ordering::SeqCst), "not woken");
        }
        if let Poll::Ready(output) = call.as_mut().poll(&mut cx) {
            writeln!(std::io::stderr(), "{RETURNED}{poll}").expect("say it");
            return Some(output);
        }
    }
    writeln!(std::io::stderr(), "{NOT_RETURNED}").expect("say it");
    None
}

/// The child's part: `call` with `queues`, dropped after `polls` polls. With
/// `stop`, the device of a call that returned is stopped to the end and not
/// just dropped.
fn drop_after(call: &str, queues: u16, polls: usize, stop: bool) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("runtime");
    // The calls are polled by hand, for their limits to have a timer.
    let _context = runtime.enter();
    let finish = |serving: Serving, workers: &HeldWorkers| {
        if stop {
            runtime.block_on(stop_and_end(serving, workers.take()));
        }
    };
    match call {
        "start" => {
            let dead = info(queues, ublk_sys::UBLK_S_DEV_DEAD);
            let replies = vec![dead.later(), ok().later(), ok().later()];
            let new = runtime.block_on(added_with(queues, replies));
            let sent = commands(&new.port);
            let start = ServingDevice::start(new.device, LONG);
            match poll_then_drop(start, polls, || drop(new.port.complete())) {
                Some((serving, _)) => finish(serving, &new.workers),
                // A start that was never polled has started nothing.
                None if polls == 0 => assert_eq!(*sent.lock().expect("commands"), []),
                None => {}
            }
        }
        "resume" => {
            let quiesced = info(queues, ublk_sys::UBLK_S_DEV_QUIESCED);
            let replies = vec![quiesced.later(), ok().later()];
            let old = runtime.block_on(recovered_with(queues, replies));
            let sent = commands(&old.port);
            let resume = ServingDevice::resume(old.device, LONG);
            match poll_then_drop(resume, polls, || drop(old.port.complete())) {
                Some(serving) => finish(serving, &old.workers),
                None if polls == 0 => assert_eq!(*sent.lock().expect("commands"), []),
                None => {}
            }
        }
        // Only `stop` calls it, and never leaves it unpolled. It never waits.
        "into_stopping" => {
            let (serving, _port, _reports, _cdev) = runtime.block_on(started(queues));
            drop(poll_then_drop(serving.into_stopping(), polls, || {}));
        }
        "stop" => {
            let (serving, _port, mut reports, _cdev) = runtime.block_on(started(queues));
            poll_then_drop(serving.stop(), polls, || {
                reports = end_first_on_its_thread(std::mem::take(&mut reports), clean());
            });
        }
        other => panic!("no call {other}"),
    }
}

/// Runs the child of `call` with `queues`, dropped after `polls` polls.
fn dropped_child(call: &str, queues: u16, polls: usize, then: &str) -> (Option<i32>, String) {
    in_child_with(
        &format!("adapter::{SWEEP}"),
        &format!("{call} {queues} {polls} {then}"),
    )
}

/// The parent's part for one call: the child of each number of polls, from
/// none to one more than the call takes to return. Gives a line for each child
/// that did not end as it has to.
fn sweep(call: &str, queues: u16) -> Vec<String> {
    let at = |polls: usize, then: &str| dropped_child(call, queues, polls, then);
    let (_, measured) = at(usize::MAX, "drop");
    let takes: usize = measured
        .lines()
        .find_map(|line| line.strip_prefix(RETURNED))
        .and_then(|polls| polls.parse().ok())
        .unwrap_or_else(|| panic!("{call}, {queues} queues, did not return: {measured}"));
    // The first poll, and one for each thing that the call waits for.
    let waits = match call {
        "start" => 3,
        "resume" => 2,
        _ => usize::from(queues),
    };
    assert!(takes >= 2, "{call} never waited");
    assert_eq!(takes, waits + 1, "{call}, {queues} queues");
    eprintln!("{call}, {queues} queues: returns at poll {takes}");
    let starts = call != "stop";
    let check = |polls: usize, then: &str| {
        let returned = polls >= takes;
        let why = match call {
            // Only a stop that ran to its end leaves the process free to go.
            _ if returned && (then == "stop" || !starts) => None,
            // A start that was never polled has started nothing.
            _ if starts && polls == 0 => None,
            _ if starts && !returned => Some("the start of the queues was dropped before its end"),
            _ if !starts && polls > 0 => Some("the stop was dropped before its end"),
            _ => Some("the serving device was dropped with no stop asked"),
        };
        let code = if why.is_some() { 75 } else { 0 };
        let want: Vec<String> = why.iter().map(|why| format!("{ENDED}: {why}")).collect();
        let (got, stderr) = at(polls, then);
        let lines: Vec<&str> = stderr.lines().filter(|l| l.starts_with(ENDED)).collect();
        let marker = if returned { RETURNED } else { NOT_RETURNED };
        // A child that ends inside a poll or a drop has written its marker.
        let ran = stderr.contains(STARTED) && stderr.contains(marker);
        (!ran || got != Some(code) || lines != want).then(|| {
            format!(
                "{call}, {queues} queues, N={polls}, then {then}: exit {got:?} {lines:?}, \
                 want exit {code} {want:?}, marker seen: {ran}"
            )
        })
    };
    thread::scope(|scope| {
        let check = &check;
        let mut cases = Vec::new();
        for polls in 0..=takes + 1 {
            cases.push(scope.spawn(move || check(polls, "drop")));
            // The control: after the return, a whole stop ends with success.
            if starts && polls >= takes {
                cases.push(scope.spawn(move || check(polls, "stop")));
            }
        }
        cases
            .into_iter()
            .filter_map(|case| case.join().expect("a case"))
            .collect()
    })
}

#[test]
fn a_call_dropped_at_any_wait_ends_the_process() {
    if let Ok(case) = std::env::var(CHILD) {
        say_started();
        let mut words = case.split(' ');
        let mut word = || words.next().expect("a word of the case");
        let call = word();
        let queues = word().parse().expect("queues");
        let polls = word().parse().expect("polls");
        return drop_after(call, queues, polls, word() == "stop");
    }
    let failed: Vec<String> = thread::scope(|scope| {
        let mut sweeps = Vec::new();
        for call in ["start", "resume", "stop"] {
            for queues in [1, 2, 4] {
                sweeps.push(scope.spawn(move || sweep(call, queues)));
            }
        }
        sweeps
            .into_iter()
            .flat_map(|sweep| sweep.join().expect("a sweep"))
            .collect()
    });
    assert!(failed.is_empty(), "\n{}", failed.join("\n"));
    // The part of `stop` that takes the device back, dropped unpolled.
    for queues in [1, 2, 4] {
        let (code, stderr) = dropped_child("into_stopping", queues, 0, "drop");
        let lines: Vec<&str> = stderr.lines().filter(|l| l.starts_with(ENDED)).collect();
        let why = format!("{ENDED}: the serving device was dropped with no stop asked");
        assert_eq!((code, lines), (Some(75), vec![why.as_str()]), "{stderr}");
        let ran = stderr.contains(STARTED) && stderr.contains(NOT_RETURNED);
        assert!(ran, "{queues} queues: {stderr}");
    }
}
