use std::future::poll_fn;
use std::io::{Read as _, Write as _};
use std::pin::Pin;
use std::process::{Command, Stdio};
use std::task::Poll;
use std::time::{Duration, Instant};

use tokio::sync::oneshot;
use tokio::task::coop;

use pplx_space_ublk_transport::{CtrlError, CtrlOp, DevError, ServeFailure, ServeFailureKind};

use super::{
    AwaitStop, DeviceCall, EndedQueue, QueueEnds, STOP_LIMIT, ServingDevice,
    end_process_if_device_stands, exit_on_panic, wait_within,
};

const CHILD: &str = "DISK_SERVE_CHILD";

/// Two queues, each ended by a send and given once.
struct TwoQueues([Option<oneshot::Receiver<&'static str>>; 2]);

fn two_queues() -> (TwoQueues, [oneshot::Sender<&'static str>; 2]) {
    let (first, first_end) = oneshot::channel();
    let (second, second_end) = oneshot::channel();
    (
        TwoQueues([Some(first_end), Some(second_end)]),
        [first, second],
    )
}

impl QueueEnds for TwoQueues {
    async fn next_queue_end(&mut self) -> Option<EndedQueue> {
        poll_fn(|cx| {
            for (qid, queue) in (0u16..).zip(&mut self.0) {
                let Some(end) = queue else { continue };
                if let Poll::Ready(how) = Pin::new(end).poll(cx) {
                    *queue = None;
                    return Poll::Ready(Some(EndedQueue {
                        qid,
                        how: how.unwrap_or("no result").to_owned(),
                    }));
                }
            }
            if self.0.iter().all(Option::is_none) {
                Poll::Ready(None)
            } else {
                Poll::Pending
            }
        })
        .await
    }
}

/// Runs the test `name` again, alone, in a process of its own, and gives the
/// exit code of that process and what it wrote to stderr.
fn in_child(name: &str) -> (Option<i32>, String) {
    in_child_with(name, "1")
}

fn in_child_with(name: &str, value: &str) -> (Option<i32>, String) {
    let mut child = Command::new(std::env::current_exe().expect("test binary"))
        .args(["--exact", &format!("queue_end::tests::{name}")])
        .arg("--nocapture")
        .env(CHILD, value)
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("start the child");
    let limit = Instant::now() + Duration::from_secs(30);
    let status = loop {
        if let Some(status) = child.try_wait().expect("wait for the child") {
            break status;
        }
        if Instant::now() > limit {
            child.kill().expect("stop the child");
            panic!("the child did not end");
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    let mut stderr = String::new();
    child
        .stderr
        .take()
        .expect("piped")
        .read_to_string(&mut stderr)
        .expect("read stderr");
    (status.code(), stderr)
}

fn is_child() -> bool {
    std::env::var_os(CHILD).is_some()
}

fn run<F: Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("runtime")
        .block_on(future)
}

/// Long enough for an exit to happen, so that a missing exit ends the child
/// with a pass instead of a hang.
async fn serve<Q: QueueEnds>(device: &mut ServingDevice<Q>) {
    let waited = tokio::time::timeout(
        Duration::from_secs(2),
        device.end_process_on_first_queue_end(),
    )
    .await;
    assert!(waited.is_err(), "the wait does not return");
}

fn assert_ended_for(name: &str, queue: &str) {
    let (code, stderr) = in_child(name);
    assert_eq!(code, Some(75), "{stderr}");
    assert!(stderr.contains(queue), "{stderr}");
}

extern "C" fn exit_handler() {
    // SAFETY: `_exit` takes any status and does not return.
    unsafe { libc::_exit(3) }
}

#[test]
fn an_ended_queue_ends_the_process_without_exit_handlers() {
    if !is_child() {
        return assert_ended_for(
            "an_ended_queue_ends_the_process_without_exit_handlers",
            "queue 1 ",
        );
    }
    // SAFETY: the handler is a function of this program and unwinds nothing.
    assert_eq!(unsafe { libc::atexit(exit_handler) }, 0);
    let (device, [_running, ended]) = two_queues();
    ended.send("slot failed").expect("end queue 1");
    run(serve(&mut ServingDevice::new(device)));
}

#[test]
fn a_dropped_wait_loses_no_queue_end() {
    if !is_child() {
        return assert_ended_for("a_dropped_wait_loses_no_queue_end", "queue 0 ");
    }
    run(async {
        let (device, [ended, _running]) = two_queues();
        let mut device = ServingDevice::new(device);
        let first = tokio::time::timeout(
            Duration::from_millis(20),
            device.end_process_on_first_queue_end(),
        )
        .await;
        assert!(first.is_err(), "no queue has ended");
        ended.send("slot failed").expect("end queue 0");
        serve(&mut device).await;
    });
}

#[test]
fn an_end_before_the_stop_is_not_taken_for_the_stop() {
    if !is_child() {
        return assert_ended_for(
            "an_end_before_the_stop_is_not_taken_for_the_stop",
            "queue 1 ",
        );
    }
    run(async {
        let (device, [_running, ended]) = two_queues();
        ended.send("slot failed").expect("end queue 1");
        // With no budget left, a channel of the runtime says "not ready".
        while coop::has_budget_remaining() {
            coop::consume_budget().await;
        }
        drop(ServingDevice::new(device).into_stopping().await);
    });
}

#[test]
fn a_held_stderr_does_not_hold_the_exit() {
    if !is_child() {
        let (code, stderr) = in_child("a_held_stderr_does_not_hold_the_exit");
        assert_eq!(code, Some(75), "{stderr}");
        return;
    }
    let (held, is_held) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _lock = std::io::stderr().lock();
        held.send(()).expect("say that stderr is held");
        loop {
            std::thread::park();
        }
    });
    is_held.recv().expect("stderr is held");
    let (device, [ended, _running]) = two_queues();
    ended.send("slot failed").expect("end queue 0");
    run(serve(&mut ServingDevice::new(device)));
}

#[test]
fn with_every_queue_running_the_device_is_given_for_the_stop() {
    if !is_child() {
        // A device that serves changes what a panic does to the whole process.
        let (code, stderr) = in_child("with_every_queue_running_the_device_is_given_for_the_stop");
        assert_eq!(code, Some(0), "{stderr}");
        return;
    }
    run(async {
        let (device, ends) = two_queues();
        let mut device = ServingDevice::new(device).into_stopping().await;
        // Ends after the stop are the caller's to read.
        for end in ends {
            end.send("stopped").expect("end the queue");
        }
        assert_eq!(device.next_queue_end().await.map(|end| end.qid), Some(0));
        assert_eq!(device.next_queue_end().await.map(|end| end.qid), Some(1));
    });
}

const QUEUE_PANIC: &str = "a queue thread panics";
const DESTRUCTOR: &str = "a destructor ran";

struct Tell;

impl Drop for Tell {
    fn drop(&mut self) {
        // Read by the parent; nothing to do if it cannot be written.
        let _ = writeln!(std::io::stderr(), "{DESTRUCTOR}");
    }
}

/// A panic that is caught, as the block target of the transport catches its
/// own.
fn panic_on_another_thread() {
    std::thread::spawn(|| {
        let caught = std::panic::catch_unwind(|| {
            let _tell = Tell;
            panic!("{QUEUE_PANIC}");
        });
        assert!(caught.is_err());
    })
    .join()
    .expect("join");
}

fn assert_ended_at_the_panic(name: &str) {
    let (code, stderr) = in_child(name);
    assert_eq!(code, Some(75), "{stderr}");
    assert!(stderr.contains(QUEUE_PANIC), "{stderr}");
    assert!(!stderr.contains(DESTRUCTOR), "{stderr}");
}

#[test]
fn a_caught_panic_of_a_serving_device_ends_the_process() {
    if !is_child() {
        return assert_ended_at_the_panic("a_caught_panic_of_a_serving_device_ends_the_process");
    }
    let (device, _ends) = two_queues();
    let _device = ServingDevice::new(device);
    panic_on_another_thread();
}

#[test]
fn a_caught_panic_during_the_stop_ends_the_process() {
    if !is_child() {
        return assert_ended_at_the_panic("a_caught_panic_during_the_stop_ends_the_process");
    }
    let (device, _ends) = two_queues();
    let _device = run(ServingDevice::new(device).into_stopping());
    panic_on_another_thread();
}

#[test]
fn a_caught_panic_before_a_device_serves_ends_nothing() {
    if !is_child() {
        let (code, stderr) = in_child("a_caught_panic_before_a_device_serves_ends_nothing");
        assert_eq!(code, Some(0), "{stderr}");
        assert!(stderr.contains(DESTRUCTOR), "{stderr}");
        return;
    }
    let (device, _ends) = two_queues();
    panic_on_another_thread();
    drop(ServingDevice::new(device));
}

#[test]
fn a_panic_in_the_report_does_not_hold_the_exit() {
    if !is_child() {
        let (code, stderr) = in_child("a_panic_in_the_report_does_not_hold_the_exit");
        assert_eq!(code, Some(75), "{stderr}");
        assert!(!stderr.contains(DESTRUCTOR), "{stderr}");
        return;
    }
    let (device, _ends) = two_queues();
    let _device = ServingDevice::new(device);
    exit_on_panic(|_line| panic!("the report fails"));
    panic_on_another_thread();
}

/// Two queues that do not end and a delete of the test's choosing.
struct Stops<F>(TwoQueues, F);

impl<F> QueueEnds for Stops<F> {
    async fn next_queue_end(&mut self) -> Option<EndedQueue> {
        self.0.next_queue_end().await
    }
}

impl<F: Future<Output = Result<(), DevError>>> AwaitStop for Stops<F> {
    async fn stopped(self) -> Result<(), DevError> {
        self.1.await
    }
}

fn failure() -> ServeFailure {
    ServeFailure {
        qid: 0,
        tag: None,
        kind: ServeFailureKind::Panic,
        cause: "stand-in".to_owned(),
    }
}

/// Stops a device whose delete gives `error`, in a runtime of its own.
fn stop_with(error: DevError) {
    let (device, _ends) = two_queues();
    let device = ServingDevice::new(Stops(device, std::future::ready(Err(error))));
    run(device.stop());
}

#[test]
fn a_wait_for_the_stop_with_no_end_ends_the_process() {
    if !is_child() {
        return assert_ended_for(
            "a_wait_for_the_stop_with_no_end_ends_the_process",
            "had no end",
        );
    }
    let (device, _ends) = two_queues();
    let device = Stops(device, std::future::pending());
    let limit = Duration::from_millis(200);
    let _ = run(async { tokio::time::timeout(limit * 10, wait_within(device, limit)).await });
}

#[test]
fn a_wait_for_the_stop_that_blocks_its_thread_ends_the_process() {
    if !is_child() {
        return assert_ended_for(
            "a_wait_for_the_stop_that_blocks_its_thread_ends_the_process",
            "had no end",
        );
    }
    let (device, _ends) = two_queues();
    let device = Stops(device, async {
        std::thread::sleep(Duration::from_secs(2));
        Ok(())
    });
    run(wait_within(device, Duration::from_millis(200)));
}

#[test]
fn a_stop_that_comes_in_time_is_not_ended_later() {
    let limit = Duration::from_millis(100);
    if !is_child() {
        let (code, stderr) = in_child("a_stop_that_comes_in_time_is_not_ended_later");
        assert_eq!(code, Some(0), "{stderr}");
        return;
    }
    let (device, _ends) = two_queues();
    let device = Stops(device, std::future::ready(Ok(())));
    run(wait_within(device, limit));
    std::thread::sleep(limit * 3);
}

#[test]
fn a_recovered_device_that_still_stands_ends_the_process() {
    if !is_child() {
        return assert_ended_for(
            "a_recovered_device_that_still_stands_ends_the_process",
            "still stands",
        );
    }
    stop_with(DevError::RecoveredAfterFailure(failure()));
}

#[test]
fn an_end_of_a_start_that_is_not_known_ends_the_process() {
    if !is_child() {
        return assert_ended_for(
            "an_end_of_a_start_that_is_not_known_ends_the_process",
            "still stands",
        );
    }
    stop_with(DevError::EndNotKnown {
        failure: failure(),
        state: None,
    });
}

#[test]
fn a_command_not_sent_after_an_unknown_end_ends_the_process() {
    if !is_child() {
        return assert_ended_for(
            "a_command_not_sent_after_an_unknown_end_ends_the_process",
            "still stands",
        );
    }
    stop_with(DevError::Ctrl(CtrlError::EndNotKnown {
        op: CtrlOp::StopDev,
    }));
}

#[test]
fn a_device_still_served_at_the_limit_ends_the_process() {
    if !is_child() {
        return assert_ended_for(
            "a_device_still_served_at_the_limit_ends_the_process",
            "still stands",
        );
    }
    stop_with(DevError::StillServed { dev_id: 1 });
}

#[test]
fn any_other_error_of_the_wait_ends_the_process_too() {
    if !is_child() {
        return assert_ended_for(
            "any_other_error_of_the_wait_ends_the_process_too",
            "still stands",
        );
    }
    stop_with(DevError::NoTarget);
}

fn open_cdev() -> DevError {
    DevError::OpenCdev {
        path: "/nonexistent".into(),
        attempts: 1,
        source: std::io::ErrorKind::NotFound.into(),
    }
}

fn served_after_failure() -> DevError {
    DevError::ServedAfterFailure { failure: failure() }
}

/// A call, its error and whether the device still stands after it.
fn mapped_cases() -> Vec<(DeviceCall, DevError, bool)> {
    use DeviceCall::{Build, Recover, Start};
    let ctrl = || {
        DevError::Ctrl(CtrlError::WorkerNotKnown {
            op: CtrlOp::StartDev,
        })
    };
    vec![
        (Build, open_cdev(), false),
        (Build, DevError::NoTarget, false),
        (Start, served_after_failure(), true),
        (Start, ctrl(), true),
        (Start, DevError::ServeFailed(failure()), true),
        (
            Start,
            DevError::SpawnWorker {
                qid: 0,
                source: std::io::ErrorKind::OutOfMemory.into(),
            },
            true,
        ),
        (Build, DevError::IdInUse { dev_id: 1 }, true),
        (
            Build,
            DevError::CdevNotDeleted {
                path: "/nonexistent".into(),
                attempts: 1,
                source: std::io::ErrorKind::NotFound.into(),
                delete: CtrlError::WorkerNotKnown { op: CtrlOp::DelDev },
            },
            true,
        ),
        (Recover, open_cdev(), true),
        (Recover, ctrl(), true),
        (Recover, DevError::NothingToRecover { dev_id: 1 }, true),
        (Start, DevError::EarlierEndNotKnown { dev_id: 1 }, true),
        (Recover, DevError::EarlierEndNotKnown { dev_id: 1 }, true),
    ]
}

#[test]
fn every_error_but_a_few_says_that_the_device_still_stands() {
    let name = "every_error_but_a_few_says_that_the_device_still_stands";
    if let Ok(case) = std::env::var(CHILD) {
        let case: usize = case.parse().expect("a case number");
        let (call, error, _) = mapped_cases().swap_remove(case);
        end_process_if_device_stands(call, &error);
        return;
    }
    let wrong: Vec<String> = mapped_cases()
        .iter()
        .enumerate()
        .filter_map(|(case, (call, error, stands))| {
            let (code, _) = in_child_with(name, &case.to_string());
            let expected = Some(if *stands { 75 } else { 0 });
            (code != expected).then(|| format!("{call:?}: {error:?}: {code:?}"))
        })
        .collect();
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[allow(unconditional_recursion)]
fn deeper(depth: u64) -> u64 {
    let frame = std::hint::black_box([depth; 512]);
    deeper(depth + 1) + frame[0]
}

/// The two ends that reach no code of the panic hook: the process is aborted.
#[test]
fn a_stack_overflow_does_not_leave_the_process_running() {
    if !is_child() {
        let (code, stderr) = in_child("a_stack_overflow_does_not_leave_the_process_running");
        assert_eq!(code, None, "{stderr}");
        return;
    }
    exit_on_panic(|_| {});
    std::hint::black_box(deeper(0));
}

struct PanicsWhenShown;

impl std::fmt::Display for PanicsWhenShown {
    fn fmt(&self, _: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        panic!("while it was shown")
    }
}

#[test]
fn a_panic_message_that_panics_does_not_leave_the_process_running() {
    if !is_child() {
        let (code, stderr) =
            in_child("a_panic_message_that_panics_does_not_leave_the_process_running");
        assert_eq!(code, None, "{stderr}");
        return;
    }
    exit_on_panic(|_| {});
    let _serving = std::thread::spawn(|| panic!("{}", PanicsWhenShown));
    std::thread::sleep(Duration::from_secs(10));
}

/// The limit is timed by a thread on the real clock, so the value is checked
/// here and no test waits for it.
#[test]
fn the_wait_for_the_stop_is_limited_to_30_seconds() {
    assert_eq!(STOP_LIMIT, Duration::from_secs(30));
}
