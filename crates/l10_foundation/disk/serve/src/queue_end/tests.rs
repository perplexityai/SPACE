use std::future::poll_fn;
use std::io::{Read as _, Write as _};
use std::pin::Pin;
use std::process::{Command, Stdio};
use std::sync::atomic::Ordering;
use std::task::Poll;
use std::time::{Duration, Instant};

use tokio::sync::{oneshot, watch};
use tokio::task::coop;

use crate::witness::check_with;

use super::{Deadline, ENDING, EndedQueue, QueueEnds, STOP_LIMIT, ServingDevice, exit_on_panic};

#[cfg(target_os = "linux")]
mod adapter;
#[cfg(target_os = "linux")]
mod linux;

const CHILD: &str = "DISK_SERVE_CHILD";

/// Written by a child that runs its test. A name that matches no test exits
/// with 0 and writes nothing.
const STARTED: &str = "the child started";

/// The start of the line that every end of the process writes.
const ENDED: &str = "ending the process";

type Told = watch::Sender<Option<&'static str>>;

/// Two queues, each ended by a send and given once, and their first failure.
struct TwoQueues([Option<oneshot::Receiver<&'static str>>; 2], Told);

fn two_queues() -> (TwoQueues, [oneshot::Sender<&'static str>; 2]) {
    let (first, first_end) = oneshot::channel();
    let (second, second_end) = oneshot::channel();
    (
        TwoQueues(
            [Some(first_end), Some(second_end)],
            watch::Sender::new(None),
        ),
        [first, second],
    )
}

impl QueueEnds for TwoQueues {
    type Failure = &'static str;

    fn failures(&self) -> watch::Receiver<Option<&'static str>> {
        self.1.subscribe()
    }

    async fn next_queue_end(&mut self) -> Option<EndedQueue> {
        next_of(&mut self.0).await
    }
}

/// The next queue of `queues` that has ended, each given once.
async fn next_of(queues: &mut [Option<oneshot::Receiver<&'static str>>]) -> Option<EndedQueue> {
    poll_fn(|cx| {
        for (qid, queue) in (0u16..).zip(&mut *queues) {
            let Some(end) = queue else { continue };
            if let Poll::Ready(how) = Pin::new(end).poll(cx) {
                *queue = None;
                return Poll::Ready(Some(EndedQueue {
                    qid,
                    how: how.unwrap_or("no result").to_owned(),
                }));
            }
        }
        if queues.iter().all(Option::is_none) {
            Poll::Ready(None)
        } else {
            Poll::Pending
        }
    })
    .await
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
    assert!(stderr.contains(STARTED), "the child ran no test: {stderr}");
    (status.code(), stderr)
}

fn is_child() -> bool {
    let child = std::env::var_os(CHILD).is_some();
    if child {
        say_started();
    }
    child
}

fn say_started() {
    writeln!(std::io::stderr(), "{STARTED}").expect("say that the child started");
}

fn run<F: Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("runtime")
        .block_on(future)
}

/// A device whose start has nothing to do.
async fn serving<Q: QueueEnds>(device: Q) -> ServingDevice<Q> {
    ServingDevice::start_with(device, async |_| ()).await.0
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

/// For an end whose line cannot be written. An end for any other reason comes
/// before stderr is held, and writes its line.
fn assert_ended_without_a_line(name: &str) {
    let (code, stderr) = in_child(name);
    assert_eq!(code, Some(75), "{stderr}");
    assert!(!stderr.contains(ENDED), "{stderr}");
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
    run(async { serve(&mut serving(device).await).await });
}

#[test]
fn a_dropped_wait_loses_no_queue_end() {
    if !is_child() {
        return assert_ended_for("a_dropped_wait_loses_no_queue_end", "queue 0 ");
    }
    run(async {
        let (device, [ended, _running]) = two_queues();
        let mut device = serving(device).await;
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
        drop(serving(device).await.into_stopping().await);
    });
}

/// Takes the lock of stderr on a thread that never gives it back, so no line of
/// the process can be written.
fn hold_stderr() {
    let (held, is_held) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _lock = std::io::stderr().lock();
        held.send(()).expect("say that stderr is held");
        loop {
            std::thread::park();
        }
    });
    is_held.recv().expect("stderr is held");
}

#[test]
fn a_held_stderr_does_not_hold_the_exit() {
    if !is_child() {
        return assert_ended_without_a_line("a_held_stderr_does_not_hold_the_exit");
    }
    hold_stderr();
    let (device, [ended, _running]) = two_queues();
    ended.send("slot failed").expect("end queue 0");
    run(async {
        let mut device = serving(device).await;
        serve(&mut device).await;
        // The wait went on: that is not the end that the parent looks for.
        // SAFETY: `_exit` takes any status and does not return.
        unsafe { libc::_exit(3) }
    });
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
        let mut device = serving(device).await.into_stopping().await;
        // Ends after the stop are the caller's to read.
        for end in ends {
            end.send("stopped").expect("end the queue");
        }
        assert_eq!(device.next_queue_end().await.map(|end| end.qid), Some(0));
        assert_eq!(device.next_queue_end().await.map(|end| end.qid), Some(1));
    });
}

#[test]
fn a_device_with_no_queue_left_is_not_given_for_the_stop() {
    if !is_child() {
        return assert_ended_for(
            "a_device_with_no_queue_left_is_not_given_for_the_stop",
            "no queue is running",
        );
    }
    let device = TwoQueues([None, None], watch::Sender::new(None));
    run(async {
        drop(serving(device).await.into_stopping().await);
    });
}

/// The drop of `held`, a serving device or a call that was never polled.
fn drop_with_every_queue_running<H>(name: &str, hold: fn(ServingDevice<TwoQueues>) -> H) {
    if !is_child() {
        return assert_ended_for(name, "dropped with no stop asked");
    }
    let (device, _ends) = two_queues();
    drop(hold(run(serving(device))));
}

#[test]
fn a_dropped_serving_device_ends_the_process() {
    drop_with_every_queue_running("a_dropped_serving_device_ends_the_process", |device| device);
}

#[test]
fn a_hand_over_that_was_never_polled_ends_the_process_when_dropped() {
    drop_with_every_queue_running(
        "a_hand_over_that_was_never_polled_ends_the_process_when_dropped",
        ServingDevice::into_stopping,
    );
}

const FAILURE: &str = "a target panicked";

#[test]
fn a_failure_told_while_the_device_starts_ends_the_process() {
    if !is_child() {
        return assert_ended_for(
            "a_failure_told_while_the_device_starts_ends_the_process",
            FAILURE,
        );
    }
    let (device, _ends) = two_queues();
    let start = async |device: &mut TwoQueues| {
        device.1.send_replace(Some(FAILURE));
    };
    // Every queue runs on, and nothing waits for one.
    drop(run(ServingDevice::start_with(device, start)));
}

#[test]
fn a_dropped_start_ends_the_process() {
    if !is_child() {
        let (code, stderr) = in_child("a_dropped_start_ends_the_process");
        assert_eq!(code, Some(75), "{stderr}");
        assert!(stderr.contains("was dropped"), "{stderr}");
        assert!(!stderr.contains(DESTRUCTOR), "{stderr}");
        return;
    }
    let (device, _ends) = two_queues();
    let told = device.1.clone();
    let start = async move |_: &mut TwoQueues| {
        let _of_the_start = Tell;
        // The workers are set up, and one of them fails later.
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(100));
            told.send_replace(Some(FAILURE));
        });
        std::future::pending::<()>().await;
    };
    run(async {
        let started = ServingDevice::start_with(device, start);
        let dropped = tokio::time::timeout(Duration::from_millis(20), started).await;
        assert!(dropped.is_err(), "the start has no end");
    });
    std::thread::sleep(Duration::from_millis(500));
}

#[test]
fn a_failure_while_serving_ends_the_process_with_every_queue_running() {
    if !is_child() {
        return assert_ended_for(
            "a_failure_while_serving_ends_the_process_with_every_queue_running",
            FAILURE,
        );
    }
    let (device, _ends) = two_queues();
    let told = device.1.clone();
    run(async {
        let mut device = serving(device).await;
        let waits = tokio::time::timeout(
            Duration::from_millis(20),
            device.end_process_on_first_queue_end(),
        )
        .await;
        assert!(waits.is_err(), "no queue has failed");
        let fail = async {
            tokio::time::sleep(Duration::from_millis(20)).await;
            told.send_replace(Some(FAILURE));
        };
        tokio::join!(serve(&mut device), fail);
    });
}

#[test]
fn a_failure_before_the_stop_is_not_taken_for_the_stop() {
    if !is_child() {
        return assert_ended_for(
            "a_failure_before_the_stop_is_not_taken_for_the_stop",
            FAILURE,
        );
    }
    let (device, _ends) = two_queues();
    let told = device.1.clone();
    run(async {
        let device = serving(device).await;
        told.send_replace(Some(FAILURE));
        drop(device.into_stopping().await);
    });
}

#[test]
fn a_failure_wins_over_an_end_that_is_ready_with_it() {
    if !is_child() {
        return assert_ended_for("a_failure_wins_over_an_end_that_is_ready_with_it", FAILURE);
    }
    let (device, [_running, ended]) = two_queues();
    let told = device.1.clone();
    run(async {
        let mut device = serving(device).await;
        told.send_replace(Some(FAILURE));
        ended.send("stopped").expect("end queue 1");
        serve(&mut device).await;
    });
}

/// The look at the queues gives an end, and a failure is told while it runs.
struct TellsInTheLook(Told);

impl QueueEnds for TellsInTheLook {
    type Failure = &'static str;

    fn failures(&self) -> watch::Receiver<Option<&'static str>> {
        self.0.subscribe()
    }

    async fn next_queue_end(&mut self) -> Option<EndedQueue> {
        self.0.send_replace(Some(FAILURE));
        Some(EndedQueue {
            qid: 0,
            how: "ended in the look".to_owned(),
        })
    }
}

#[test]
fn a_failure_told_during_the_look_of_the_hand_over_is_the_reason() {
    if !is_child() {
        return assert_ended_for(
            "a_failure_told_during_the_look_of_the_hand_over_is_the_reason",
            FAILURE,
        );
    }
    let device = TellsInTheLook(watch::Sender::new(None));
    run(async {
        drop(serving(device).await.into_stopping().await);
    });
}

#[test]
fn a_wait_with_no_queue_left_ends_the_process() {
    if !is_child() {
        return assert_ended_for(
            "a_wait_with_no_queue_left_ends_the_process",
            "no queue is running",
        );
    }
    let device = TwoQueues([None, None], watch::Sender::new(None));
    run(async { serve(&mut serving(device).await).await });
}

/// Queues whose failures nobody can tell any more.
struct NoTeller(TwoQueues);

impl QueueEnds for NoTeller {
    type Failure = &'static str;

    fn failures(&self) -> watch::Receiver<Option<&'static str>> {
        watch::channel(None).1
    }

    async fn next_queue_end(&mut self) -> Option<EndedQueue> {
        self.0.next_queue_end().await
    }
}

#[test]
fn an_end_is_the_reason_when_no_failure_can_be_told_any_more() {
    if !is_child() {
        return assert_ended_for(
            "an_end_is_the_reason_when_no_failure_can_be_told_any_more",
            "queue 1 ended",
        );
    }
    let (device, [_running, ended]) = two_queues();
    run(async {
        let mut device = serving(NoTeller(device)).await;
        let end = async {
            tokio::time::sleep(Duration::from_millis(20)).await;
            ended.send("stopped").expect("end queue 1");
        };
        tokio::join!(serve(&mut device), end);
    });
}

/// Any number of queues.
struct Queues(Vec<Option<oneshot::Receiver<&'static str>>>, Told);

impl QueueEnds for Queues {
    type Failure = &'static str;

    fn failures(&self) -> watch::Receiver<Option<&'static str>> {
        self.1.subscribe()
    }

    async fn next_queue_end(&mut self) -> Option<EndedQueue> {
        next_of(&mut self.0).await
    }
}

#[test]
fn the_end_of_the_last_of_any_number_of_queues_ends_the_process() {
    let name = "the_end_of_the_last_of_any_number_of_queues_ends_the_process";
    let Ok(queues) = std::env::var(CHILD) else {
        for queues in [1, 2, 16] {
            let (code, stderr) = in_child_with(name, &queues.to_string());
            assert_eq!(code, Some(75), "{stderr}");
            let why = format!("queue {} ended", queues - 1);
            assert!(stderr.contains(&why), "{stderr}");
        }
        return;
    };
    say_started();
    let queues: usize = queues.parse().expect("a number of queues");
    let (mut ends, receivers): (Vec<_>, Vec<_>) = (0..queues)
        .map(|_| {
            let (end, ended) = oneshot::channel();
            (end, Some(ended))
        })
        .unzip();
    let last = ends.pop().expect("a queue");
    last.send("stopped").expect("end the last queue");
    let device = Queues(receivers, watch::Sender::new(None));
    run(async { serve(&mut serving(device).await).await });
}

/// The line of a panic, written late, so that others can try to end first.
fn write_late(line: &str) {
    std::thread::sleep(Duration::from_millis(100));
    let _ = writeln!(std::io::stderr(), "{line}");
}

/// Ends that come at once: a panic first, then a failure that the hand-over
/// finds. The first one alone writes its line and ends the process.
#[test]
fn only_the_first_of_ends_that_come_at_once_says_why() {
    if !is_child() {
        let (code, stderr) = in_child("only_the_first_of_ends_that_come_at_once_says_why");
        assert_eq!(code, Some(75), "{stderr}");
        assert_eq!(stderr.matches(ENDED).count(), 1, "{stderr}");
        assert!(stderr.contains(QUEUE_PANIC), "{stderr}");
        return;
    }
    let (device, _ends) = two_queues();
    let told = device.1.clone();
    run(async {
        let device = serving(device).await;
        exit_on_panic(write_late);
        told.send_replace(Some(FAILURE));
        std::thread::spawn(|| panic!("{QUEUE_PANIC}"));
        while !ENDING.load(Ordering::SeqCst) {
            std::thread::yield_now();
        }
        drop(device.into_stopping().await);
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
    let _device = run(serving(device));
    panic_on_another_thread();
}

#[test]
fn a_caught_panic_while_the_device_starts_ends_the_process() {
    if !is_child() {
        return assert_ended_at_the_panic(
            "a_caught_panic_while_the_device_starts_ends_the_process",
        );
    }
    let (device, _ends) = two_queues();
    let start = async |_: &mut TwoQueues| panic_on_another_thread();
    drop(run(ServingDevice::start_with(device, start)));
}

#[test]
fn a_caught_panic_during_the_stop_ends_the_process() {
    if !is_child() {
        return assert_ended_at_the_panic("a_caught_panic_during_the_stop_ends_the_process");
    }
    let (device, _ends) = two_queues();
    let _device = run(async { serving(device).await.into_stopping().await });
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
    drop(run(async { serving(device).await.into_stopping().await }));
}

/// Returns once a panic on another thread has begun to end the process. Its
/// line is then still being written, for the whole limit of the report.
fn panic_and_hold_its_report() {
    hold_stderr();
    std::thread::spawn(|| panic!("{QUEUE_PANIC}"));
    while !ENDING.load(Ordering::SeqCst) {
        std::thread::yield_now();
    }
}

/// The caller of the check goes on to serve the volume or to report it.
#[test]
fn a_witness_check_that_ends_while_a_panic_is_reported_does_not_return() {
    let name = "a_witness_check_that_ends_while_a_panic_is_reported_does_not_return";
    if !is_child() {
        return assert_ended_without_a_line(name);
    }
    let (device, _ends) = two_queues();
    let _device = run(serving(device));
    let file = std::fs::File::open(std::env::current_exe().expect("test binary")).expect("open");
    panic_and_hold_its_report();
    let _verdict = crate::check_witness(&file, None, Duration::from_secs(10));
    // SAFETY: `_exit` takes any status and does not return.
    unsafe { libc::_exit(0) }
}

/// The hook of a process that serves a device holds for the thread of the syncs
/// too: its panic ends the process, and the check gives no verdict.
#[test]
fn a_panic_of_the_thread_of_the_syncs_ends_the_process() {
    let name = "a_panic_of_the_thread_of_the_syncs_ends_the_process";
    if !is_child() {
        return assert_ended_for(name, "the sync panics");
    }
    let (device, _ends) = two_queues();
    let _device = run(serving(device));
    let file = std::fs::File::open(std::env::current_exe().expect("test binary")).expect("open");
    let limit = Duration::from_secs(10);
    let verdict = check_with(&file, None, limit, |_| panic!("the sync panics"));
    writeln!(std::io::stderr(), "{verdict:?}").expect("say the verdict");
    // SAFETY: `_exit` takes any status and does not return.
    unsafe { libc::_exit(0) }
}

/// `start` and `resume` both return through `start_with`.
#[test]
fn a_start_that_ends_while_a_panic_is_reported_does_not_return() {
    if !is_child() {
        return assert_ended_without_a_line(
            "a_start_that_ends_while_a_panic_is_reported_does_not_return",
        );
    }
    let (device, _ends) = two_queues();
    let start = async |_: &mut TwoQueues| panic_and_hold_its_report();
    let _serving = run(ServingDevice::start_with(device, start));
    // The caller reports success as soon as the start returns.
    // SAFETY: `_exit` takes any status and does not return.
    unsafe { libc::_exit(0) }
}

#[test]
fn a_hand_over_for_the_stop_while_a_panic_is_reported_does_not_return() {
    if !is_child() {
        return assert_ended_without_a_line(
            "a_hand_over_for_the_stop_while_a_panic_is_reported_does_not_return",
        );
    }
    let (device, _ends) = two_queues();
    let _device = run(async {
        let device = serving(device).await;
        panic_and_hold_its_report();
        device.into_stopping().await
    });
    // The caller goes on as soon as it has the device.
    // SAFETY: `_exit` takes any status and does not return.
    unsafe { libc::_exit(0) }
}

#[test]
fn a_panic_in_the_report_does_not_hold_the_exit() {
    if !is_child() {
        let (code, stderr) = in_child("a_panic_in_the_report_does_not_hold_the_exit");
        assert_eq!(code, Some(75), "{stderr}");
        assert!(!stderr.contains(DESTRUCTOR), "{stderr}");
        // The report itself fails, so there is no line.
        assert!(!stderr.contains(ENDED), "{stderr}");
        return;
    }
    let (device, _ends) = two_queues();
    let _device = run(serving(device));
    exit_on_panic(|_line| panic!("the report fails"));
    panic_on_another_thread();
}

#[allow(
    unconditional_recursion,
    reason = "recurses without a base case on purpose, to overflow the stack in a child process"
)]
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

#[test]
fn a_deadline_is_met_only_before_it() {
    let at = Instant::now() + Duration::from_secs(60);
    let tick = Duration::from_nanos(1);
    assert!(Deadline::new(at).met(at - tick));
    for late in [at, at + tick] {
        let deadline = Deadline::new(at);
        assert!(!deadline.met(late));
        // The end of the process is still the limit's to do.
        assert!(deadline.missed());
    }
}

#[test]
fn a_deadline_is_decided_once_in_either_order() {
    let at = Instant::now() + Duration::from_secs(60);
    let before = at - Duration::from_secs(1);
    let met_first = Deadline::new(at);
    assert!(met_first.met(before));
    assert!(!met_first.missed());
    let missed_first = Deadline::new(at);
    assert!(missed_first.missed());
    assert!(!missed_first.met(before));
}

/// The limit is timed by a thread on the real clock, so the value is checked
/// here and no test waits for it.
#[test]
fn the_wait_for_the_stop_is_limited_to_30_seconds() {
    assert_eq!(STOP_LIMIT, Duration::from_secs(30));
}
