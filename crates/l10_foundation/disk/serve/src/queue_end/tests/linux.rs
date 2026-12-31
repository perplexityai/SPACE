//! The wait for the stop of a device, and what its errors say.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use pplx_space_ublk_transport::{
    CtrlError, CtrlOp, DevError, Geometry, QueueEnd, QueueError, QueueWorkError, ServeFailure,
    ServeFailureKind, SlotError, SlotTaskError,
};
use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};
use tokio::sync::{oneshot, watch};

use super::super::{
    AwaitStop, DeviceCall, Limit, clean_stop, end_process_if_device_stands, wait_within,
};
use super::*;

/// Two queues that do not end and a delete of the test's choosing.
struct Stops<F>(TwoQueues, F);

impl<F> QueueEnds for Stops<F> {
    type Failure = &'static str;

    fn failures(&self) -> watch::Receiver<Option<&'static str>> {
        self.0.failures()
    }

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
    let device = Stops(device, std::future::ready(Err(error)));
    run(async { serving(device).await.stop().await });
}

#[test]
fn a_wait_for_the_stop_with_no_end_ends_the_process() {
    if !is_child() {
        return assert_ended_for(
            "linux::a_wait_for_the_stop_with_no_end_ends_the_process",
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
            "linux::a_wait_for_the_stop_that_blocks_its_thread_ends_the_process",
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
fn a_dropped_wait_for_the_stop_keeps_its_limit() {
    if !is_child() {
        return assert_ended_for(
            "linux::a_dropped_wait_for_the_stop_keeps_its_limit",
            "had no end",
        );
    }
    let (device, _ends) = two_queues();
    let device = Stops(device, std::future::pending());
    let limit = Duration::from_millis(200);
    let dropped = run(async { tokio::time::timeout(limit / 4, wait_within(device, limit)).await });
    assert!(dropped.is_err(), "the wait has no end");
    std::thread::sleep(limit * 10);
}

#[test]
fn a_stop_that_comes_in_time_is_not_ended_later() {
    let limit = Duration::from_millis(100);
    if !is_child() {
        let (code, stderr) = in_child("linux::a_stop_that_comes_in_time_is_not_ended_later");
        assert_eq!(code, Some(0), "{stderr}");
        return;
    }
    let (device, _ends) = two_queues();
    let device = Stops(device, std::future::ready(Ok(())));
    run(wait_within(device, limit));
    std::thread::sleep(limit * 3);
}

/// The wait ends past its limit, while the thread of the limit is still writing
/// why it ends the process.
#[test]
fn a_stop_that_ends_past_the_limit_is_not_clean_while_that_is_reported() {
    if !is_child() {
        return assert_ended_without_a_line(
            "linux::a_stop_that_ends_past_the_limit_is_not_clean_while_that_is_reported",
        );
    }
    // Keeps the report waiting for the whole of its own limit.
    hold_stderr();
    let limit = Duration::from_millis(200);
    let (device, _ends) = two_queues();
    let device = Stops(device, async move {
        std::thread::sleep(limit + Duration::from_millis(100));
        Ok(())
    });
    run(wait_within(device, limit));
}

/// A panic has begun to end the process, and its line is still being written,
/// when the wait for the stop ends well inside its limit.
#[test]
fn a_stop_that_ends_while_a_panic_is_reported_does_not_return() {
    if !is_child() {
        return assert_ended_without_a_line(
            "linux::a_stop_that_ends_while_a_panic_is_reported_does_not_return",
        );
    }
    let (device, _ends) = two_queues();
    let device = Stops(device, async {
        // Keeps the report waiting for the whole of its own limit.
        hold_stderr();
        std::thread::spawn(|| panic!("{QUEUE_PANIC}"));
        while !ENDING.load(Ordering::SeqCst) {
            std::thread::yield_now();
        }
        Ok(())
    });
    run(async { serving(device).await.stop().await });
    // The caller ends with success as soon as the stop returns.
    // SAFETY: `_exit` takes any status and does not return.
    unsafe { libc::_exit(0) }
}

/// An error that says that no device is left lets its caller go on.
#[test]
fn an_error_with_no_device_does_not_return_while_a_panic_is_reported() {
    let name = "linux::an_error_with_no_device_does_not_return_while_a_panic_is_reported";
    if !is_child() {
        return assert_ended_without_a_line(name);
    }
    let (device, _ends) = two_queues();
    let _device = run(serving(device));
    panic_and_hold_its_report();
    end_process_if_device_stands(DeviceCall::Build, &DevError::NoTarget);
    // SAFETY: `_exit` takes any status and does not return.
    unsafe { libc::_exit(0) }
}

/// The start blocks its thread for ever, as a blocked log of the transport
/// would.
#[test]
fn a_start_that_blocks_its_thread_ends_the_process_at_the_limit() {
    let name = "linux::a_start_that_blocks_its_thread_ends_the_process_at_the_limit";
    if !is_child() {
        return assert_ended_for(name, "start of the queues had no end");
    }
    let (device, _ends) = two_queues();
    let start = async |_: &mut TwoQueues| {
        loop {
            std::thread::park();
        }
    };
    let limit = Duration::from_millis(200);
    let _serving: (_, ()) = run(ServingDevice::start_within(device, limit, start));
}

const RAN: &str = "the wait for the stop ran";

/// The stop of the whole device, through its hand-over, with nothing wrong.
#[test]
fn a_stop_returns_after_the_wait_for_it() {
    let name = "linux::a_stop_returns_after_the_wait_for_it";
    if !is_child() {
        let (code, stderr) = in_child(name);
        assert_eq!(code, Some(0), "{stderr}");
        assert!(stderr.contains(RAN), "{stderr}");
        return;
    }
    let (device, _ends) = two_queues();
    let device = Stops(device, async {
        writeln!(std::io::stderr(), "{RAN}").expect("say that the wait ran");
        Ok(())
    });
    run(async { serving(device).await.stop().await });
}

#[test]
fn a_stop_that_was_never_polled_ends_the_process_when_dropped() {
    let name = "linux::a_stop_that_was_never_polled_ends_the_process_when_dropped";
    if !is_child() {
        return assert_ended_for(name, "dropped with no stop asked");
    }
    let (device, _ends) = two_queues();
    let device = Stops(device, std::future::pending());
    drop(run(serving(device)).stop());
}

/// The caller can return from `main` after the drop, long before the limit, and
/// the thread that watches the time goes with the process.
#[test]
fn a_polled_stop_that_is_dropped_ends_the_process() {
    let name = "linux::a_polled_stop_that_is_dropped_ends_the_process";
    if !is_child() {
        return assert_ended_for(name, "the stop was dropped before its end");
    }
    let (device, _ends) = two_queues();
    let device = Stops(device, std::future::pending());
    run(async {
        let stop = serving(device).await.stop();
        let dropped = tokio::time::timeout(Duration::from_millis(20), stop).await;
        assert!(dropped.is_err(), "the wait has no end");
    });
    // The child returns from its test, and so ends with success.
}

/// With no thread to time the wait there is no limit, so the process ends. No
/// thread writes the line either.
#[test]
fn a_wait_that_no_thread_can_time_ends_the_process() {
    let name = "linux::a_wait_that_no_thread_can_time_ends_the_process";
    if !is_child() {
        return assert_ended_without_a_line(name);
    }
    if rustix::process::geteuid().is_root() {
        // The system does not hold root to a limit of threads.
        // SAFETY: `setuid` takes any id and only changes this process.
        assert_eq!(unsafe { libc::setuid(65534) }, 0);
    }
    let (device, _ends) = two_queues();
    let device = Stops(device, std::future::pending());
    run(async {
        let limit = getrlimit(Resource::Nproc);
        let none = Rlimit {
            current: Some(1),
            ..limit
        };
        setrlimit(Resource::Nproc, none).expect("lower the limit of threads");
        // The child ends here, or waits for ever and is killed.
        wait_within(device, Duration::from_secs(10)).await;
    });
}

const POLL_BLOCKS: &str = "the queue poll blocks";

/// Queues whose first poll blocks its thread for ever. It stands in for a
/// tracing subscriber that is blocked while the poll logs; the tests in
/// `adapter` block the log of the real adapter.
struct BlockedPoll(TwoQueues);

impl QueueEnds for BlockedPoll {
    type Failure = &'static str;

    fn failures(&self) -> watch::Receiver<Option<&'static str>> {
        self.0.failures()
    }

    async fn next_queue_end(&mut self) -> Option<EndedQueue> {
        // Read by the parent; nothing to do if it cannot be written.
        let _ = writeln!(std::io::stderr(), "{POLL_BLOCKS}");
        loop {
            std::thread::park();
        }
    }
}

impl AwaitStop for BlockedPoll {
    async fn stopped(self) -> Result<(), DevError> {
        Ok(())
    }
}

/// The limit of a stop holds also while the look at the queues has not
/// returned. It gives `stop_within` a short limit: `stop` is that with
/// `STOP_LIMIT`. The blocked poll stands in for a blocked subscriber, not for
/// the log call of the real adapter.
#[test]
fn a_stop_whose_first_queue_poll_blocks_ends_the_process_at_the_limit() {
    let name = "linux::a_stop_whose_first_queue_poll_blocks_ends_the_process_at_the_limit";
    let limit = Duration::from_millis(200);
    if !is_child() {
        let since = Instant::now();
        let (code, stderr) = in_child(name);
        // Not before the limit.
        assert!(since.elapsed() >= limit, "{stderr}");
        assert_eq!(code, Some(75), "{stderr}");
        assert!(stderr.contains(POLL_BLOCKS), "{stderr}");
        assert!(stderr.contains("had no end"), "{stderr}");
        return;
    }
    let (device, _ends) = two_queues();
    run(async { serving(BlockedPoll(device)).await.stop_within(limit).await });
}

fn clean_end() -> Result<QueueEnd, QueueWorkError> {
    Ok(QueueEnd {
        slots: 1,
        failed: Vec::new(),
        panicked: 0,
    })
}

/// A panic ends the process and its line is still being written when the limit
/// of a wait passes, the wait ends late and a failure is found. None of them
/// writes a second line, and none returns.
#[test]
fn a_limit_and_a_failure_while_a_panic_is_reported_add_no_line_and_do_not_return() {
    const RETURNED: &str = "a call returned";
    fn write_slowly(line: &str) {
        std::thread::sleep(Duration::from_millis(300));
        let _ = writeln!(std::io::stderr(), "{line}");
    }
    fn returned() -> ! {
        let _ = writeln!(std::io::stderr(), "{RETURNED}");
        // SAFETY: `_exit` takes any status and does not return.
        unsafe { libc::_exit(0) }
    }
    if !is_child() {
        let (code, stderr) = in_child(
            "linux::a_limit_and_a_failure_while_a_panic_is_reported_add_no_line_and_do_not_return",
        );
        assert_eq!(code, Some(75), "{stderr}");
        assert_eq!(stderr.matches(ENDED).count(), 1, "{stderr}");
        assert!(stderr.contains(QUEUE_PANIC), "{stderr}");
        assert!(!stderr.contains(RETURNED), "{stderr}");
        return;
    }
    let (device, _ends) = two_queues();
    let told = device.1.clone();
    let device = run(serving(device));
    exit_on_panic(write_slowly);
    let within = Duration::from_millis(100);
    let limit = Limit::set("stop", within);
    std::thread::spawn(|| panic!("{QUEUE_PANIC}"));
    while !ENDING.load(Ordering::SeqCst) {
        std::thread::yield_now();
    }
    told.send_replace(Some(FAILURE));
    // The thread of the limit ends the process too, from here on.
    std::thread::sleep(within);
    std::thread::spawn(move || {
        limit.met();
        returned();
    });
    std::thread::spawn(move || {
        drop(run(device.into_stopping()));
        returned();
    });
    // The process ends while this waits.
    std::thread::sleep(Duration::from_secs(2));
    returned();
}

/// The wait of the transport looks for a failure before it looks at the ends.
/// A queue that reports between the two looks leaves the wait with every end
/// and a failure that it has not read.
#[test]
fn a_failure_told_while_the_ends_are_taken_is_not_a_clean_stop() {
    // Nothing that the end of the queue says.
    let published = || ServeFailure {
        qid: 2,
        tag: None,
        kind: ServeFailureKind::Panic,
        cause: "told while the ends were taken".to_owned(),
    };
    if !is_child() {
        return assert_ended_for(
            "linux::a_failure_told_while_the_ends_are_taken_is_not_a_clean_stop",
            &DevError::ServeFailed(published()).to_string(),
        );
    }
    let (tell, failures) = watch::channel(None);
    let wait = async move {
        tell.send_replace(Some(published()));
        Ok(vec![
            clean_end(),
            clean_end(),
            Err(QueueWorkError::EndNotKnown),
        ])
    };
    let (device, _ends) = two_queues();
    let device = Stops(device, clean_stop(failures, wait));
    run(async { serving(device).await.stop().await });
}

#[test]
fn a_stop_is_clean_only_with_clean_ends_and_no_failure() {
    let judged = |told: Option<ServeFailure>, end| {
        let (_tell, failures) = watch::channel(told);
        let ends = vec![clean_end(), end];
        run(clean_stop(failures, std::future::ready(Ok(ends))))
    };
    judged(None, clean_end()).unwrap();
    let told = judged(Some(failure()), clean_end());
    assert!(
        matches!(&told, Err(DevError::ServeFailed(told)) if *told == failure()),
        "{told:?}"
    );
    let failed_slot = SlotTaskError::Slot {
        tag: 0,
        source: SlotError::BufferTooShort { len: 0, need: 1 },
    };
    let panicked = Ok(QueueEnd {
        slots: 1,
        failed: Vec::new(),
        panicked: 1,
    });
    let slot_lost = Ok(QueueEnd {
        slots: 1,
        failed: vec![(0, failed_slot)],
        panicked: 0,
    });
    let mut errors = BTreeSet::new();
    for (end, expected) in [
        (panicked, ServeFailureKind::Panic),
        (slot_lost, ServeFailureKind::Slot),
        (
            Err(QueueWorkError::Queue(QueueError::NoPageSize)),
            ServeFailureKind::Setup,
        ),
        (Err(QueueWorkError::NoResult), ServeFailureKind::WorkerLost),
        (
            Err(QueueWorkError::EndNotKnown),
            ServeFailureKind::EndNotKnown,
        ),
    ] {
        // No wildcard: a new error has to get a row above.
        if let Err(error) = &end {
            errors.insert(match error {
                QueueWorkError::Queue(_) => 0,
                QueueWorkError::NoResult => 1,
                QueueWorkError::EndNotKnown => 2,
            });
        }
        let judged = judged(None, end);
        assert!(
            matches!(&judged, Err(DevError::ServeFailed(told))
                if told.kind == expected && told.qid == 1),
            "{judged:?}"
        );
    }
    assert_eq!(errors, BTreeSet::from([0, 1, 2]));
}

#[test]
fn a_recovered_device_that_still_stands_ends_the_process() {
    if !is_child() {
        return assert_ended_for(
            "linux::a_recovered_device_that_still_stands_ends_the_process",
            "still stands",
        );
    }
    stop_with(DevError::RecoveredAfterFailure(failure()));
}

#[test]
fn an_unknown_end_of_a_command_of_the_start_ends_the_process_at_the_stop() {
    if !is_child() {
        return assert_ended_for(
            "linux::an_unknown_end_of_a_command_of_the_start_ends_the_process_at_the_stop",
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
            "linux::a_command_not_sent_after_an_unknown_end_ends_the_process",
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
            "linux::a_device_still_served_at_the_limit_ends_the_process",
            "still stands",
        );
    }
    stop_with(DevError::StillServed { dev_id: 1 });
}

#[test]
fn any_other_error_of_the_wait_ends_the_process_too() {
    if !is_child() {
        return assert_ended_for(
            "linux::any_other_error_of_the_wait_ends_the_process_too",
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

fn geometry() -> Geometry {
    Geometry {
        dev_sectors: 8,
        logical_bs_shift: 9,
        physical_bs_shift: 12,
        attrs: 0,
    }
}

fn served_after_failure() -> DevError {
    DevError::ServedAfterFailure { failure: failure() }
}

/// The names of the variants of [`DevError`]. A new one does not compile until
/// it is listed here, and the sweep below then wants a case for it.
macro_rules! dev_errors {
    ($($variant:ident),+ $(,)?) => {
        const DEV_ERRORS: &[&str] = &[$(stringify!($variant)),+];

        fn variant(error: &DevError) -> &'static str {
            match error {
                $(DevError::$variant { .. } => stringify!($variant),)+
            }
        }
    };
}

dev_errors!(
    WritableWithoutLock,
    IoUringWrites,
    NoWritesUnderLock,
    NotKnownAtLimit,
    IdInUse,
    Ctrl,
    NoTarget,
    OpenCdev,
    CdevNotDeleted,
    NotDead,
    ServeFailed,
    ServedAfterFailure,
    RecoveredAfterFailure,
    EndNotKnown,
    EarlierEndNotKnown,
    EarlierFailureTold,
    LockBusy,
    UnaskedFlags,
    EndsHere,
    WorkersSpawned,
    StillServed,
    NotQuiesced,
    SpawnWorker,
    NoUserRecovery,
    OtherOwner,
    NoOwnerTag,
    OwnerNotRead,
    NothingToRecover,
    GeometryMismatch,
);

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
        (Start, open_cdev(), true),
        (Start, DevError::NoTarget, true),
        (Recover, DevError::NoTarget, true),
        (DeviceCall::Stop, open_cdev(), true),
        (DeviceCall::Stop, DevError::NoTarget, true),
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
        (Start, DevError::WritableWithoutLock { dev_id: 1 }, true),
        (Start, DevError::IoUringWrites { dev_id: 1 }, true),
        (Start, DevError::NoWritesUnderLock { dev_id: 1 }, true),
        (Recover, DevError::NotKnownAtLimit { dev_id: 1 }, true),
        (Recover, DevError::NotDead { state: 1 }, true),
        (Recover, DevError::RecoveredAfterFailure(failure()), true),
        (
            Start,
            DevError::EndNotKnown {
                failure: failure(),
                state: None,
            },
            true,
        ),
        (Start, DevError::EarlierFailureTold { dev_id: 1 }, true),
        (Start, DevError::LockBusy { dev_id: 1 }, true),
        (
            Recover,
            DevError::UnaskedFlags {
                dev_id: 1,
                flags: "stand-in".to_owned(),
            },
            true,
        ),
        (Start, DevError::EndsHere { dev_id: 1 }, true),
        (Start, DevError::WorkersSpawned, true),
        (Start, DevError::StillServed { dev_id: 1 }, true),
        (Recover, DevError::NotQuiesced { state: 1 }, true),
        (
            Recover,
            DevError::NoUserRecovery {
                dev_id: 1,
                flags: 0,
            },
            true,
        ),
        (
            Recover,
            DevError::OtherOwner {
                dev_id: 1,
                expected: 2,
                found: 3,
            },
            true,
        ),
        (Recover, DevError::NoOwnerTag { dev_id: 1 }, true),
        (
            Recover,
            DevError::OwnerNotRead {
                dev_id: 1,
                source: CtrlError::WorkerNotKnown {
                    op: CtrlOp::GetDevInfo,
                },
            },
            true,
        ),
        (
            Recover,
            DevError::GeometryMismatch {
                dev_id: 1,
                kernel: geometry(),
                target: geometry(),
            },
            true,
        ),
    ]
}

#[test]
fn every_error_but_a_few_says_that_the_device_still_stands() {
    let name = "linux::every_error_but_a_few_says_that_the_device_still_stands";
    if let Ok(case) = std::env::var(CHILD) {
        say_started();
        let case: usize = case.parse().expect("a case number");
        let (call, error, _) = mapped_cases().swap_remove(case);
        end_process_if_device_stands(call, &error);
        return;
    }
    let cases = mapped_cases();
    for name in DEV_ERRORS {
        let listed = cases.iter().any(|(_, error, _)| variant(error) == *name);
        assert!(listed, "no case for {name}");
    }
    let wrong: Vec<String> = mapped_cases()
        .iter()
        .enumerate()
        .filter_map(|(case, (call, error, stands))| {
            let (code, stderr) = in_child_with(name, &case.to_string());
            let expected = Some(if *stands { 75 } else { 0 });
            let why = format!("the device still stands after {call:?}: ");
            let said = stderr.contains(&why) == *stands;
            (code != expected || !said).then(|| format!("{call:?}: {error:?}: {code:?}: {stderr}"))
        })
        .collect();
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// A thread of the test's own that stands for a queue worker, in a call of the
/// target that is held until `release`. After that call it makes one more, as
/// for a request that was already queued, and then tells the end of the queue.
struct HeldCall {
    /// Keeps the queues running for the look of the hand-over.
    _running: [oneshot::Sender<&'static str>; 2],
    release: mpsc::Sender<()>,
    held_call_ended: Arc<AtomicBool>,
    stop_returned: Arc<AtomicBool>,
    calls_after_the_stop: Arc<AtomicUsize>,
    worker: std::thread::JoinHandle<()>,
}

/// A device whose stop waits, through [`clean_stop`], for the end that the
/// thread of the [`HeldCall`] tells.
fn with_a_held_call() -> (Stops<impl Future<Output = Result<(), DevError>>>, HeldCall) {
    let (device, running) = two_queues();
    let (release, held) = mpsc::channel::<()>();
    let (tell, told) = oneshot::channel();
    let held_call_ended = Arc::new(AtomicBool::new(false));
    let stop_returned = Arc::new(AtomicBool::new(false));
    let calls_after_the_stop = Arc::new(AtomicUsize::new(0));
    let (ended, returned, late) = (
        Arc::clone(&held_call_ended),
        Arc::clone(&stop_returned),
        Arc::clone(&calls_after_the_stop),
    );
    let worker = std::thread::spawn(move || {
        if held.recv().is_err() {
            return;
        }
        ended.store(true, Ordering::SeqCst);
        // The next call of the target.
        if returned.load(Ordering::SeqCst) {
            late.fetch_add(1, Ordering::SeqCst);
        }
        // Nobody waits for it when the stop did not.
        drop(tell.send(Ok(QueueEnd {
            slots: 1,
            failed: Vec::new(),
            panicked: 0,
        })));
    });
    // No failure is told: the ends alone decide.
    let wait = clean_stop(watch::channel(None).1, async move {
        Ok(vec![told.await.expect("the worker tells its end")])
    });
    let call = HeldCall {
        _running: running,
        release,
        held_call_ended,
        stop_returned,
        calls_after_the_stop,
        worker,
    };
    (Stops(device, wait), call)
}

#[test]
fn a_stop_returns_only_after_a_held_target_call_has_ended() {
    let name = "linux::a_stop_returns_only_after_a_held_target_call_has_ended";
    if !is_child() {
        let (code, stderr) = in_child(name);
        assert_eq!(code, Some(0), "{stderr}");
        return;
    }
    let (device, call) = with_a_held_call();
    run(async {
        let serving = serving(device).await;
        let mut stop = std::pin::pin!(serving.stop_within(Duration::from_secs(2)));
        let held = tokio::time::timeout(Duration::from_millis(200), stop.as_mut()).await;
        assert!(held.is_err(), "the stop returned while the call was held");
        call.release.send(()).expect("release the call");
        stop.await;
    });
    call.stop_returned.store(true, Ordering::SeqCst);
    let ended_first = call.held_call_ended.load(Ordering::SeqCst);
    call.worker.join().expect("the worker");
    let late = call.calls_after_the_stop.load(Ordering::SeqCst);
    assert_eq!((ended_first, late), (true, 0));
}

#[test]
fn a_target_call_that_never_ends_ends_the_process_at_the_limit_of_the_stop() {
    let name = "linux::a_target_call_that_never_ends_ends_the_process_at_the_limit_of_the_stop";
    if !is_child() {
        return assert_ended_for(name, "the wait for the stop had no end");
    }
    let (device, call) = with_a_held_call();
    run(async {
        let serving = serving(device).await;
        serving.stop_within(Duration::from_millis(200)).await;
    });
    // Held to here, so the call is never released.
    drop(call.release);
    // SAFETY: `_exit` takes any status and does not return.
    unsafe { libc::_exit(0) }
}
