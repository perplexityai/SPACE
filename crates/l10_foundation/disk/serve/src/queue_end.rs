//! The first failure or end of a queue that nobody asked for ends the process.

use std::convert::Infallible;
use std::fmt::Debug;
use std::future::{Future, pending, poll_fn};
use std::io::Write as _;
use std::pin::pin;
#[cfg(target_os = "linux")]
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::task::Poll;
use std::time::Duration;
#[cfg(any(target_os = "linux", test))]
use std::time::Instant;

#[cfg(target_os = "linux")]
use pplx_space_ublk_transport::{
    CtrlPort, DevError, QueueEnd, QueueWorkError, QueueWorkers, ServeFailure, ServeFailureKind,
    Started, UVMUblkDev, UVMUblkTarget,
};
use tokio::sync::watch;

/// The exit code of a process that ended while its device still stands. It
/// means nothing else.
pub const DEVICE_STANDS_EXIT_CODE: u8 = 75;

/// How long a stop has for the look at the queues and for another process to
/// stop the device. A queue waits up to 10 s for blocking work at its end, and
/// this is three times that.
pub const STOP_LIMIT: Duration = Duration::from_secs(30);

/// What `start` and `resume` have beyond the limit of the transport before the
/// process ends. The transport gives its own error at its limit, so this only
/// ends a call that the transport cannot: one that is blocked, as in a log.
#[cfg(target_os = "linux")]
const START_MARGIN: Duration = Duration::from_secs(1);

/// The longest wait that is timed: more would overflow the clock.
#[cfg(target_os = "linux")]
const LONGEST_WAIT: Duration = Duration::from_secs(u32::MAX as u64);

/// How long the process waits for its last line to be written.
const REPORT_LIMIT: Duration = Duration::from_millis(500);

/// Set by the first call that ends the process.
static ENDING: AtomicBool = AtomicBool::new(false);

/// The end of one queue of a device.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EndedQueue {
    pub qid: u16,
    /// What the queue gave, for the last line of the process.
    pub how: String,
}

/// A device whose queues fail, and end one at a time.
pub trait QueueEnds {
    /// What a queue tells of its failure.
    type Failure: Debug;

    /// The first failure of a queue: `None` until there is one, then that one
    /// for ever. A queue can fail and go on, so this is not told by
    /// [`Self::next_queue_end`].
    fn failures(&self) -> watch::Receiver<Option<Self::Failure>>;

    /// Waits until a queue has ended that this has not given yet. A queue that
    /// ended before the call is given at once. `None` when no queue is left to
    /// give. A wait that is dropped loses nothing.
    fn next_queue_end(&mut self) -> impl Future<Output = Option<EndedQueue>>;
}

#[cfg(target_os = "linux")]
impl<T, P, W> QueueEnds for UVMUblkDev<T, P, W>
where
    T: UVMUblkTarget,
    P: CtrlPort,
    W: QueueWorkers<T>,
{
    type Failure = ServeFailure;

    fn failures(&self) -> watch::Receiver<Option<ServeFailure>> {
        UVMUblkDev::failures(self)
    }

    async fn next_queue_end(&mut self) -> Option<EndedQueue> {
        let (qid, end) = UVMUblkDev::next_queue_end(self).await?;
        Some(EndedQueue {
            qid,
            how: format!("{end:?}"),
        })
    }
}

/// A device that another process stops and deletes. The serving process does
/// neither: a stop of its own device can hang for ever.
#[cfg(target_os = "linux")]
pub trait AwaitStop {
    /// Waits until the device is stopped and its queues have ended.
    fn stopped(self) -> impl Future<Output = Result<(), DevError>>;
}

#[cfg(target_os = "linux")]
impl<T, P, W> AwaitStop for UVMUblkDev<T, P, W>
where
    T: UVMUblkTarget,
    P: CtrlPort,
    W: QueueWorkers<T>,
{
    async fn stopped(mut self) -> Result<(), DevError> {
        let failures = self.failures();
        clean_stop(failures, self.wait_stop_and_close(STOP_LIMIT)).await
    }
}

/// What a wait for the stop gave, judged. The stop is clean only when every
/// queue ended with no slot lost and no panic, and no failure was recorded.
/// The wait can give the ends and leave a failure unread: a queue can tell it
/// after the wait last looked, and before its end is taken.
#[cfg(target_os = "linux")]
async fn clean_stop(
    failures: watch::Receiver<Option<ServeFailure>>,
    wait: impl Future<Output = Result<Vec<Result<QueueEnd, QueueWorkError>>, DevError>>,
) -> Result<(), DevError> {
    let ends = wait.await?;
    // Read after the ends: a queue tells its failure before its end.
    if let Some(failure) = failures.borrow().clone() {
        return Err(DevError::ServeFailed(failure));
    }
    for (qid, end) in (0u16..).zip(&ends) {
        let kind = match end {
            Ok(end) if end.panicked > 0 => ServeFailureKind::Panic,
            Ok(end) if !end.failed.is_empty() => ServeFailureKind::Slot,
            Ok(_) => continue,
            Err(QueueWorkError::Queue(_)) => ServeFailureKind::Setup,
            Err(QueueWorkError::NoResult) => ServeFailureKind::WorkerLost,
            Err(QueueWorkError::EndNotKnown) => ServeFailureKind::EndNotKnown,
        };
        return Err(DevError::ServeFailed(ServeFailure {
            qid,
            tag: None,
            kind,
            cause: format!("{end:?}"),
        }));
    }
    Ok(())
}

/// The call on a device that gave an error.
#[cfg(target_os = "linux")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeviceCall {
    Build,
    Start,
    /// `recover` and the `resume` after it: the device was there before.
    Recover,
    Stop,
}

/// Ends the process with [`DEVICE_STANDS_EXIT_CODE`] unless `error` of `call`
/// is one of the few that say that no device is left. Every other error, also
/// one that the transport adds later, is taken to say that it still stands.
#[cfg(target_os = "linux")]
pub fn end_process_if_device_stands(call: DeviceCall, error: &DevError) {
    let no_device = matches!(
        (call, error),
        (
            DeviceCall::Build,
            DevError::OpenCdev { .. } | DevError::NoTarget
        )
    );
    if !no_device {
        end_process(&device_stands(call, error));
    }
    wait_if_ending();
}

#[cfg(target_os = "linux")]
fn device_stands(call: DeviceCall, error: &DevError) -> String {
    format!("the device still stands after {call:?}: {error}")
}

#[cfg(target_os = "linux")]
impl<T, P, W> ServingDevice<UVMUblkDev<T, P, W>>
where
    T: UVMUblkTarget,
    P: CtrlPort,
    W: QueueWorkers<T>,
{
    /// Starts `device` and takes it as serving. An error of the start, or a
    /// failure that a queue has told by its end, ends the process.
    ///
    /// It sets the panic hook of the process before any queue worker exists,
    /// and the hook stays for as long as the process runs. It blocks its thread
    /// as [`UVMUblkDev::start`] does. A drop of this future once it has been
    /// polled, before it is ready, ends the process. So does a start that has
    /// no end 1 s after `limit`, also one that blocks its thread.
    pub async fn start(device: UVMUblkDev<T, P, W>, limit: Duration) -> (Self, Started) {
        let within = limit.saturating_add(START_MARGIN);
        let (serving, started) =
            Self::start_within(device, within, async |device| device.start(limit).await).await;
        match started {
            Ok(started) => (serving, started),
            Err(error) => end_process(&device_stands(DeviceCall::Start, &error)),
        }
    }

    /// As [`Self::start`], for a recovered device, with
    /// [`UVMUblkDev::resume`].
    pub async fn resume(device: UVMUblkDev<T, P, W>, limit: Duration) -> Self {
        let within = limit.saturating_add(START_MARGIN);
        let (serving, resumed) =
            Self::start_within(device, within, async |device| device.resume(limit).await).await;
        match resumed {
            Ok(()) => serving,
            Err(error) => end_process(&device_stands(DeviceCall::Recover, &error)),
        }
    }
}

/// The deadline of a wait, decided once: either the wait ended before it, or
/// the limit ends the process.
#[cfg(any(target_os = "linux", test))]
struct Deadline {
    at: Instant,
    decided: AtomicBool,
}

#[cfg(any(target_os = "linux", test))]
impl Deadline {
    fn new(at: Instant) -> Self {
        Self {
            at,
            decided: AtomicBool::new(false),
        }
    }

    /// The wait ended at `now`. True only when that is before the deadline and
    /// the limit has not decided first; the limit then never does.
    fn met(&self, now: Instant) -> bool {
        now < self.at && !self.decided.swap(true, Ordering::SeqCst)
    }

    /// The deadline has passed. True unless the wait met it.
    fn missed(&self) -> bool {
        !self.decided.swap(true, Ordering::SeqCst)
    }
}

/// A limit on a wait: the process ends at it unless [`Self::met`] is called
/// before. A thread watches the time, so a wait that blocks its caller is ended
/// too. A drop does not call the thread off.
#[cfg(target_os = "linux")]
struct Limit {
    what: &'static str,
    limit: Duration,
    deadline: Arc<Deadline>,
    done: mpsc::Sender<()>,
}

#[cfg(target_os = "linux")]
impl Limit {
    fn set(what: &'static str, limit: Duration) -> Self {
        let limit = limit.min(LONGEST_WAIT);
        let deadline = Arc::new(Deadline::new(Instant::now() + limit));
        let (done, ended) = mpsc::channel::<()>();
        let watched = Arc::clone(&deadline);
        let watcher = std::thread::Builder::new().spawn(move || {
            let left = || watched.at.saturating_duration_since(Instant::now());
            match ended.recv_timeout(left()) {
                Ok(()) => return,
                // The wait was dropped with no end.
                Err(mpsc::RecvTimeoutError::Disconnected) => std::thread::sleep(left()),
                Err(mpsc::RecvTimeoutError::Timeout) => {}
            }
            if watched.missed() {
                end_process_at_limit(what, limit);
            }
        });
        if let Err(error) = watcher {
            end_process(&format!(
                "no thread watches the wait for the {what}: {error}"
            ));
        }
        Self {
            what,
            limit,
            deadline,
            done,
        }
    }

    /// The wait has ended. It does not return at or after the deadline.
    fn met(self) {
        // The thread can be writing why it ends the process, with the exit
        // still to come: a late end must not return.
        if !self.deadline.met(Instant::now()) {
            end_process_at_limit(self.what, self.limit);
        }
        // It fails only when the thread is gone, and then nothing is left to
        // call off.
        let _ = self.done.send(());
    }
}

#[cfg(target_os = "linux")]
fn end_process_at_limit(what: &str, limit: Duration) -> ! {
    end_process(&format!(
        "the wait for the {what} had no end within {limit:?}"
    ))
}

/// Waits for the stop of the device. A wait that fails or does not end before
/// `limit` is up ends the process, and this then never returns. A wait that is
/// dropped still ends the process at the limit: see [`Limit`].
#[cfg(target_os = "linux")]
async fn wait_within(device: impl AwaitStop, limit: Duration) {
    let limit = Limit::set("stop", limit);
    let stopped = device.stopped().await;
    if let Err(error) = &stopped {
        end_process_if_device_stands(DeviceCall::Stop, error);
    }
    limit.met();
    wait_if_ending();
}

#[cfg(target_os = "linux")]
impl<Q: QueueEnds> ServingDevice<Q> {
    /// [`Self::start_with`], ended with the process if it has no end `within`.
    async fn start_within<R>(
        device: Q,
        within: Duration,
        start: impl AsyncFnOnce(&mut Q) -> R,
    ) -> (Self, R) {
        let limit = Limit::set("start of the queues", within);
        let started = Self::start_with(device, start).await;
        limit.met();
        started
    }
}

/// The hand over for the stop and the wait for it, as one wait: one limit then
/// covers both.
#[cfg(target_os = "linux")]
struct HandOverAndWait<Q: QueueEnds>(ServingDevice<Q>);

#[cfg(target_os = "linux")]
impl<Q: QueueEnds + AwaitStop> AwaitStop for HandOverAndWait<Q> {
    async fn stopped(self) -> Result<(), DevError> {
        self.0.into_stopping().await.stopped().await
    }
}

#[cfg(target_os = "linux")]
impl<Q: QueueEnds + AwaitStop> ServingDevice<Q> {
    /// The asked stop: a last look at the queues, where one that has failed or
    /// ended ends the process, then the wait for another process to stop the
    /// device, both within [`STOP_LIMIT`]. It returns only when the device is
    /// stopped, and only if the wait ended before the limit. That process
    /// deletes it after this one ends.
    ///
    /// The device is not handed out before it is stopped, so that no caller can
    /// drop it while it stands:
    ///
    /// ```compile_fail,E0624
    /// use pplx_space_disk_serve::{QueueEnds, ServingDevice};
    ///
    /// async fn take<Q: QueueEnds>(serving: ServingDevice<Q>) -> Q {
    ///     serving.into_stopping().await
    /// }
    /// ```
    ///
    /// A drop of this future once it has been polled, before it is ready, ends
    /// the process at once: a caller that went on could end with success while
    /// the device stands.
    pub async fn stop(self) {
        self.stop_within(STOP_LIMIT).await;
    }

    /// [`Self::stop`] with its limit given, so that a test can use a short one.
    async fn stop_within(self, limit: Duration) {
        // The guard is declared after the wait, so a drop ends the process
        // before anything of the wait or of the device is dropped.
        let wait = pin!(wait_within(HandOverAndWait(self), limit));
        let mut whole = WholeStop(false);
        wait.await;
        whole.0 = true;
    }
}

/// A started device that nobody has asked to stop. Any failure or end of a
/// queue here ends the process. On Linux, `stop` asks for the stop, so the ends
/// that the stop causes are not taken for failures. A drop of this value, also
/// inside a call that was never polled, ends the process.
///
/// The process ends with [`DEVICE_STANDS_EXIT_CODE`] and nothing of it runs
/// further: no destructor, so nothing deletes the device, and no exit handler,
/// which could wait for a lock that a stuck thread holds. A thread that the
/// system cannot interrupt still delays the end of the process.
///
/// Any panic in the process ends it the same way from before the start of the
/// queues on, also one that would be caught.
#[must_use = "a queue failure or end is only acted on through this value"]
pub struct ServingDevice<Q: QueueEnds> {
    /// First, so that the process ends before anything else here is dropped.
    stop: StopAsked,
    device: Q,
    failures: watch::Receiver<Option<Q::Failure>>,
}

impl<Q: QueueEnds> ServingDevice<Q> {
    /// Runs `start`, which starts the queues of `device`. The panic hook is set
    /// and the failures are subscribed to before it, and a failure that was
    /// told by its end ends the process. It does not return once the process is
    /// ending.
    #[cfg_attr(
        not(any(target_os = "linux", test)),
        expect(dead_code, reason = "a ublk device exists only on Linux")
    )]
    async fn start_with<R>(mut device: Q, start: impl AsyncFnOnce(&mut Q) -> R) -> (Self, R) {
        exit_on_panic(write_stderr);
        let failures = device.failures();
        let started = {
            // The guard is declared after the start, so a drop ends the
            // process before anything of the start or of the device is dropped.
            let start = pin!(start(&mut device));
            let mut whole = WholeStart(false);
            let started = start.await;
            whole.0 = true;
            started
        };
        let serving = Self {
            stop: StopAsked(false),
            device,
            failures,
        };
        serving.end_process_if_failed();
        (serving, started)
    }

    pub fn device(&self) -> &Q {
        &self.device
    }

    /// Ends the process for a failure that was told. Also does not return when
    /// the process is already ending: a return would let the caller report a
    /// success.
    fn end_process_if_failed(&self) {
        if let Some(failure) = self.failures.borrow().as_ref() {
            end_process(&format!("a queue failed: {failure:?}"));
        }
        wait_if_ending();
    }

    /// Waits for the first failure or end of a queue and ends the process. It
    /// does not return. The wait can be dropped, for a signal to stop, and
    /// called again.
    pub async fn end_process_on_first_queue_end(&mut self) -> Infallible {
        let failures = &mut self.failures;
        let mut failed = pin!(async {
            match failures.wait_for(Option::is_some).await {
                Ok(failure) => format!("a queue failed: {:?}", *failure),
                // Every worker has ended: the ends say so.
                Err(_) => pending().await,
            }
        });
        let mut ended = pin!(self.device.next_queue_end());
        let why = poll_fn(|cx| {
            // First: a queue tells its failure before its end.
            if let Poll::Ready(why) = failed.as_mut().poll(cx) {
                return Poll::Ready(why);
            }
            ended.as_mut().poll(cx).map(ended_because)
        })
        .await;
        end_process(&why)
    }

    /// Gives the device for the stop. A queue that has failed or ended by now
    /// ends the process instead. One that ends between this look and the stop
    /// of the device is not told apart from the ends that the stop causes. It
    /// does not return once the process is ending. It has no time limit of its
    /// own: `stop` gives it one.
    #[cfg_attr(
        not(any(target_os = "linux", test)),
        expect(dead_code, reason = "only a stop takes the device back")
    )]
    async fn into_stopping(mut self) -> Q {
        let ended = {
            // Unconstrained: a task that has used up its share of the runtime
            // would be told "not yet" for a queue that has ended.
            let mut look = pin!(tokio::task::unconstrained(self.device.next_queue_end()));
            poll_fn(|cx| Poll::Ready(look.as_mut().poll(cx))).await
        };
        // After the look: a queue tells its failure before its end.
        self.end_process_if_failed();
        if let Poll::Ready(ended) = ended {
            end_process(&ended_because(ended));
        }
        self.stop.0 = true;
        self.device
    }
}

/// Why an end of a queue, or no queue left to end, ends the process.
fn ended_because(ended: Option<EndedQueue>) -> String {
    match ended {
        Some(ended) => format!("queue {} ended: {}", ended.qid, ended.how),
        None => "no queue is running".to_owned(),
    }
}

/// Ends the process if a serving device is dropped before its stop was asked:
/// nobody would watch its queues from then on.
struct StopAsked(bool);

impl Drop for StopAsked {
    fn drop(&mut self) {
        if !self.0 {
            end_process("the serving device was dropped with no stop asked");
        }
    }
}

/// Ends the process if it is dropped before the start of the queues has ended:
/// workers can run by then, and nobody would watch for their failures.
struct WholeStart(bool);

impl Drop for WholeStart {
    fn drop(&mut self) {
        if !self.0 {
            end_process("the start of the queues was dropped before its end");
        }
    }
}

/// Ends the process if it is dropped before the stop has ended. The thread of
/// the limit goes with a process that ends before the limit.
#[cfg(target_os = "linux")]
struct WholeStop(bool);

#[cfg(target_os = "linux")]
impl Drop for WholeStop {
    fn drop(&mut self) {
        if !self.0 {
            end_process("the stop was dropped before its end");
        }
    }
}

/// The hook runs before anything is unwound, and does not return.
fn exit_on_panic(write: fn(&str)) {
    std::panic::set_hook(Box::new(move |panic| {
        end_process_by(&panic.to_string(), write)
    }));
}

fn end_process(why: &str) -> ! {
    end_process_by(why, write_stderr)
}

/// The first caller writes why and ends the process. A later one, which can be
/// the thread that writes, waits for that end.
fn end_process_by(why: &str, write: fn(&str)) -> ! {
    if ENDING.swap(true, Ordering::SeqCst) {
        wait_for_the_end();
    }
    report(format!("ending the process: {why}"), write);
    // SAFETY: `_exit` takes any status, does not return and runs no code of
    // this process before the process ends.
    unsafe { libc::_exit(i32::from(DEVICE_STANDS_EXIT_CODE)) }
}

/// Does not return when the process is ending. A panic on another thread can be
/// writing why it ends the process, with the exit still to come: a return then
/// would let the caller end with success.
pub(crate) fn wait_if_ending() {
    if ENDING.load(Ordering::SeqCst) {
        wait_for_the_end();
    }
}

/// For a thread that must not go on while another one ends the process.
fn wait_for_the_end() -> ! {
    loop {
        std::thread::park();
    }
}

/// Writes from a thread of its own, so that a full pipe, a held lock of stderr
/// or a panic of the write cannot keep the process alive.
fn report(line: String, write: fn(&str)) {
    let (done, written) = mpsc::channel();
    let writer = std::thread::Builder::new().spawn(move || {
        write(&line);
        let _ = done.send(());
    });
    if writer.is_ok() {
        let _ = written.recv_timeout(REPORT_LIMIT);
    }
}

fn write_stderr(line: &str) {
    // There is nowhere else to say that the line was not written.
    drop(writeln!(std::io::stderr(), "{line}"));
}

#[cfg(test)]
mod tests;
