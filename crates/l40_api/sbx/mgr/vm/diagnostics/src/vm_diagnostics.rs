//! Firecracker's and the guest's own diagnostics, made visible on the node.
//!
//! Firecracker runs daemonized in its jail and spaced runs inside the guest;
//! neither writes anywhere a log or metrics collector reads. sandbox-manager
//! reads both and re-emits them, tagged with the sandbox:
//!
//! - Firecracker's metrics flushes, from a FIFO node-manager creates in the
//!   jail, become the node-wide `sandbox.firecracker.*` metrics.
//! - Firecracker's ERROR log lines, from its file or FIFO, are re-logged
//!   here with `sandbox_id`. WARN, INFO and DEBUG lines are not;
//!   the watchdog can still include them in a failure-time tail.
//! - spaced's WARN and ERROR callsites arrive on the health probe's Ping and
//!   are re-logged by [`forward_guest_diagnostics`].
//!
//! Firecracker opens its FIFOs non-blocking and drops, and counts, writes
//! the reader has not drained. node-manager puts both FIFOs, or Cloud
//! Hypervisor's output FIFO, on a per-jail tmpfs, so a write never waits on
//! the jail filesystem. The log is read in bounded chunks. Re-logging is
//! rate limited per sandbox, and the metrics carry no sandbox id.
//!
//! Each running VM has one task, which reads its metrics FIFO without the
//! blocking pool. Every log is tailed by one shared poll: each tick, and
//! promptly after an attach, a single blocking job reads every attached
//! sandbox's log in turn, so the number of VMs never adds blocking threads.

mod firecracker_log;
mod firecracker_metrics;
mod guest;

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use pplx_space_host_layout::paths::{
    CLOUD_HYPERVISOR_OUTPUT_FIFO, CLOUD_HYPERVISOR_PIPE_DIR, FIRECRACKER_LOG_FIFO,
    FIRECRACKER_LOG_FILE, FIRECRACKER_METRICS_FIFO, FIRECRACKER_PIPE_DIR,
    cloud_hypervisor_jail_root, jail_root,
};
use tokio::sync::Notify;
use tokio::time::Instant;
use tokio_util::sync::{CancellationToken, DropGuard};
use tokio_util::task::AbortOnDropHandle;

pub use guest::{RestoredGuests, forward_guest_diagnostics};

/// The metrics FIFO and log of one launch. node-manager creates the log FIFO
/// last, so only a complete pipe directory has it, and both outputs follow it.
/// `None` when that FIFO cannot be looked up or opened: nothing is registered,
/// so the next attach of the same process retries it.
fn outputs(
    jail_root: &Path,
    started_at: SystemTime,
) -> Option<(Option<PathBuf>, firecracker_log::LogTail)> {
    let pipes = jail_root.join(FIRECRACKER_PIPE_DIR);
    let log_fifo = pipes.join(FIRECRACKER_LOG_FIFO);
    if !log_fifo.try_exists().ok()? {
        let log = jail_root.join(FIRECRACKER_LOG_FILE);
        let tail = firecracker_log::LogTail::new(log, started_at);
        return Some((Some(jail_root.join(FIRECRACKER_METRICS_FIFO)), tail));
    }
    let tail = firecracker_log::LogTail::firecracker_pipe(log_fifo, started_at)?;
    Some((Some(pipes.join(FIRECRACKER_METRICS_FIFO)), tail))
}

/// Cloud Hypervisor's output, read only from the pipe directory: without it,
/// its log is a root-only file. It has no metrics FIFO.
fn cloud_hypervisor_outputs(
    sandbox_id: &str,
    started_at: SystemTime,
) -> Option<(Option<PathBuf>, firecracker_log::LogTail)> {
    let fifo = cloud_hypervisor_jail_root(sandbox_id)
        .join(CLOUD_HYPERVISOR_PIPE_DIR)
        .join(CLOUD_HYPERVISOR_OUTPUT_FIFO);
    if !fifo.exists() {
        return None;
    }
    firecracker_log::LogTail::unparsed_pipe(fifo, started_at).map(|tail| (None, tail))
}

/// A log pipe's retained bytes, by who can write them.
#[derive(Debug, PartialEq, Eq)]
pub enum PipeTail {
    /// Firecracker's own log.
    Firecracker(Vec<u8>),
    /// Cloud Hypervisor's output, which guest serial output shares.
    GuestWritable(Vec<u8>),
}

/// How often the logs are tailed and a closed metrics FIFO reopened. An attach
/// also wakes the log poll, so a new sandbox's log is read without waiting.
const POLL_INTERVAL: Duration = Duration::from_secs(2);

/// The per-sandbox output readers: a metrics task per running Firecracker
/// process, and one poll of all their logs.
pub struct VmOutputReaders {
    /// Logs created before this process started were already read by the
    /// previous sandbox-manager, so tailing them starts at their end.
    started_at: SystemTime,
    /// Owned by these readers and cancelled when they are dropped, so a log
    /// poll's blocking job, which aborting its task cannot stop, stops too.
    shutdown: CancellationToken,
    readers: Arc<Mutex<HashMap<String, Reader>>>,
    /// Wakes the log poll for a new attachment. Wakes coalesce: a burst of
    /// attaches still runs one job at a time.
    attached: Arc<Notify>,
    _log_poll: AbortOnDropHandle<()>,
    _cancel_on_drop: DropGuard,
}

impl std::fmt::Debug for VmOutputReaders {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VmOutputReaders").finish_non_exhaustive()
    }
}

struct Reader {
    runtime_pid: u32,
    log: Arc<LogRegistration>,
    _metrics: Option<AbortOnDropHandle<()>>,
}

impl Drop for Reader {
    /// Detached or replaced: a log poll that already copied this registration
    /// may still finish a read it started, but once this returns it never
    /// re-logs a line or advances the tail for a reader that is gone. Waits at
    /// most for an in-memory accept, never for I/O.
    fn drop(&mut self) {
        *lock(&self.log.retired) = true;
    }
}

/// One attachment's log, shared with the log poll's copy of the attachments.
struct LogRegistration {
    /// The admission lock: set under it on retirement, and held by the poll
    /// while it accepts a read, never while it reads.
    retired: Mutex<bool>,
    /// Only the log poll waits for this lock. Evidence collection tries it once.
    state: Mutex<VmLog>,
}

impl LogRegistration {
    fn poll(&self) {
        let mut state = lock(&self.state);
        if *lock(&self.retired) {
            return;
        }
        let Some(read) = state.tail.read() else {
            return;
        };
        self.admit(&mut state, read);
    }

    /// Accept `read` unless the registration was retired since: the read may
    /// have raced a detach or a replace. Never forward the retired VM's bytes.
    fn admit(&self, state: &mut VmLog, read: firecracker_log::LogRead) {
        let retired = lock(&self.retired);
        if *retired {
            return;
        }
        let VmLog {
            sandbox_id,
            tail,
            budget,
        } = state;
        tail.accept_read(read, sandbox_id, budget);
    }
}

struct VmLog {
    sandbox_id: String,
    tail: firecracker_log::LogTail,
    budget: LogBudget,
}

impl VmOutputReaders {
    pub fn new(shutdown: CancellationToken) -> Self {
        let shutdown = shutdown.child_token();
        let readers = Arc::new(Mutex::new(HashMap::new()));
        let attached = Arc::new(Notify::new());
        let log_poll = tokio::spawn(poll_logs(
            Arc::clone(&readers),
            Arc::clone(&attached),
            shutdown.clone(),
        ));
        Self {
            started_at: SystemTime::now(),
            _cancel_on_drop: shutdown.clone().drop_guard(),
            shutdown,
            readers,
            attached,
            _log_poll: AbortOnDropHandle::new(log_poll),
        }
    }

    /// Start reading a sandbox's VMM outputs. A sandbox already read for the
    /// same VMM process keeps its reader; a new process (a restart or a
    /// restore) gets a fresh one, and its log is read without waiting for the
    /// next tick. A sandbox with no readable output on this host has nothing
    /// to read.
    pub async fn attach(&self, sandbox_id: &str, runtime_pid: Option<u32>) {
        let Some(runtime_pid) = runtime_pid else {
            return;
        };
        let jail_root = jail_root(sandbox_id);
        let id = sandbox_id.to_string();
        let started_at = self.started_at;
        let prepared = tokio::task::spawn_blocking(move || {
            if jail_root.is_dir() {
                outputs(&jail_root, started_at)
            } else {
                cloud_hypervisor_outputs(&id, started_at)
            }
        })
        .await;
        let prepared = prepared.unwrap_or_else(|error| {
            tracing::warn!(sandbox_id, %error, "could not attach VM diagnostics");
            None
        });
        self.register(sandbox_id, runtime_pid, prepared);
    }

    /// [`Self::attach`] for a jail that exists at `jail_root`. Opens the log
    /// pipe synchronously; production async callers use [`Self::attach`].
    pub fn attach_at(&self, sandbox_id: &str, runtime_pid: u32, jail_root: PathBuf) {
        let prepared = outputs(&jail_root, self.started_at);
        self.register(sandbox_id, runtime_pid, prepared);
    }

    /// A bounded snapshot, never a second consumer of the pipe. Do not wait
    /// behind a regular file read on the shared poll.
    pub fn pipe_tail(&self, sandbox_id: &str, runtime_pid: u32) -> Option<PipeTail> {
        let log = {
            let readers = lock(&self.readers);
            let reader = readers.get(sandbox_id)?;
            if reader.runtime_pid != runtime_pid {
                return None;
            }
            Arc::clone(&reader.log)
        };
        let state = log.state.try_lock().ok()?;
        if *lock(&log.retired) {
            return None;
        }
        state.tail.pipe_tail()
    }

    fn register(
        &self,
        sandbox_id: &str,
        runtime_pid: u32,
        prepared: Option<(Option<PathBuf>, firecracker_log::LogTail)>,
    ) {
        let mut readers = lock(&self.readers);
        if readers
            .get(sandbox_id)
            .is_some_and(|reader| reader.runtime_pid == runtime_pid)
        {
            return;
        }
        // A new process retires the previous one's reader even when its own
        // outputs cannot be read.
        let Some((metrics, tail)) = prepared else {
            readers.remove(sandbox_id);
            return;
        };
        let metrics = metrics.map(|fifo| {
            AbortOnDropHandle::new(tokio::spawn(read_metrics(
                fifo,
                self.shutdown.child_token(),
            )))
        });
        let log = VmLog {
            sandbox_id: sandbox_id.to_string(),
            tail,
            budget: LogBudget::new(),
        };
        readers.insert(
            sandbox_id.to_string(),
            Reader {
                runtime_pid,
                log: Arc::new(LogRegistration {
                    retired: Mutex::new(false),
                    state: Mutex::new(log),
                }),
                _metrics: metrics,
            },
        );
        drop(readers);
        self.attached.notify_one();
    }

    /// The registration a log poll would copy for `sandbox_id`.
    #[cfg(test)]
    fn registration(&self, sandbox_id: &str) -> Arc<LogRegistration> {
        Arc::clone(&lock(&self.readers)[sandbox_id].log)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn is_attached(&self, sandbox_id: &str) -> bool {
        lock(&self.readers).contains_key(sandbox_id)
    }

    pub fn detach(&self, sandbox_id: &str) {
        lock(&self.readers).remove(sandbox_id);
    }

    /// One tick's log poll, run on the caller's thread.
    #[cfg(test)]
    fn poll_logs_now(&self) {
        poll_each_log(&attached_logs(&self.readers), &self.shutdown);
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

async fn read_metrics(fifo: PathBuf, shutdown: CancellationToken) {
    let mut metrics = firecracker_metrics::MetricsReader::new(fifo);
    let mut tick = tokio::time::interval(POLL_INTERVAL);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            biased;
            () = shutdown.cancelled() => return,
            () = metrics.read_available() => {}
            _ = tick.tick() => metrics.reopen_if_closed(),
        }
    }
}

/// Tail every attached log once per tick, and after an attach, in one
/// blocking job. The next job waits for the last, so this poll never holds
/// more than one blocking thread; attaches during a job wake it once more.
async fn poll_logs(
    readers: Arc<Mutex<HashMap<String, Reader>>>,
    attached: Arc<Notify>,
    shutdown: CancellationToken,
) {
    let mut tick = tokio::time::interval(POLL_INTERVAL);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            biased;
            () = shutdown.cancelled() => return,
            _ = tick.tick() => {}
            () = attached.notified() => {}
        }
        let logs = attached_logs(&readers);
        if logs.is_empty() {
            continue;
        }
        let job_shutdown = shutdown.clone();
        let job = tokio::task::spawn_blocking(move || poll_each_log(&logs, &job_shutdown));
        tokio::select! {
            biased;
            () = shutdown.cancelled() => return,
            _ = job => {}
        }
    }
}

/// The attached logs, taken without holding the readers' lock past the copy.
fn attached_logs(readers: &Mutex<HashMap<String, Reader>>) -> Vec<Arc<LogRegistration>> {
    lock(readers)
        .values()
        .map(|reader| Arc::clone(&reader.log))
        .collect()
}

/// A log that is missing, unreadable or not a regular file is skipped until
/// the next tick; the others are still read. A registration detached or
/// replaced since the copy re-logs nothing: its reader is gone, and a
/// replacement reads the path itself.
fn poll_each_log(logs: &[Arc<LogRegistration>], shutdown: &CancellationToken) {
    for log in logs {
        if shutdown.is_cancelled() {
            return;
        }
        log.poll();
    }
}

/// A sandbox's allowance of re-logged Firecracker lines: a burst of
/// [`LogBudget::BURST`], then one line per [`LogBudget::REFILL`]. Lines past
/// it are counted, and the next logged line reports how many were skipped.
struct LogBudget {
    tokens: u32,
    refilled_at: Instant,
    suppressed: u64,
}

impl LogBudget {
    const BURST: u32 = 20;
    const REFILL: Duration = Duration::from_secs(15);

    fn new() -> Self {
        Self {
            tokens: Self::BURST,
            refilled_at: Instant::now(),
            suppressed: 0,
        }
    }

    /// `Some(suppressed since the last logged line)` when this line may be
    /// logged, `None` when it is over budget.
    fn admit(&mut self) -> Option<u64> {
        let now = Instant::now();
        let earned = now.duration_since(self.refilled_at).as_secs() / Self::REFILL.as_secs();
        if earned > 0 {
            self.tokens = self
                .tokens
                .saturating_add(u32::try_from(earned).unwrap_or(u32::MAX))
                .min(Self::BURST);
            self.refilled_at = now;
        }
        if self.tokens == 0 {
            self.suppressed = self.suppressed.saturating_add(1);
            return None;
        }
        self.tokens -= 1;
        Some(std::mem::take(&mut self.suppressed))
    }
}

/// Untrusted text made fit to log: at most `max` bytes, cut on a character
/// boundary, with control characters replaced. Firecracker's lines can carry
/// guest-written values, and the guest's strings are the guest's.
fn sanitized(text: &str, max: usize) -> String {
    let mut end = text.len().min(max);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text.get(..end)
        .unwrap_or_default()
        .chars()
        .map(|c| if c.is_control() { '\u{fffd}' } else { c })
        .collect()
}

#[cfg(test)]
mod tests;
