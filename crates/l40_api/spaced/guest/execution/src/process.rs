use super::*;
use crate::filesystem::map_io_error;
use crate::guest_path;
use crate::idempotency::{
    IdempotencyLookup, IdempotencyOperation, IdempotencyRecord, require_idempotency_key,
};
use crate::identity::GuestAccount;
use dashmap::DashMap;
use pplx_space_guest_process::{GuestUserName, ProcessCommand, ProcessId, ProcessSignal};
use pplx_space_pii::Pii;
pub(crate) use pplx_space_spaced_guest_protocol::proto::operations::{
    DispatchClosure, ProcessDispatch,
};
use std::os::fd::{AsFd, AsRawFd, OwnedFd};
use std::sync::Weak;
use std::sync::atomic::{AtomicU64, Ordering};
use std::{collections::VecDeque, io};
use tokio::io::AsyncRead;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError};

use pplx_space_pty as pty;
#[cfg(not(target_os = "linux"))]
use pplx_space_pty::PTY_INHERITANCE_LOCK;
use pplx_space_pty::{configure_child_pty, open_pty_pair, set_winsize};
use pty::PtyIo;
mod spawn_stage;
pub(crate) use spawn_stage::SpawnProgress;
use spawn_stage::SpawnStage;

pub(crate) const DEFAULT_LOGIN_PATH: &str =
    "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin";
const DEFAULT_PTY_ROWS: u32 = 24;
const DEFAULT_PTY_COLS: u32 = 80;

// Charge payloads and event storage, including each repeated process ID: tiny
// writes must not turn a bounded output window into millions of allocations.
// The primary attached reader applies backpressure; detached replay stays bounded.
// The total is sized from the guest's memory (see `ProcessOutputBudget`): a
// fixed budget would be 3% of a 2 GiB guest but an eighth of a 512 MiB one.
const PROCESS_OUTPUT_RETENTION_MAX_BYTES: usize = 64 * 1024 * 1024;
const PROCESS_OUTPUT_RETENTION_MIN_BYTES: usize = 16 * 1024 * 1024;
// Process records retain command/env metadata and task-owned descriptors, so
// cap them as well as the output bytes. Completed records are evicted first
// under pressure; if every slot belongs to a running process, admission fails.
const PROCESS_RECORD_LIMIT: usize = 128;
// Ids of completed records evicted under pressure, kept claimed until the
// record's retention would have ended. Past this many, the one whose process
// completed first is forgotten.
const EVICTED_PROCESS_ID_LIMIT: usize = 4_096;
// How long a completed record, and so its exit, stays connectable: a client
// that reattaches after the command ends still reads `process_exited`. Its
// output is released `COMPLETED_PROCESS_OUTPUT_RETENTION` after the exit, so
// finished processes do not hold the shared output budget. The record limit
// above still bounds what is retained.
const COMPLETED_PROCESS_RETENTION: Duration = Duration::from_secs(15 * 60);
// How long a completed record keeps its output. A retried start replays it,
// so this is at least the start's idempotency window. A reconnect that resumes
// from an output cursor also replays it; after this it reads the lagged error.
const COMPLETED_PROCESS_OUTPUT_RETENTION: Duration = IDEMPOTENCY_RECORD_TTL;
// One process retains at most a quarter of the smallest total.
const PROCESS_OUTPUT_RETENTION_BYTES: usize = PROCESS_OUTPUT_RETENTION_MIN_BYTES / 4;

/// How much process output spaced retains, sized from the guest's memory: a
/// thirty-second of it, between 16 and 64 MiB (a 2 GiB guest keeps the full
/// 64 MiB). Half is guaranteed, split evenly across the record slots, so every
/// admitted record keeps a useful stream-sized floor without competing
/// globally; larger replay windows borrow from the shared other half, and
/// exhaustion evicts only that process's older output.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct ProcessOutputBudget {
    guaranteed_per_record: usize,
    shared: usize,
}

impl ProcessOutputBudget {
    pub(super) fn for_guest_memory(mem_total_bytes: Option<u64>) -> Self {
        let total = mem_total_bytes
            .and_then(|bytes| usize::try_from(bytes / 32).ok())
            .map_or(PROCESS_OUTPUT_RETENTION_MAX_BYTES, |total| {
                total.clamp(
                    PROCESS_OUTPUT_RETENTION_MIN_BYTES,
                    PROCESS_OUTPUT_RETENTION_MAX_BYTES,
                )
            });
        let guaranteed_per_record = total / 2 / PROCESS_RECORD_LIMIT;
        Self {
            guaranteed_per_record,
            shared: total - guaranteed_per_record * PROCESS_RECORD_LIMIT,
        }
    }

    #[cfg(test)]
    pub(super) fn total(self) -> usize {
        self.guaranteed_per_record * PROCESS_RECORD_LIMIT + self.shared
    }
}

// The default budget's values, for tests written against a registry or
// journal built without a guest size.
#[cfg(test)]
const PROCESS_OUTPUT_GUARANTEED_BYTES: usize =
    PROCESS_OUTPUT_RETENTION_MAX_BYTES / 2 / PROCESS_RECORD_LIMIT;
#[cfg(test)]
const PROCESS_OUTPUT_SHARED_BYTES: usize =
    PROCESS_OUTPUT_RETENTION_MAX_BYTES - PROCESS_RECORD_LIMIT * PROCESS_OUTPUT_GUARANTEED_BYTES;
#[cfg(not(test))]
const PROCESS_OUTPUT_DRAIN_TIMEOUT: Duration = Duration::from_secs(1);
// Tests that wait out the drain hold the descendant open for the whole
// window, so a shorter one still separates a drained exit from a cut one.
#[cfg(test)]
const PROCESS_OUTPUT_DRAIN_TIMEOUT: Duration = Duration::from_millis(200);
const PROCESS_OUTPUT_CURSOR_AHEAD_MESSAGE: &str =
    "process output cursor is past the output the process has written";
const PROCESS_CAPACITY_MESSAGE: &str = "too many retained processes";
// A start phase slower than this is logged with every phase's duration once
// the spawn returns, so a slow start names its cause. The account lookup
// includes its wait for a blocking-pool thread.
const SLOW_START_PHASE: Duration = Duration::from_secs(1);
// The longest a start holds its payload admission. Admission bounds decoded
// start requests, but a start can stall far longer in its account lookup or
// `spawn` under memory pressure, and a same-key retry waits for it holding
// admission of its own. Held past this, a start trades its payload slots for
// a detached-start slot and carries on, so stalled starts cannot refuse every
// later one.
const START_ADMISSION_HOLD_LIMIT: Duration = Duration::from_secs(10);
// How many starts may carry on past the hold limit without payload admission.
// Each still holds its decoded request and, in its lookup or spawn, a thread,
// so this caps what stalled starts can pile up. With every detached slot
// taken, a start keeps its payload slots until one frees.
const DETACHED_START_LIMIT: usize = 8;

/// How long a start may hold its payload admission, and the budget of starts
/// that may carry on without it.
#[derive(Clone, Debug)]
pub(super) struct StartAdmissionBound {
    pub(super) hold_limit: Duration,
    pub(super) detached_starts: Arc<Semaphore>,
}

impl Default for StartAdmissionBound {
    fn default() -> Self {
        Self {
            hold_limit: START_ADMISSION_HOLD_LIMIT,
            detached_starts: Arc::new(Semaphore::new(DETACHED_START_LIMIT)),
        }
    }
}

enum ProcessTimeout {
    Relative(pplx_space_guest_process::ReadyTimeout),
    #[cfg(target_os = "linux")]
    Withdraw(Instant),
}

/// A published process, owned by the start's tracked task until its exit is
/// recorded. The registry's reaper ends its record's retention.
struct ProcessSupervision {
    #[cfg(target_os = "macos")]
    group_failure: Option<CancellationToken>,
    child: OwnedChild,
    output_tasks: VecDeque<ProcessOutputTask>,
    timeout: Option<ProcessTimeout>,
    shutdown: tokio_util::sync::CancellationToken,
    record: Arc<ProcessRecord>,
    process_id: ProcessId,
    pid: u32,
    registry: ProcessRegistry,
    closed: CancellationToken,
}

impl ProcessSupervision {
    async fn run(self) {
        let ProcessSupervision {
            #[cfg(target_os = "macos")]
            group_failure,
            mut child,
            mut output_tasks,
            timeout,
            shutdown,
            record,
            process_id,
            pid,
            registry,
            closed,
        } = self;
        let completion = async {
            // Preserve the leader's identity until descendants have released
            // its output, but stop its execution deadline now. Observation
            // fails only once the runtime's I/O driver is gone.
            #[cfg(target_os = "linux")]
            {
                let exited = child.exit_observer.exited().await;
                exited
                    .map(|()| None)
                    .inspect_err(|error| tracing::warn!(%error, pid, "pidfd observation failed"))
            }
            #[cfg(not(target_os = "linux"))]
            {
                #[cfg(target_os = "macos")]
                if group_failure.is_some() {
                    return child.observe_exit().await.map(|()| None);
                }
                child.wait().await.map(Some)
            }
        };
        let deadline = async {
            match timeout {
                Some(ProcessTimeout::Relative(timeout)) => {
                    tokio::time::sleep(timeout.as_duration()).await
                }
                #[cfg(target_os = "linux")]
                Some(ProcessTimeout::Withdraw(at)) => tokio::time::sleep_until(at.into()).await,
                None => std::future::pending::<()>().await,
            }
        };
        let waited = tokio::select! {
            biased;
            status = completion => Ok(status),
            _ = shutdown.cancelled() => Err(ProcessExitOutcome::Signaled(libc::SIGKILL)),
            _ = deadline => Err(ProcessExitOutcome::TimedOut(libc::SIGKILL)),
        };
        #[cfg(target_os = "linux")]
        if let Some(tree) = &record.tree
            && let Err(error) = tree.drain()
        {
            tracing::warn!(%error, pid, "dispatch tree withdrawal not confirmed");
        }
        let outcome = match waited {
            #[cfg(target_os = "macos")]
            result if group_failure.is_some() => {
                let failure = group_failure.expect("checked above");
                // WNOWAIT still pins the group ID. Never signal a recycled PID.
                if matches!(result, Ok(Err(_))) {
                    failure.cancel();
                    shutdown.cancel();
                } else if let Err(error) = record.signal_handle.terminate_group() {
                    // Darwin may refuse a signal to an already dead leader.
                    // The post-reap existence check below is authoritative.
                    tracing::debug!(%error, pid, "checking group after failed signal");
                }
                let status = child.wait().await;
                let gone = async {
                    while nix::sys::signal::killpg(nix::unistd::Pid::from_raw(pid as i32), None)
                        != Err(nix::errno::Errno::ESRCH)
                    {
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    }
                };
                if status.is_err()
                    || tokio::time::timeout(std::time::Duration::from_secs(2), gone)
                        .await
                        .is_err()
                {
                    failure.cancel();
                    shutdown.cancel();
                }
                if let Err(outcome) = result {
                    record.journal.release_backpressure();
                    outcome
                } else {
                    process_status_outcome(status.ok())
                }
            }
            Ok(Ok(None)) => {
                let drained = tokio::select! {
                    drained = drain_process_output_tasks(
                        &mut output_tasks, &process_id, pid, false,
                    ) => drained,
                    _ = shutdown.cancelled() => false,
                };
                if !drained && let Err(error) = record.signal_handle.terminate_group() {
                    tracing::warn!(%error, pid, "failed to terminate descendants holding output open");
                }
                process_status_outcome(child.wait().await.ok())
            }
            Ok(status) => process_status_outcome(status.ok().flatten()),
            Err(outcome) => {
                record.journal.release_backpressure();
                if let Err(error) = record.signal_handle.terminate_group() {
                    tracing::warn!(%error, pid, "failed to terminate process group");
                }
                if let Err(error) = child.wait().await {
                    tracing::warn!(%error, pid, "failed to reap terminated child");
                }
                outcome
            }
        };

        if !output_tasks.is_empty() {
            tokio::select! {
                _ = drain_process_output_tasks(
                    &mut output_tasks, &process_id, pid, true,
                ) => {},
                _ = shutdown.cancelled() => {
                    record.journal.release_backpressure();
                    drain_process_output_tasks(
                        &mut output_tasks, &process_id, pid, true,
                    ).await;
                },
            }
        }
        let exit = process_exit_event(&process_id, Some(pid), outcome);
        // Completed first, so input that arrives from here on is refused as
        // for an exited process before its descriptors close. Output tasks
        // have ended, so these are the last input descriptors. The signal
        // pidfd stays: a signal racing this exit uses it safely, as a reaped
        // pidfd only reports ESRCH, and the record limit bounds it.
        record.journal.complete(exit);
        record.input.release();
        // Journal eviction cannot own cgroup cleanup. Keep supervision
        // until the last descendant leaves, even after publishing exit.
        #[cfg(target_os = "linux")]
        drain_dispatch_tree(record.tree.as_ref(), &shutdown).await;
        // Release supervisor ownership. Eviction can free this record's
        // permit once any in-flight stdin/control handlers also release it.
        drop(record);
        // The reaped child and its exit observer are no longer needed.
        // Holding them through the retention wait below kept a descriptor
        // per start for that whole window, exhausting the daemon's limit at
        // sustained start rates.
        drop(child);
        // The record stays for `COMPLETED_PROCESS_RETENTION`; the registry's
        // single reaper removes it. Waiting here instead kept this whole task
        // (its future, about 2 KiB) alive for the retention of every start:
        // ~48 MiB at 450 starts/s with a 60 s retention, though at most 128
        // records exist.
        drop(process_id);
        registry.ensure_reaper(closed);
    }
}

/// An admitted start from `begin` until its process is published. The start's
/// tracked owner task runs it, so it completes even if the request goes away.
struct ProcessLaunch {
    command: Command,
    /// What the child's setup recorded, which tells the caller of a failed
    /// spawn which request field to fix.
    spawn_progress: SpawnProgress,
    prepared_pty: Option<PreparedPty>,
    stdin_enabled: bool,
    /// What `list` reports; the pid is filled in once the child exists.
    info: ProcessInfo,
    timeout: Option<ProcessTimeout>,
    process_id: ProcessId,
    spawn_thread: SpawnThread,
    claim: ProcessIdClaim,
    process_reservation: ProcessRecordReservation,
    /// Held until the child is published, or traded for a detached-start
    /// slot at [`START_ADMISSION_HOLD_LIMIT`] while the start carries on.
    start_admission: pplx_space_common_grpc::RequestPermit,
    account_lookup: Duration,
    inner: Arc<crate::execution::ExecutionServiceInner>,
}

/// What the runtime holds of a spawned child besides the child itself: how
/// to signal it and observe its exit, and its pipes.
struct ChildHandles {
    signal_handle: ProcessSignalHandle,
    exit_observer: ProcessExitObserver,
    stdin: Option<tokio::process::ChildStdin>,
    stdout: Option<tokio::process::ChildStdout>,
    stderr: Option<tokio::process::ChildStderr>,
}

impl ChildHandles {
    /// Register `child` with the runtime. The caller keeps the child, and
    /// stops and reaps it when this fails.
    fn adopt(child: &mut std::process::Child) -> io::Result<Self> {
        use tokio::process::{ChildStderr, ChildStdin, ChildStdout};
        let (signal_handle, exit_observer) = ProcessSignalHandle::open(child.id())?;
        Ok(Self {
            signal_handle,
            exit_observer,
            stdin: child.stdin.take().map(ChildStdin::from_std).transpose()?,
            stdout: child.stdout.take().map(ChildStdout::from_std).transpose()?,
            stderr: child.stderr.take().map(ChildStderr::from_std).transpose()?,
        })
    }
}

/// Why a start has no child to supervise.
enum SpawnFailure {
    /// The spawn failed, at or before `exec`: the command did not run.
    Spawn(io::Error),
    /// The command ran, and the runtime could not take its child over. The
    /// spawn thread has killed the child; `reaped` closes once it is reaped.
    Adoption {
        error: io::Error,
        pid: u32,
        reaped: tokio::sync::oneshot::Receiver<std::convert::Infallible>,
    },
}

type SpawnOutcome<C = std::process::Child> =
    (Result<(C, ChildHandles), SpawnFailure>, Option<PreparedPty>);

// Sending a result does not mean the start received it. Return an unclaimed
// child to its spawn thread so waiting never blocks a runtime thread.
struct PendingChild(
    Option<(
        std::process::Child,
        tokio::sync::oneshot::Sender<std::process::Child>,
    )>,
);

impl Drop for PendingChild {
    fn drop(&mut self) {
        if let Some((child, return_child)) = self.0.take() {
            let _ = return_child.send(child);
        }
    }
}

#[cfg(test)]
thread_local! {
    /// Refuses the spawn threads of starts made on this thread, as a guest
    /// out of threads would.
    static REFUSE_SPAWN_THREADS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Fails the adoption of children spawned by starts made on this thread,
    /// as a guest out of descriptors would.
    pub(crate) static REFUSE_ADOPTION: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    pub(crate) static SPAWN_PROBE: std::cell::Cell<Option<std::sync::mpsc::SyncSender<u32>>> = const { std::cell::Cell::new(None) };
}

/// A thread of its own for one start's `spawn`. `spawn` blocks until the
/// child execs, which can take seconds under memory or I/O pressure, so it
/// stays off the runtime threads that serve every other request. Not on the
/// blocking pool: a pool task is queued before its thread exists, and when
/// none can be created `spawn_blocking` panics with the spawn still queued,
/// to run later for a start that has already failed. The thread is created
/// before its start begins, so a guest that cannot create one refuses the
/// start with its key still free for a retry. Dropped before
/// [`SpawnThread::spawn`], the thread ends without spawning anything.
///
/// The child is spawned through std, so the thread holds it from the fork
/// on: no runtime step can fail and leave the command running with no
/// handle. The thread then registers the child with the runtime, and kills
/// and reaps a child that fails that or whose start is gone. Start admission
/// bounds these threads to the concurrent starts, and the record reservation
/// bounds the ones still reaping a child that outlived its kill.
struct SpawnThread {
    handoff: tokio::sync::oneshot::Sender<(Command, Option<PreparedPty>)>,
    outcome: tokio::sync::oneshot::Receiver<SpawnOutcome<PendingChild>>,
}

impl SpawnThread {
    fn start(attached: Option<crate::attached::AttachedSpawn>) -> io::Result<Self> {
        #[cfg(test)]
        if REFUSE_SPAWN_THREADS.get() {
            return Err(io::Error::from_raw_os_error(libc::EAGAIN));
        }
        #[cfg(test)]
        let refuse_adoption = REFUSE_ADOPTION.get();
        #[cfg(test)]
        let probe = SPAWN_PROBE.take();
        let runtime = tokio::runtime::Handle::current();
        let (handoff, handoff_rx) = tokio::sync::oneshot::channel::<(Command, _)>();
        let (outcome_tx, outcome) = tokio::sync::oneshot::channel();
        std::thread::Builder::new()
            .name("spaced-process-spawn".to_string())
            .spawn(move || {
                let _admission = attached;
                let Ok((mut command, prepared_pty)) = handoff_rx.blocking_recv() else {
                    // The start ended before handing over its command.
                    return;
                };
                // The thread owns the executable pin and child setup hooks
                // through exec, even if the caller stops waiting.
                let mut child = match spawn_child(|| command.as_std_mut().spawn()) {
                    Ok(child) => child,
                    Err(error) => {
                        let _ = outcome_tx.send((Err(SpawnFailure::Spawn(error)), prepared_pty));
                        return;
                    }
                };
                drop(command);
                // Adoption registers the child with the runtime.
                let _runtime = runtime.enter();
                let adopted = ChildHandles::adopt(&mut child);
                #[cfg(test)]
                let adopted = adopted.and_then(|handles| {
                    if refuse_adoption {
                        return Err(io::Error::from_raw_os_error(libc::EMFILE));
                    }
                    Ok(handles)
                });
                let (mut child, _reaping) = match adopted {
                    Ok(handles) => {
                        #[cfg(test)]
                        if let Some(probe) = &probe {
                            let _ = probe.send(child.id());
                        }
                        let (return_child, returned) = tokio::sync::oneshot::channel();
                        let pending = PendingChild(Some((child, return_child)));
                        let _ = outcome_tx.send((Ok((pending, handles)), prepared_pty));
                        #[cfg(test)]
                        drop(probe);
                        let Ok(mut child) = returned.blocking_recv() else {
                            return;
                        };
                        kill_spawned_child(&mut child);
                        (child, None)
                    }
                    Err(error) => {
                        let (reaping, reaped) = tokio::sync::oneshot::channel();
                        let pid = child.id();
                        kill_spawned_child(&mut child);
                        let failure = SpawnFailure::Adoption { error, pid, reaped };
                        let _ = outcome_tx.send((Err(failure), prepared_pty));
                        (child, Some(reaping))
                    }
                };
                if let Err(error) = child.wait() {
                    tracing::warn!(%error, "failed to reap a spawned child no start supervises");
                }
            })?;
        Ok(Self { handoff, outcome })
    }

    /// Spawn `command` on the thread. An error once the command is handed
    /// over leaves unknown whether it ran.
    async fn spawn(
        self,
        command: Command,
        prepared_pty: Option<PreparedPty>,
    ) -> Result<SpawnOutcome, Status> {
        self.handoff
            .send((command, prepared_pty))
            .map_err(|_| Status::internal("process spawn thread ended before its command"))?;
        let (result, pty) = self.outcome.await.map_err(|_| {
            Status::internal(
                "process spawn thread ended without a result; whether the command started is unknown",
            )
        })?;
        Ok((
            result.map(|(mut pending, handles)| {
                (pending.0.take().expect("unclaimed child").0, handles)
            }),
            pty,
        ))
    }
}

/// The pipes of a spawned child: stdin, stdout and stderr.
pub(crate) type ChildPipes = (
    Option<tokio::process::ChildStdin>,
    Option<tokio::process::ChildStdout>,
    Option<tokio::process::ChildStderr>,
);

/// Spawn a command whose stdio the caller owns, as a start spawns its own: on
/// a spawn thread, which kills and reaps a child the runtime cannot take
/// over.
pub(crate) async fn spawn_owned(
    command: Command,
    admission: crate::attached::AttachedSpawn,
) -> io::Result<(OwnedChild, ChildPipes)> {
    let (spawned, _) = SpawnThread::start(Some(admission))?
        .spawn(command, None)
        .await
        .map_err(|status| io::Error::other(status.message().to_owned()))?;
    match spawned {
        Ok((child, handles)) => Ok((
            OwnedChild::new(child, handles.exit_observer),
            (handles.stdin, handles.stdout, handles.stderr),
        )),
        Err(SpawnFailure::Spawn(error) | SpawnFailure::Adoption { error, .. }) => Err(error),
    }
}

/// A published process: what its start answers with, and its supervision.
struct LaunchedProcess {
    pid: u32,
    started: ProcessEvent,
    cursor: ProcessJournalCursor,
    supervision: ProcessSupervision,
}

impl ProcessLaunch {
    /// Publish the process and settle the start's idempotent operation with
    /// the outcome, so a same-key retry replays it.
    async fn run(self, operation: IdempotencyOperation) -> Result<LaunchedProcess, Status> {
        let process_id = self.process_id.clone();
        #[cfg(target_os = "linux")]
        let handoff = match (&self.timeout, &self.process_reservation.tree) {
            (Some(ProcessTimeout::Withdraw(at)), Some(tree)) => Some((*at, tree.clone())),
            _ => None,
        };
        #[cfg(target_os = "linux")]
        let launched = if let Some((at, tree)) = handoff {
            let publish = self.publish();
            tokio::pin!(publish);
            tokio::select! {
                biased;
                _ = tokio::time::sleep_until(at.into()) => {
                    // Never drop adoption: the launcher still owns the child.
                    if let Err(error) = tree.drain() {
                        tracing::warn!(%error, "handoff withdrawal pending");
                    }
                    publish.await
                }
                result = &mut publish => result,
            }
        } else {
            self.publish().await
        };
        #[cfg(not(target_os = "linux"))]
        let launched = self.publish().await;
        operation.complete(match &launched {
            Ok(launch) => Ok(IdempotencyRecord::ProcessStarted {
                instance: Arc::clone(&launch.supervision.record.instance),
                process_id,
                scope: launch.supervision.record.scope,
            }),
            Err(status) => Err(status.clone()),
        });
        launched
    }

    async fn publish(self) -> Result<LaunchedProcess, Status> {
        let ProcessLaunch {
            command,
            spawn_progress,
            prepared_pty,
            stdin_enabled,
            mut info,
            timeout,
            process_id,
            spawn_thread,
            claim,
            process_reservation,
            start_admission,
            account_lookup,
            inner,
        } = self;
        let _start_admission = start_admission;
        let spawn_started_at = Instant::now();
        let spawned = spawn_thread.spawn(command, prepared_pty).await;
        let spawn = spawn_started_at.elapsed();
        if [account_lookup, spawn]
            .iter()
            .any(|phase| *phase >= SLOW_START_PHASE)
        {
            tracing::warn!(
                process_id = %process_id,
                pty = info.pty.unwrap_or_default(),
                account_lookup_ms = account_lookup.as_millis(),
                spawn_ms = spawn.as_millis(),
                spawned = matches!(spawned, Ok((Ok(_), _))),
                "slow guest process start"
            );
        }
        let (spawn_result, mut prepared_pty) = spawned?;
        let (child, handles) = match spawn_result {
            Ok(started) => started,
            Err(SpawnFailure::Spawn(error)) => {
                return Err(spawn_error_status(error, spawn_progress.stage()));
            }
            Err(SpawnFailure::Adoption { error, pid, reaped }) => {
                tracing::warn!(%process_id, pid, %error, "killed a spawned process the runtime could not take over");
                // Cleanup outlives the request and retains admission until
                // the spawn thread has reaped the child. A slow or refused
                // kill must not allow unbounded unreaped failed starts.
                #[cfg(target_os = "linux")]
                let shutdown = inner.shutdown.clone();
                inner.process_tasks.spawn(async move {
                    let _ = reaped.await;
                    #[cfg(target_os = "linux")]
                    drain_dispatch_tree(process_reservation.tree.as_ref(), &shutdown).await;
                    drop(process_reservation);
                });
                return Err(Status::internal(format!(
                    "failed to take over the spawned process: {error}"
                )));
            }
        };
        let ChildHandles {
            signal_handle,
            exit_observer,
            stdin,
            stdout,
            stderr,
        } = handles;
        let child = OwnedChild::new(child, exit_observer);
        let pid = child.id();
        let (input, pty_reader, stdout, stderr) = if let Some(pty) = prepared_pty.take() {
            (
                ProcessInput::Pty(PtyInput {
                    writer: InputDescriptor::new(Some(pty.writer)),
                    resize_fd: std::sync::Mutex::new(Some(pty.resize_fd)),
                }),
                Some(pty.reader),
                None,
                None,
            )
        } else {
            let input = if stdin_enabled {
                ProcessInput::Pipe(InputDescriptor::new(stdin))
            } else {
                ProcessInput::Disabled
            };
            (input, None, stdout, stderr)
        };
        // Retain independent, close-on-exec descriptors to distinguish open
        // writers from output tasks waiting only for journal delivery. Prepare
        // them before publishing the child, so allocation failure uses normal
        // failed-start cleanup.
        let sources = [
            pty_reader.as_ref().map(AsFd::as_fd),
            stdout.as_ref().map(AsFd::as_fd),
            stderr.as_ref().map(AsFd::as_fd),
        ];
        let mut output_sources = match sources
            .into_iter()
            .flatten()
            .map(|fd| fd.try_clone_to_owned())
            .collect::<io::Result<VecDeque<_>>>()
        {
            Ok(sources) => sources,
            Err(error) => {
                terminate_and_reap_failed_start(child, process_reservation, &inner);
                return Err(map_io_error(error));
            }
        };
        let started = match process_started_event(&process_id, Some(pid)) {
            Ok(started) => started,
            Err(status) => {
                terminate_and_reap_failed_start(child, process_reservation, &inner);
                return Err(status);
            }
        };
        info.pid = pid;
        let record = Arc::new(ProcessRecord::new(
            started.clone(),
            info,
            input,
            signal_handle,
            process_reservation,
        ));
        claim.publish(Arc::clone(&record));

        let cursor = record.journal.cursor(Some(0), false);
        let mut output_tasks = VecDeque::new();
        if let Some(reader) = pty_reader {
            output_tasks.push_back(spawn_process_output_reader(
                reader,
                output_sources
                    .pop_front()
                    .expect("each reader has an output descriptor"),
                Arc::clone(&record),
                process_id.clone(),
                pid,
                ProcessOutputKind::Stdout,
            ));
        }
        if let Some(stdout) = stdout {
            output_tasks.push_back(spawn_process_output_reader(
                stdout,
                output_sources
                    .pop_front()
                    .expect("each reader has an output descriptor"),
                Arc::clone(&record),
                process_id.clone(),
                pid,
                ProcessOutputKind::Stdout,
            ));
        }
        if let Some(stderr) = stderr {
            output_tasks.push_back(spawn_process_output_reader(
                stderr,
                output_sources
                    .pop_front()
                    .expect("each reader has an output descriptor"),
                Arc::clone(&record),
                process_id.clone(),
                pid,
                ProcessOutputKind::Stderr,
            ));
        }
        let supervision = ProcessSupervision {
            #[cfg(target_os = "macos")]
            group_failure: inner.group_failure.clone(),
            child,
            output_tasks,
            timeout,
            shutdown: inner.shutdown.clone(),
            closed: inner.lifecycle.closed(),
            record: Arc::clone(&record),
            process_id,
            pid,
            registry: inner.processes.clone(),
        };
        Ok(LaunchedProcess {
            pid,
            started,
            cursor,
            supervision,
        })
    }
}

impl GuestAccount {
    pub(super) fn login_environment(&self, command: &mut Command, shell: &std::path::Path) {
        command
            .env_clear()
            .env("PATH", DEFAULT_LOGIN_PATH)
            .env("HOME", self.home())
            .env("USER", self.name().as_str())
            .env("LOGNAME", self.name().as_str())
            .env("SHELL", shell);
    }
}

fn apply_env(command: &mut Command, env: &EnvMap) {
    command.envs(
        env.as_map()
            .iter()
            .map(|(key, value)| (key.as_str(), Pii::new(value).expose_pii().expose())),
    );
}

impl ExecutionService {
    pub(super) async fn inherit_process_env(&self, command: &mut Command) {
        let env = self.inner.process_env.read().await.clone();
        apply_env(command, &env);
    }

    pub(super) fn prepare_workload(
        &self,
        command: &mut Command,
        account: &GuestAccount,
        cwd: &std::path::Path,
        progress: &SpawnProgress,
        placement: Option<&ExecutionCgroups>,
    ) -> Result<(), Status> {
        // Pre-exec hooks run in order. Placement and resetting the daemon's
        // protected OOM score both need privilege before the credential drop.
        if let Some(cgroups) = placement {
            cgroups.place_spawned_workload(command);
        }
        reset_workload_oom_score(command);
        account.configure_child_credentials(command, self.inner.identity_policy, cwd, progress)
    }

    /// Wraps a process adapter with predecode payload admission.
    ///
    /// The adapter must preserve request extensions when forwarding to this
    /// service so handlers can reuse admission instead of charging twice.
    pub fn process_grpc_service<S: Process>(
        &self,
        adapter: S,
    ) -> pplx_space_common_grpc::RequestAdmission<ProcessServer<S>> {
        use pplx_space_spaced_guest_protocol::process_limits;
        pplx_space_common_grpc::RequestAdmission::new(
            ProcessServer::new(adapter)
                .max_decoding_message_size(process_limits::MAX_MESSAGE_BYTES),
            pplx_space_common_grpc::QueuedSlots::new(self.inner.process_payload_slots.clone()),
            process_limits::PAYLOAD_METHODS,
        )
        .with_observation(pplx_space_grpc_metrics::payload::Budget::GuestProcess)
    }
}

async fn resolve_process_account(
    tasks: tokio_util::task::TaskTracker,
    slots: Arc<Semaphore>,
    bound: StartAdmissionBound,
    ingress: Option<pplx_space_common_grpc::RequestPermit>,
    resolve: impl FnOnce() -> Result<GuestAccount, Status> + Send + 'static,
) -> Result<(GuestAccount, pplx_space_common_grpc::RequestPermit), Status> {
    let admission = crate::payload::acquire(
        &slots,
        pplx_space_spaced_guest_protocol::process_limits::START_PAYLOAD_SLOTS,
        pplx_space_grpc_metrics::payload::Budget::GuestProcess,
        ingress,
    )?;
    bound_start_admission_hold(&admission, bound);
    // NSS may block on external account providers. Keep the existing Start
    // admission with the physical lookup even if its requesting future drops.
    admission
        .request_lifetime()
        .observe(tasks.spawn_blocking(move || resolve().map(|account| (account, admission))))
        .await
        .map_err(|error| Status::internal(format!("guest account lookup task failed: {error}")))?
}

/// Once `admission` has held its payload slots for the hold limit, trade them
/// for a detached-start slot, retrying each hold limit while every detached
/// slot is taken. Holds only a weak reference, so a start that finishes in time
/// releases its slots as before and the timer then has nothing to do.
fn bound_start_admission_hold(
    admission: &pplx_space_common_grpc::RequestPermit,
    bound: StartAdmissionBound,
) {
    use pplx_space_grpc_metrics::payload;
    let admission = admission.downgrade();
    let slots = pplx_space_spaced_guest_protocol::process_limits::START_PAYLOAD_SLOTS as usize;
    tokio::spawn(async move {
        let mut retained = false;
        loop {
            tokio::time::sleep(bound.hold_limit).await;
            let Some(held) = admission.held_for() else {
                return;
            };
            let Ok(detached) = bound.detached_starts.clone().try_acquire_owned() else {
                if !retained {
                    retained = true;
                    payload::retained_at_hold_limit(payload::Budget::GuestProcess, slots);
                    tracing::warn!(
                        held_ms = held.as_millis(),
                        slots,
                        "guest process start held its payload admission past the hold limit; every detached-start slot is taken, so it keeps them"
                    );
                }
                continue;
            };
            if admission.exchange(detached).is_ok() {
                payload::released_at_hold_limit(payload::Budget::GuestProcess, slots);
                tracing::warn!(
                    held_ms = held.as_millis(),
                    slots,
                    "guest process start held its payload admission past the hold limit; released it while the start continues"
                );
            }
            return;
        }
    });
}

// TODO(spaced): persist or reconstruct the process registry if callers need
// connect/list/process-id stability across guest-svc restart. Today process IDs
// are process-local UUIDs, so a guest-svc crash loses pid→process_id mappings.
#[derive(Clone)]
pub(super) struct ProcessRegistry {
    records: Arc<DashMap<ProcessId, ProcessEntry>>,
    evicted_ids: Arc<std::sync::Mutex<EvictedProcessIds>>,
    record_slots: Arc<Semaphore>,
    shared_output_slots: Arc<Semaphore>,
    /// Whether the retention reaper is running. It runs only while a
    /// completed record is retained, so an idle daemon has no timer.
    reaper_running: Arc<std::sync::atomic::AtomicBool>,
    // Journal retention must drain at shutdown but holds no workload rights.
    pub(super) retention: tokio_util::task::TaskTracker,
    /// Wakes a running reaper to look again: a newly completed record's
    /// output can be due before the deadline it is sleeping until.
    reaper_wake: Arc<Notify>,
    output_budget: ProcessOutputBudget,
}

/// A process id in use: by an admitted start that has not published its
/// process yet, or by a published process.
enum ProcessEntry {
    Starting,
    Published(Arc<ProcessRecord>),
}

impl ProcessEntry {
    fn record(&self) -> Option<&Arc<ProcessRecord>> {
        match self {
            Self::Starting => None,
            Self::Published(record) => Some(record),
        }
    }
}

/// Evicted process ids, each with the completion time of its process, which
/// sets when the id is free again.
#[derive(Default)]
struct EvictedProcessIds(std::collections::HashMap<ProcessId, tokio::time::Instant>);

impl EvictedProcessIds {
    fn insert(&mut self, process_id: ProcessId, completed_at: tokio::time::Instant) {
        self.0.insert(process_id, completed_at);
        if self.0.len() <= EVICTED_PROCESS_ID_LIMIT {
            return;
        }
        self.0
            .retain(|_, completed_at| completed_at.elapsed() <= COMPLETED_PROCESS_RETENTION);
        if self.0.len() > EVICTED_PROCESS_ID_LIMIT
            && let Some(oldest) = self
                .0
                .iter()
                .min_by_key(|(_, completed_at)| **completed_at)
                .map(|(process_id, _)| process_id.clone())
        {
            self.0.remove(&oldest);
        }
    }

    fn contains(&self, process_id: &ProcessId) -> bool {
        self.0
            .get(process_id)
            .is_some_and(|completed_at| completed_at.elapsed() <= COMPLETED_PROCESS_RETENTION)
    }
}

/// Why a process id could not be claimed.
enum ProcessIdTaken {
    /// Its process completed and its record was evicted.
    Evicted,
    /// Another admitted start holds it and has not published its process.
    Starting,
    Published,
}

/// Exclusive use of a process id from start admission until its process is
/// published, so two starts carrying the same assigned id cannot both spawn.
/// Dropping an unpublished claim frees the id.
struct ProcessIdClaim {
    records: Arc<DashMap<ProcessId, ProcessEntry>>,
    process_id: ProcessId,
    published: bool,
}

impl ProcessIdClaim {
    fn publish(mut self, record: Arc<ProcessRecord>) {
        self.records
            .insert(self.process_id.clone(), ProcessEntry::Published(record));
        self.published = true;
    }
}

impl Drop for ProcessIdClaim {
    fn drop(&mut self) {
        if !self.published {
            self.records.remove_if(&self.process_id, |_, entry| {
                matches!(entry, ProcessEntry::Starting)
            });
        }
    }
}

type LaunchScope = Option<[u8; 32]>;

#[cfg(target_os = "linux")]
struct DispatchClaim {
    digest: [u8; 32],
    end: SystemTime,
    // None: closed before handoff. Otherwise only cgroup removal proves drainage.
    tree: Option<Arc<crate::placement::DispatchTree>>,
}

#[cfg(target_os = "linux")]
impl DispatchClaim {
    fn drained(&self) -> bool {
        self.tree
            .as_ref()
            .is_none_or(|tree| tree.removed.try_lock().is_ok_and(|done| *done))
    }
}

#[derive(Default)]
pub(super) struct StartGate {
    // A handoff can outlive its caller and process journal.
    #[cfg(target_os = "linux")]
    spent: HashMap<[u8; 16], DispatchClaim>,
    #[cfg(target_os = "linux")]
    replay_floor: Option<SystemTime>,
}

#[cfg(target_os = "linux")]
impl StartGate {
    fn reclaim(&mut self, now: SystemTime) {
        // Reclamation must remain irreversible if the wall clock moves back.
        let floor = self.replay_floor.map_or(now, |prior| prior.max(now));
        self.replay_floor = Some(floor);
        self.spent
            .retain(|_, claim| claim.end > floor || !claim.drained());
    }

    fn deadline(
        dispatch: &ProcessDispatch,
        start_by: Option<prost_types::Timestamp>,
    ) -> Result<((SystemTime, Instant), ProcessTimeout), Status> {
        let start = start_by
            .and_then(|t| SystemTime::try_from(t).ok())
            .ok_or_else(|| Status::invalid_argument("missing dispatch deadline"))?;
        let end = dispatch
            .withdraw_by
            .and_then(|t| SystemTime::try_from(t).ok())
            .ok_or_else(|| Status::invalid_argument("missing withdrawal deadline"))?;
        if start >= end
            || dispatch.execution_generation <= 0
            || dispatch.policy_revision <= 0
            || dispatch.launch_digest.len() != 32
            || dispatch.activation_id.len() != 16
            || dispatch.operation_id.len() != 16
            || dispatch.dispatch_id.len() != 16
        {
            return Err(Status::invalid_argument("invalid dispatch binding"));
        }
        let now = Instant::now();
        let monotonic = start
            .duration_since(SystemTime::now())
            .ok()
            .and_then(|remaining| now.checked_add(remaining))
            .ok_or_else(|| Status::deadline_exceeded("dispatch deadline elapsed"))?;
        let withdraw = monotonic
            .checked_add(
                end.duration_since(start)
                    .map_err(|_| Status::invalid_argument("invalid withdrawal time"))?,
            )
            .ok_or_else(|| Status::invalid_argument("withdrawal time overflow"))?;
        Ok(((start, monotonic), ProcessTimeout::Withdraw(withdraw)))
    }

    pub(super) fn settle(
        &mut self,
        dispatch: &ProcessDispatch,
        tree: Option<Arc<crate::placement::DispatchTree>>,
    ) -> Result<DispatchClosure, Status> {
        use prost::Message;
        use sha2::{Digest, Sha256};
        let operation = <[u8; 16]>::try_from(dispatch.operation_id.as_slice())
            .map_err(|_| Status::invalid_argument("invalid operation id"))?;
        let end = dispatch
            .withdraw_by
            .and_then(|t| SystemTime::try_from(t).ok())
            .ok_or_else(|| Status::invalid_argument("missing withdrawal deadline"))?;
        if self.spent.len() >= EVICTED_PROCESS_ID_LIMIT {
            self.reclaim(SystemTime::now());
        }
        if tree.is_some() && self.replay_floor.is_some_and(|floor| end <= floor) {
            return Err(Status::deadline_exceeded("dispatch replay window closed"));
        }
        let digest: [u8; 32] = Sha256::digest(dispatch.encode_to_vec()).into();
        let tree_drained = match self.spent.get(&operation) {
            Some(prior) if prior.digest != digest => {
                return Err(Status::failed_precondition("dispatch binding changed"));
            }
            Some(_) if tree.is_some() => {
                return Err(Status::failed_precondition(
                    "dispatch already consumed or closed",
                ));
            }
            Some(claim) => {
                if let Some(tree) = &claim.tree {
                    tree.progress.cancel();
                }
                claim.drained()
            }
            None if self.replay_floor.is_some_and(|floor| end <= floor) => true,
            None => {
                if self.spent.len() >= EVICTED_PROCESS_ID_LIMIT {
                    return Err(Status::resource_exhausted(
                        "dispatch replay capacity exhausted",
                    ));
                }
                let closed = tree.is_none();
                self.spent
                    .insert(operation, DispatchClaim { digest, end, tree });
                closed
            }
        };
        Ok(DispatchClosure {
            admission_closed: true,
            tree_drained,
        })
    }
}

struct ProcessRecord {
    #[cfg(target_os = "linux")]
    tree: Option<Arc<crate::placement::DispatchTree>>,
    dispatch_id: Option<[u8; 16]>,
    scope: LaunchScope,
    // Start keys can outlive registry eviction and reuse of a caller's ID.
    // Keep just this identity alive, not the record or its admission slot.
    instance: Arc<()>,
    // RPCs can retain a completed record beyond registry eviction.
    _record_slot: OwnedSemaphorePermit,
    started: ProcessEvent,
    /// What `list` reports, without `env`.
    info: ProcessInfo,
    /// Up to 64 KiB, kept apart from `info` so a finished record can drop it
    /// with its output: no caller reads an exited process's environment.
    env: std::sync::Mutex<HashMap<String, String>>,
    input: ProcessInput,
    signal_handle: ProcessSignalHandle,
    journal: Arc<ProcessEventJournal>,
}

impl ProcessRecord {
    fn new(
        started: ProcessEvent,
        mut info: ProcessInfo,
        input: ProcessInput,
        signal_handle: ProcessSignalHandle,
        reservation: ProcessRecordReservation,
    ) -> Self {
        let env = std::mem::take(&mut info.env);
        Self {
            instance: Arc::new(()),
            scope: reservation.scope,
            dispatch_id: reservation.dispatch_id,
            #[cfg(target_os = "linux")]
            tree: reservation.tree,
            _record_slot: reservation.record_slot,
            started,
            info,
            env: std::sync::Mutex::new(env),
            input,
            signal_handle,
            journal: Arc::new(ProcessEventJournal::with_budget(
                reservation.shared_output_slots,
                reservation.output_budget,
            )),
        }
    }

    async fn write_stdin(&self, data: &[u8]) -> Result<(), Status> {
        self.input.write(data).await
    }

    async fn close_stdin(&self) -> Result<(), Status> {
        self.input.close().await
    }

    fn resize_pty(&self, size: PtySize) -> Result<(), Status> {
        self.input.resize_pty(size)
    }

    /// What `list` reports for this process.
    fn listed_info(&self) -> ProcessInfo {
        ProcessInfo {
            env: self
                .env
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone(),
            ..self.info.clone()
        }
    }

    fn release_env(&self) {
        std::mem::take(
            &mut *self
                .env
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
    }
}

impl Default for ProcessRegistry {
    /// The budget of a guest of unknown size: the full 64 MiB.
    fn default() -> Self {
        Self::new(ProcessOutputBudget::for_guest_memory(None))
    }
}

impl ProcessRegistry {
    pub(super) fn has_records(&self) -> bool {
        !self.records.is_empty()
            || self
                .evicted_ids()
                .0
                .values()
                .any(|at| at.elapsed() <= COMPLETED_PROCESS_RETENTION)
    }

    pub(super) fn new(output_budget: ProcessOutputBudget) -> Self {
        Self {
            records: Arc::new(DashMap::new()),
            evicted_ids: Arc::default(),
            record_slots: Arc::new(Semaphore::new(PROCESS_RECORD_LIMIT)),
            shared_output_slots: Arc::new(Semaphore::new(output_budget.shared)),
            reaper_running: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            retention: tokio_util::task::TaskTracker::new(),
            reaper_wake: Arc::new(Notify::new()),
            output_budget,
        }
    }
}

struct ProcessRecordReservation {
    #[cfg(target_os = "linux")]
    tree: Option<Arc<crate::placement::DispatchTree>>,
    dispatch_id: Option<[u8; 16]>,
    scope: LaunchScope,
    record_slot: OwnedSemaphorePermit,
    shared_output_slots: Arc<Semaphore>,
    output_budget: ProcessOutputBudget,
}

enum ProcessInput {
    Disabled,
    Pipe(InputDescriptor<tokio::process::ChildStdin>),
    Pty(PtyInput),
}

struct PtyInput {
    writer: InputDescriptor<PtyIo>,
    resize_fd: std::sync::Mutex<Option<PtyIo>>,
}

/// A process input descriptor that [`InputDescriptor::release`] closes once
/// the process has exited. A write still in flight then keeps it only until
/// that write returns or is cancelled.
struct InputDescriptor<T> {
    descriptor: Mutex<Option<T>>,
    released: std::sync::atomic::AtomicBool,
}

impl<T> InputDescriptor<T> {
    fn new(descriptor: Option<T>) -> Self {
        Self {
            descriptor: Mutex::new(descriptor),
            released: std::sync::atomic::AtomicBool::new(false),
        }
    }

    async fn lock(&self) -> HeldInput<'_, T> {
        HeldInput {
            guard: Some(self.descriptor.lock().await),
            input: self,
        }
    }

    fn is_released(&self) -> bool {
        self.released.load(Ordering::SeqCst)
    }

    fn release(&self) {
        self.released.store(true, Ordering::SeqCst);
        // Otherwise a write holds it, and closes it once it unlocks.
        if let Ok(mut descriptor) = self.descriptor.try_lock() {
            descriptor.take();
        }
    }
}

/// Exclusive use of an input descriptor for one write or close.
struct HeldInput<'a, T> {
    guard: Option<tokio::sync::MutexGuard<'a, Option<T>>>,
    input: &'a InputDescriptor<T>,
}

impl<T> std::ops::Deref for HeldInput<'_, T> {
    type Target = Option<T>;

    fn deref(&self) -> &Option<T> {
        self.guard.as_ref().expect("held until dropped")
    }
}

impl<T> std::ops::DerefMut for HeldInput<'_, T> {
    fn deref_mut(&mut self) -> &mut Option<T> {
        self.guard.as_mut().expect("held until dropped")
    }
}

impl<T> Drop for HeldInput<'_, T> {
    fn drop(&mut self) {
        // Unlock first: a release that saw the lock held either set its flag
        // before this check or tries the lock again after this unlock.
        drop(self.guard.take());
        if self.input.is_released()
            && let Ok(mut descriptor) = self.input.descriptor.try_lock()
        {
            descriptor.take();
        }
    }
}

/// The answer for input to a process that has exited, as for one no longer
/// running when the request arrived.
fn exited_input_status() -> Status {
    Status::not_found("process not found")
}

impl ProcessInput {
    async fn write(&self, data: &[u8]) -> Result<(), Status> {
        match self {
            Self::Disabled => Err(Status::failed_precondition(
                pplx_space_guest_process::status::PROCESS_STDIN_CLOSED_MESSAGE,
            )),
            Self::Pipe(input) => {
                let mut stdin = input.lock().await;
                let Some(stdin) = stdin.as_mut() else {
                    return Err(if input.is_released() {
                        exited_input_status()
                    } else {
                        Status::failed_precondition(
                            pplx_space_guest_process::status::PROCESS_STDIN_CLOSED_MESSAGE,
                        )
                    });
                };
                stdin.write_all(data).await.map_err(map_io_error)?;
                stdin.flush().await.map_err(map_io_error)
            }
            Self::Pty(pty) => {
                let mut writer = pty.writer.lock().await;
                // Only the release closes a PTY writer.
                let writer = writer.as_mut().ok_or_else(exited_input_status)?;
                writer.write_all(data).await.map_err(map_io_error)?;
                writer.flush().await.map_err(map_io_error)
            }
        }
    }

    async fn close(&self) -> Result<(), Status> {
        match self {
            Self::Disabled => Ok(()),
            Self::Pipe(input) => {
                // Already closed, by the caller or by the release: done.
                if let Some(mut stdin) = input.lock().await.take() {
                    stdin.shutdown().await.map_err(map_io_error)?;
                }
                Ok(())
            }
            Self::Pty(_) => Err(Status::failed_precondition(
                "PTY input cannot be half-closed; send terminal EOF or signal the process",
            )),
        }
    }

    fn resize_pty(&self, size: PtySize) -> Result<(), Status> {
        match self {
            Self::Pty(pty) => {
                let resize_fd = pty
                    .resize_fd
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                // Only the release closes it.
                let resize_fd = resize_fd.as_ref().ok_or_else(exited_input_status)?;
                set_pty_size(resize_fd, size)
            }
            Self::Disabled | Self::Pipe(_) => Err(Status::failed_precondition(
                pplx_space_guest_process::status::PROCESS_NOT_PTY_MESSAGE,
            )),
        }
    }

    /// Closes the input descriptors once the process has exited, so a
    /// descendant still reading the stdin pipe sees EOF and one still writing
    /// to the terminal gets EIO, rather than either blocking for the record's
    /// retention. A write still in flight closes its descriptor when it
    /// returns.
    fn release(&self) {
        match self {
            Self::Disabled => {}
            Self::Pipe(stdin) => stdin.release(),
            Self::Pty(pty) => {
                pty.writer.release();
                pty.resize_fd
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .take();
            }
        }
    }
}

struct PreparedPty {
    reader: PtyIo,
    writer: PtyIo,
    resize_fd: PtyIo,
    control_fd: OwnedFd,
}

/// The environment a pty-backed process starts with unless the sandbox or the
/// request sets these: the values E2B-compatible terminal clients send.
const PTY_DEFAULT_ENV: [(&str, &str); 2] = [("TERM", "xterm-256color"), ("LANG", "C.UTF-8")];

/// The status of a spawn that failed: its errno's, tagged with the request
/// field to fix when the step that failed, as the child recorded it, says so.
/// A permission error stays untagged, as before the child recorded its steps:
/// either field could be what the account may not use.
fn spawn_error_status(error: io::Error, stage: SpawnStage) -> Status {
    let errno = error.raw_os_error();
    let status = map_io_error(error);
    let reason = match (stage, errno) {
        (_, Some(libc::EACCES | libc::EPERM)) => None,
        (SpawnStage::WorkingDir, Some(libc::ENOENT | libc::ENOTDIR)) => {
            Some(pplx_space_guest_process::status::PROCESS_START_CWD)
        }
        (SpawnStage::Exec, Some(libc::ENOENT | libc::ENOEXEC | libc::ENOTDIR)) => {
            Some(pplx_space_guest_process::status::PROCESS_START_COMMAND)
        }
        _ => None,
    };
    match reason {
        Some(reason) => with_start_reason(status, reason),
        None => status,
    }
}

/// Tag a failed start with the request field it is about, unless the status
/// already names a reason of its own (a full disk, say).
fn with_start_reason(mut status: Status, reason: &'static str) -> Status {
    let metadata = status.metadata_mut();
    if !metadata.contains_key(pplx_space_guest_process::status::ERROR_REASON_METADATA_KEY) {
        metadata.insert(
            pplx_space_guest_process::status::ERROR_REASON_METADATA_KEY,
            tonic::metadata::MetadataValue::from_static(reason),
        );
    }
    status
}

fn spawn_child<C>(spawn: impl FnOnce() -> io::Result<C>) -> io::Result<C> {
    #[cfg(not(target_os = "linux"))]
    let _inheritance_guard = PTY_INHERITANCE_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    spawn()
}

fn prepare_pty(size: Option<PtySize>) -> Result<PreparedPty, Status> {
    let winsize = pty_winsize(size)?;
    let (master, control_fd) = open_pty_pair(&winsize).map_err(map_io_error)?;
    let master = PtyIo::new(master).map_err(map_io_error)?;

    Ok(PreparedPty {
        reader: master.clone(),
        writer: master.clone(),
        resize_fd: master,
        control_fd,
    })
}

/// Registers a `pre_exec` hook that sets the child's `oom_score_adj` to 0.
/// Fails closed, like cgroup placement: a workload must not run with
/// spaced's protection.
#[cfg(target_os = "linux")]
pub(crate) fn reset_workload_oom_score(command: &mut Command) {
    // SAFETY: the closure runs in the forked child before `exec`. It calls only
    // `open`, `write` and `close` (rustix, on a static NUL-terminated path and
    // a fixed buffer): async-signal-safe, no allocation, no locks.
    unsafe {
        command.pre_exec(|| {
            let fd = rustix::fs::open(
                c"/proc/self/oom_score_adj",
                rustix::fs::OFlags::WRONLY | rustix::fs::OFlags::CLOEXEC,
                rustix::fs::Mode::empty(),
            )?;
            if rustix::io::write(&fd, b"0")? != 1 {
                return Err(io::ErrorKind::WriteZero.into());
            }
            Ok(())
        });
    }
}

#[cfg(not(target_os = "linux"))]
pub(crate) fn reset_workload_oom_score(_command: &mut Command) {}

fn pty_winsize(size: Option<PtySize>) -> Result<libc::winsize, Status> {
    let rows = size.as_ref().map_or(DEFAULT_PTY_ROWS, |size| size.rows);
    let cols = size.as_ref().map_or(DEFAULT_PTY_COLS, |size| size.cols);
    if rows == 0 || cols == 0 {
        return Err(Status::invalid_argument(
            "pty rows and cols must be non-zero",
        ));
    }
    let rows =
        u16::try_from(rows).map_err(|_| Status::invalid_argument("pty rows is too large"))?;
    let cols =
        u16::try_from(cols).map_err(|_| Status::invalid_argument("pty cols is too large"))?;
    Ok(libc::winsize {
        ws_row: rows,
        ws_col: cols,
        ws_xpixel: 0,
        ws_ypixel: 0,
    })
}

fn set_pty_size(fd: impl AsFd, size: PtySize) -> Result<(), Status> {
    let size = pty_winsize(Some(size))?;
    set_winsize(fd, &size).map_err(map_io_error)
}

struct ProcessSignalHandle {
    pid: u32,
    #[cfg(target_os = "linux")]
    pidfd: OwnedFd,
}

/// How the runtime learns that a child it spawned through std has exited.
struct ProcessExitObserver {
    #[cfg(target_os = "linux")]
    pidfd: tokio::io::unix::AsyncFd<OwnedFd>,
    #[cfg(not(target_os = "linux"))]
    sigchld: tokio::signal::unix::Signal,
}

impl ProcessSignalHandle {
    #[cfg(target_os = "linux")]
    fn open(pid: u32) -> io::Result<(Self, ProcessExitObserver)> {
        let raw_pid = i32::try_from(pid)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
        let process_pid = rustix::process::Pid::from_raw(raw_pid)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "pid must be positive"))?;
        let pidfd = rustix::process::pidfd_open(process_pid, rustix::process::PidfdFlags::empty())?;
        // Keep independent ownership for signal delivery and exit observation.
        let observer_fd = pidfd.try_clone()?;
        let observer = ProcessExitObserver {
            // SAFETY: AsyncFd takes the owned duplicate. ProcessExitObserver
            // never replaces or closes it; deregistration precedes its drop.
            pidfd: unsafe { tokio::io::unix::AsyncFd::register(observer_fd)? },
        };
        Ok((Self { pid, pidfd }, observer))
    }

    #[cfg(not(target_os = "linux"))]
    fn open(pid: u32) -> io::Result<(Self, ProcessExitObserver)> {
        i32::try_from(pid).map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
        let sigchld = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::child())?;
        Ok((Self { pid }, ProcessExitObserver { sigchld }))
    }

    fn signal(&self, signal: ProcessSignal) -> Result<(), Status> {
        #[cfg(target_os = "linux")]
        {
            match pplx_space_host_linux::signal_pidfd(&self.pidfd, signal.as_i32()) {
                Ok(()) => Ok(()),
                Err(error) if error.raw_os_error() == Some(libc::ESRCH) => {
                    Err(Status::not_found("process not found"))
                }
                Err(error) => Err(Status::internal(error.to_string())),
            }
        }
        #[cfg(not(target_os = "linux"))]
        {
            nix::sys::signal::kill(
                nix::unistd::Pid::from_raw(self.pid as i32),
                nix::sys::signal::Signal::try_from(signal.as_i32())
                    .map_err(|_| Status::invalid_argument("invalid signal"))?,
            )
            .map_err(|error| match error {
                nix::errno::Errno::ESRCH => Status::not_found("process not found"),
                error => Status::internal(error.to_string()),
            })
        }
    }

    fn terminate_group(&self) -> io::Result<()> {
        let process_group = i32::try_from(self.pid)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
        // Linux callers keep the leader unreaped, pinning the group identity.
        match nix::sys::signal::killpg(
            nix::unistd::Pid::from_raw(process_group),
            nix::sys::signal::Signal::SIGKILL,
        ) {
            Ok(()) | Err(nix::errno::Errno::ESRCH) => Ok(()),
            Err(error) => Err(error.into()),
        }
    }
}

impl ProcessExitObserver {
    #[cfg(target_os = "linux")]
    async fn exited(&self) -> io::Result<()> {
        // pidfds become readable when the child exits and stay readable. We do
        // not reap here, so its pid continues to pin the process-group id until
        // descendants have been terminated.
        self.pidfd.readable().await.map(|_| ())
    }
}

/// A child the guest spawned through std and holds from its fork, with how
/// the runtime learns of its exit. Nothing else waits for it.
pub(crate) struct OwnedChild {
    child: std::process::Child,
    exit_observer: ProcessExitObserver,
    /// Set once reaped, from when the pid may name another process.
    reaped: bool,
}

impl OwnedChild {
    #[cfg(target_os = "macos")]
    async fn observe_exit(&mut self) -> io::Result<()> {
        use rustix::process::{Pid, WaitIdOptions as Flags, waitid};
        let pid = Pid::from_raw(self.id() as i32).ok_or_else(|| io::Error::other("invalid pid"))?;
        loop {
            match waitid(
                rustix::process::WaitId::Pid(pid),
                Flags::EXITED | Flags::NOWAIT | Flags::NOHANG,
            ) {
                Ok(Some(_)) => return Ok(()),
                Ok(None) => {
                    self.exit_observer.sigchld.recv().await;
                }
                Err(rustix::io::Errno::INTR) => continue,
                Err(error) => return Err(error.into()),
            }
        }
    }
    fn new(child: std::process::Child, exit_observer: ProcessExitObserver) -> Self {
        Self {
            child,
            exit_observer,
            reaped: false,
        }
    }

    pub(crate) fn id(&self) -> u32 {
        self.child.id()
    }

    /// Wait for the child to exit, and reap it.
    pub(crate) async fn wait(&mut self) -> io::Result<std::process::ExitStatus> {
        #[cfg(target_os = "linux")]
        let status = {
            self.exit_observer.exited().await?;
            self.child
                .try_wait()?
                .ok_or_else(|| io::Error::other("an exited child was not waitable"))?
        };
        // The observer predates this check, so an exit after it is signalled.
        #[cfg(not(target_os = "linux"))]
        let status = loop {
            if let Some(status) = self.child.try_wait()? {
                break status;
            }
            self.exit_observer.sigchld.recv().await;
        };
        self.reaped = true;
        Ok(status)
    }

    /// Kill the child and its process group. Does nothing once the child is
    /// reaped.
    pub(crate) fn kill(&mut self) {
        if !self.reaped {
            kill_spawned_child(&mut self.child);
        }
    }
}

struct ProcessEventJournal {
    state: std::sync::Mutex<ProcessJournalState>,
    changed: watch::Sender<ProcessJournalChange>,
    shared_output_slots: Arc<Semaphore>,
    budget: ProcessOutputBudget,
    consumed: watch::Sender<()>,
}

impl ProcessEventJournal {
    #[cfg(test)]
    fn new(shared_output_slots: Arc<Semaphore>) -> Self {
        Self::with_budget(
            shared_output_slots,
            ProcessOutputBudget::for_guest_memory(None),
        )
    }

    fn with_budget(shared_output_slots: Arc<Semaphore>, budget: ProcessOutputBudget) -> Self {
        let (changed, _) = watch::channel(ProcessJournalChange::OutputChanged);
        Self {
            state: std::sync::Mutex::new(ProcessJournalState::default()),
            changed,
            shared_output_slots,
            budget,
            consumed: watch::channel(()).0,
        }
    }

    fn subscribe(&self) -> watch::Receiver<ProcessJournalChange> {
        self.changed.subscribe()
    }

    #[cfg(test)]
    fn tail_cursor(&self) -> u64 {
        self.state
            .lock()
            .expect("process output journal lock poisoned")
            .next_sequence
    }

    fn exit(&self) -> Option<ProcessEvent> {
        self.state
            .lock()
            .expect("process output journal lock poisoned")
            .exit
            .clone()
    }

    fn is_completed(&self) -> bool {
        self.state
            .lock()
            .expect("process output journal lock poisoned")
            .exit
            .is_some()
    }

    fn is_expired(&self) -> bool {
        self.state
            .lock()
            .expect("process output journal lock poisoned")
            .completed_at
            .is_some_and(|completed_at| completed_at.elapsed() > COMPLETED_PROCESS_RETENTION)
    }

    /// Drops the retained output of a process that completed more than
    /// `COMPLETED_PROCESS_OUTPUT_RETENTION` ago, keeping its exit, and says
    /// whether this call released it. A reconnect without a cursor needs just
    /// the start and the exit; one that resumes from a cursor reads the lagged
    /// error from then on.
    fn release_output_if_due(&self) -> bool {
        let mut state = self
            .state
            .lock()
            .expect("process output journal lock poisoned");
        if state.output_released
            || !state.completed_at.is_some_and(|completed_at| {
                completed_at.elapsed() > COMPLETED_PROCESS_OUTPUT_RETENTION
            })
        {
            return false;
        }
        state.output.clear();
        state.retained_bytes = 0;
        state.guaranteed_bytes = 0;
        state.first_sequence = state.next_sequence;
        state.output_released = true;
        true
    }

    /// When the reaper next has work for this record: releasing its output,
    /// then ending its retention (just after each, as both are strictly past).
    fn next_deadline(&self) -> Option<tokio::time::Instant> {
        let state = self
            .state
            .lock()
            .expect("process output journal lock poisoned");
        let retained_for = if state.output_released {
            COMPLETED_PROCESS_RETENTION
        } else {
            COMPLETED_PROCESS_OUTPUT_RETENTION
        };
        state
            .completed_at
            .map(|completed_at| completed_at + retained_for + Duration::from_millis(1))
    }

    /// The exit and its wall-clock time, once the process has completed.
    fn ended(&self) -> Option<(ProcessEvent, Option<SystemTime>)> {
        let state = self
            .state
            .lock()
            .expect("process output journal lock poisoned");
        state.exit.clone().map(|exit| (exit, state.ended_at))
    }

    /// Moves the completion time back, as if `by` had passed since.
    #[cfg(all(test, target_os = "linux"))]
    fn backdate_completion(&self, by: Duration) {
        let mut state = self
            .state
            .lock()
            .expect("process output journal lock poisoned");
        state.completed_at = state.completed_at.map(|completed_at| completed_at - by);
    }

    fn completed_at(&self) -> Option<tokio::time::Instant> {
        self.state
            .lock()
            .expect("process output journal lock poisoned")
            .completed_at
    }

    /// A reader from `requested`, or from the live tail when `None`. With
    /// `from_oldest_retained`, a cursor before the oldest retained output
    /// starts there instead of lagging. That start is chosen under the lock
    /// that also claims the primary reader's place, so no output written
    /// meanwhile can evict it.
    fn cursor(
        self: &Arc<Self>,
        requested: Option<u64>,
        from_oldest_retained: bool,
    ) -> ProcessJournalCursor {
        let mut state = self
            .state
            .lock()
            .expect("process output journal lock poisoned");
        let next_sequence = match requested {
            Some(cursor) if from_oldest_retained => cursor.max(state.first_sequence),
            Some(cursor) => cursor,
            None => state.next_sequence,
        };
        // Only one reader controls the producer. Observers cannot stall an
        // existing consumer; after disconnect a new attachment can take over.
        let primary = if !state.backpressure_disabled
            && state.primary.upgrade().is_none()
            && next_sequence >= state.first_sequence
            && next_sequence <= state.next_sequence
        {
            let position = Arc::new(AtomicU64::new(next_sequence));
            state.primary = Arc::downgrade(&position);
            Some(position)
        } else {
            None
        };
        ProcessJournalCursor {
            journal: Arc::downgrade(self),
            changed: self.subscribe(),
            next_sequence,
            primary,
        }
    }

    fn release_backpressure(&self) {
        {
            let mut state = self
                .state
                .lock()
                .expect("process output journal lock poisoned");
            state.primary = Weak::new();
            state.backpressure_disabled = true;
        }
        self.consumed.send_replace(());
    }

    async fn publish_output(&self, mut event: ProcessEvent) {
        let mut consumed = self.consumed.subscribe();
        loop {
            match self.try_append_output(event) {
                None => return,
                Some(pending) => event = pending,
            }
            if consumed.changed().await.is_err() {
                return;
            }
        }
    }

    #[cfg(test)]
    fn append_output(&self, event: ProcessEvent) {
        assert!(self.try_append_output(event).is_none());
    }

    fn try_append_output(&self, event: ProcessEvent) -> Option<ProcessEvent> {
        let output_bytes = match event.event.as_ref() {
            Some(
                pplx_space_spaced_guest_protocol::proto::bridge_guest::process_event::Event::Stdout(
                    output,
                ),
            )
            | Some(
                pplx_space_spaced_guest_protocol::proto::bridge_guest::process_event::Event::Stderr(
                    output,
                ),
            ) => {
                output.data.capacity()
                    + event.process_id.capacity()
                    + std::mem::size_of::<SequencedProcessEvent>()
            }
            _ => unreachable!("process journal only retains output events"),
        };
        if output_bytes > PROCESS_OUTPUT_RETENTION_BYTES {
            {
                let mut state = self
                    .state
                    .lock()
                    .expect("process output journal lock poisoned");
                state.output.clear();
                state.retained_bytes = 0;
                state.guaranteed_bytes = 0;
                state.next_sequence += 1;
                state.first_sequence = state.next_sequence;
            }
            self.changed
                .send_replace(ProcessJournalChange::OutputChanged);
            return None;
        }
        {
            let mut state = self
                .state
                .lock()
                .expect("process output journal lock poisoned");
            let sequence = state.next_sequence;
            while state.retained_bytes.saturating_add(output_bytes) > PROCESS_OUTPUT_RETENTION_BYTES
            {
                if !can_evict_process_output(&state) {
                    return Some(event);
                }
                evict_oldest_process_output(&mut state);
            }
            let shared_output_slot = loop {
                let guaranteed_bytes = output_bytes.min(
                    self.budget
                        .guaranteed_per_record
                        .saturating_sub(state.guaranteed_bytes),
                );
                let shared_bytes = output_bytes - guaranteed_bytes;
                let shared_output_slot = if shared_bytes == 0 {
                    None
                } else {
                    match self
                        .shared_output_slots
                        .clone()
                        .try_acquire_many_owned(shared_bytes as u32)
                    {
                        Ok(slot) => Some(slot),
                        Err(TryAcquireError::NoPermits | TryAcquireError::Closed)
                            if !state.output.is_empty() =>
                        {
                            if !can_evict_process_output(&state) {
                                return Some(event);
                            }
                            evict_oldest_process_output(&mut state);
                            continue;
                        }
                        Err(TryAcquireError::NoPermits | TryAcquireError::Closed) => {
                            state.first_sequence = state.next_sequence + 1;
                            break None;
                        }
                    }
                };
                state.guaranteed_bytes += guaranteed_bytes;
                break Some((guaranteed_bytes, shared_output_slot));
            };
            state.next_sequence += 1;
            let Some((guaranteed_bytes, shared_output_slot)) = shared_output_slot else {
                drop(state);
                self.changed
                    .send_replace(ProcessJournalChange::OutputChanged);
                return None;
            };
            state.retained_bytes += output_bytes;
            state.output.push_back(SequencedProcessEvent {
                sequence,
                event,
                output_bytes,
                guaranteed_bytes,
                _shared_output_slot: shared_output_slot,
            });
        }
        self.changed
            .send_replace(ProcessJournalChange::OutputChanged);
        None
    }

    fn complete(&self, exit: ProcessEvent) {
        let next_sequence = {
            let mut state = self
                .state
                .lock()
                .expect("process output journal lock poisoned");
            state.exit = Some(exit.clone());
            state.completed_at = Some(tokio::time::Instant::now());
            state.ended_at = Some(SystemTime::now());
            state.next_sequence
        };
        self.changed.send_replace(ProcessJournalChange::Exit {
            event: exit,
            next_sequence,
        });
    }

    fn read(&self, cursor: u64) -> ProcessJournalRead {
        let state = self
            .state
            .lock()
            .expect("process output journal lock poisoned");
        if cursor < state.first_sequence {
            return ProcessJournalRead::Lagged {
                first_sequence: state.first_sequence,
            };
        }
        // A cursor only ever advances over output it has read, so one past the
        // end came from a caller, not from this journal: waiting for output to
        // reach it would skip everything written before it.
        if cursor > state.next_sequence {
            return ProcessJournalRead::Ahead;
        }
        if cursor < state.next_sequence {
            let offset = (cursor - state.first_sequence) as usize;
            return ProcessJournalRead::Event(
                state
                    .output
                    .get(offset)
                    .expect("process cursor within retained output window")
                    .event
                    .clone(),
            );
        }
        state
            .exit
            .clone()
            .map_or(ProcessJournalRead::Pending, ProcessJournalRead::Exit)
    }
}

#[derive(Default)]
struct ProcessJournalState {
    primary: Weak<AtomicU64>,
    backpressure_disabled: bool,
    output: VecDeque<SequencedProcessEvent>,
    first_sequence: u64,
    next_sequence: u64,
    retained_bytes: usize,
    guaranteed_bytes: usize,
    exit: Option<ProcessEvent>,
    // Tokio's clock, which is the reaper's, so tests can drive it.
    completed_at: Option<tokio::time::Instant>,
    ended_at: Option<SystemTime>,
    output_released: bool,
}

struct SequencedProcessEvent {
    sequence: u64,
    event: ProcessEvent,
    output_bytes: usize,
    guaranteed_bytes: usize,
    _shared_output_slot: Option<OwnedSemaphorePermit>,
}

fn can_evict_process_output(state: &ProcessJournalState) -> bool {
    state
        .primary
        .upgrade()
        .is_none_or(|position| position.load(Ordering::Acquire) > state.first_sequence)
}

fn evict_oldest_process_output(state: &mut ProcessJournalState) {
    let removed = state
        .output
        .pop_front()
        .expect("retained byte count requires a process output event");
    state.retained_bytes -= removed.output_bytes;
    state.guaranteed_bytes -= removed.guaranteed_bytes;
    state.first_sequence = removed.sequence + 1;
}

#[derive(Clone)]
enum ProcessJournalChange {
    OutputChanged,
    Exit {
        event: ProcessEvent,
        next_sequence: u64,
    },
}

enum ProcessJournalRead {
    Event(ProcessEvent),
    Exit(ProcessEvent),
    Pending,
    Lagged { first_sequence: u64 },
    Ahead,
}

#[derive(Clone, Copy)]
enum ProcessOutputKind {
    Stdout,
    Stderr,
}

impl ProcessOutputKind {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Stdout => "stdout",
            Self::Stderr => "stderr",
        }
    }
}

struct ProcessJournalCursor {
    journal: Weak<ProcessEventJournal>,
    changed: watch::Receiver<ProcessJournalChange>,
    next_sequence: u64,
    primary: Option<Arc<AtomicU64>>,
}

impl Drop for ProcessJournalCursor {
    fn drop(&mut self) {
        self.primary.take();
        if let Some(journal) = self.journal.upgrade() {
            journal.consumed.send_replace(());
        }
    }
}

enum ProcessReplay {
    Running {
        started: ProcessEvent,
        cursor: ProcessJournalCursor,
    },
    Completed {
        started: ProcessEvent,
        exit: ProcessEvent,
    },
}

impl ProcessRegistry {
    fn claim(&self, process_id: &ProcessId) -> Result<ProcessIdClaim, ProcessIdTaken> {
        match self.records.entry(process_id.clone()) {
            dashmap::Entry::Occupied(occupied) => Err(match occupied.get() {
                ProcessEntry::Starting => ProcessIdTaken::Starting,
                ProcessEntry::Published(_) => ProcessIdTaken::Published,
            }),
            dashmap::Entry::Vacant(vacant) => {
                if self.evicted_ids().contains(process_id) {
                    return Err(ProcessIdTaken::Evicted);
                }
                vacant.insert(ProcessEntry::Starting);
                Ok(ProcessIdClaim {
                    records: Arc::clone(&self.records),
                    process_id: process_id.clone(),
                    published: false,
                })
            }
        }
    }

    fn evicted_ids(&self) -> std::sync::MutexGuard<'_, EvictedProcessIds> {
        self.evicted_ids
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn is_published(&self, process_id: &ProcessId) -> bool {
        self.records
            .get(process_id)
            .is_some_and(|entry| entry.record().is_some())
    }

    fn reserve(&self, scope: LaunchScope) -> Result<ProcessRecordReservation, Status> {
        loop {
            match self.record_slots.clone().try_acquire_owned() {
                Ok(record_slot) => {
                    return Ok(ProcessRecordReservation {
                        #[cfg(target_os = "linux")]
                        tree: None,
                        dispatch_id: None,
                        scope,
                        record_slot,
                        shared_output_slots: Arc::clone(&self.shared_output_slots),
                        output_budget: self.output_budget,
                    });
                }
                Err(TryAcquireError::Closed) => {
                    return Err(crate::refused(Status::unavailable(
                        "process registry is closed",
                    )));
                }
                Err(TryAcquireError::NoPermits) => {}
            }

            let completed = self
                .records
                .iter()
                .filter_map(|entry| {
                    let record = entry.record()?;
                    // A narrower start may recycle its own results, but
                    // cannot discard another launcher's recovery state.
                    if scope.is_some() && record.scope != scope {
                        return None;
                    }
                    let at = record.journal.completed_at()?;
                    Some((entry.key().clone(), Arc::clone(&record.instance), at))
                })
                .min_by_key(|(_, _, at)| *at);
            let Some((process_id, instance, completed_at)) = completed else {
                return Err(crate::refused(Status::resource_exhausted(
                    PROCESS_CAPACITY_MESSAGE,
                )));
            };
            self.evict(&process_id, &instance, completed_at);
        }
    }

    // The ID may have been reclaimed and reused since the scan.
    fn remove_instance(&self, id: &ProcessId, instance: &Arc<()>) {
        self.records.remove_if(id, |_, entry| {
            entry
                .record()
                .is_some_and(|record| Arc::ptr_eq(instance, &record.instance))
        });
    }

    /// Hold the same entry lock as claim() across the handoff. An expired
    /// record may already have been replaced since we selected it.
    fn evict(
        &self,
        process_id: &ProcessId,
        instance: &Arc<()>,
        completed_at: tokio::time::Instant,
    ) {
        self.records.remove_if(process_id, |id, entry| {
            if !entry
                .record()
                .is_some_and(|r| Arc::ptr_eq(instance, &r.instance))
            {
                return false;
            }
            self.evicted_ids().insert(id.clone(), completed_at);
            true
        });
    }

    fn get_record(&self, process_id: &ProcessId) -> Option<Arc<ProcessRecord>> {
        let record = self
            .records
            .get(process_id)
            .and_then(|entry| entry.record().cloned())?;
        if record.journal.is_expired() {
            self.remove_instance(process_id, &record.instance);
            return None;
        }
        Some(record)
    }

    fn get_running(&self, process_id: &ProcessId) -> Option<Arc<ProcessRecord>> {
        let record = self.get_record(process_id)?;
        if record.dispatch_id.is_some() || record.journal.is_completed() {
            return None;
        }
        Some(record)
    }

    fn replay(
        &self,
        process_id: &ProcessId,
        dispatch_id: Option<&[u8]>,
        instance: Option<&Arc<()>>,
        output_cursor: Option<u64>,
        from_oldest_retained: bool,
    ) -> Option<ProcessReplay> {
        let record = self.get_record(process_id)?;
        if record.dispatch_id.as_ref().map(|id| id.as_slice()) != dispatch_id {
            return None;
        }
        if instance.is_some_and(|expected| !Arc::ptr_eq(expected, &record.instance)) {
            return None;
        }
        if output_cursor.is_none()
            && let Some(exit) = record.journal.exit()
        {
            return Some(ProcessReplay::Completed {
                started: record.started.clone(),
                exit,
            });
        }
        Some(ProcessReplay::Running {
            started: record.started.clone(),
            cursor: record.journal.cursor(output_cursor, from_oldest_retained),
        })
    }

    /// Removes completed records whose retention has ended. One task at most:
    /// it sleeps until the earliest record expires and exits when no completed
    /// record is retained; the next process to complete starts it again, or
    /// wakes it to recompute that deadline.
    fn ensure_reaper(&self, shutdown: tokio_util::sync::CancellationToken) {
        use std::sync::atomic::Ordering;
        if self.reaper_running.swap(true, Ordering::AcqRel) {
            // The permit is kept if the reaper is between sleeps, so it looks
            // again before its next one.
            self.reaper_wake.notify_one();
            return;
        }
        let registry = self.clone();
        drop(self.retention.spawn(async move {
            loop {
                registry.remove_expired();
                let Some(next) = registry.next_expiry() else {
                    registry.reaper_running.store(false, Ordering::Release);
                    // A record completed after the look above may have seen the
                    // reaper as running and not started one: look again.
                    if registry.next_expiry().is_some()
                        && !registry.reaper_running.swap(true, Ordering::AcqRel)
                    {
                        continue;
                    }
                    return;
                };
                tokio::select! {
                    () = tokio::time::sleep_until(next) => {}
                    () = registry.reaper_wake.notified() => {}
                    () = shutdown.cancelled() => {
                        registry.reaper_running.store(false, Ordering::Release);
                        return;
                    }
                }
            }
        }));
    }

    fn remove_expired(&self) {
        self.records.retain(|_, entry| {
            let Some(record) = entry.record() else {
                return true;
            };
            if record.journal.release_output_if_due() {
                record.release_env();
            }
            !record.journal.is_expired()
        });
    }

    /// When the reaper next has work: releasing a completed record's output
    /// or ending its retention, whichever comes first.
    fn next_expiry(&self) -> Option<tokio::time::Instant> {
        self.records
            .iter()
            .filter_map(|entry| entry.record()?.journal.next_deadline())
            .min()
    }

    /// Running processes, and with `include_exited` also the retained
    /// completed ones, each with its exit. With `process_id`, only that one.
    fn list(&self, include_exited: bool, process_id: Option<&str>) -> Vec<ProcessInfo> {
        self.list_bound(include_exited, process_id, None)
    }

    fn list_bound(
        &self,
        include_exited: bool,
        process_id: Option<&str>,
        dispatch_id: Option<&[u8]>,
    ) -> Vec<ProcessInfo> {
        let mut expired = Vec::new();
        let listed = self
            .records
            .iter()
            .filter(|entry| process_id.is_none_or(|process_id| entry.key().as_str() == process_id))
            .filter_map(|entry| {
                let record = entry.record()?;
                if record.dispatch_id.as_ref().map(|id| id.as_slice()) != dispatch_id {
                    return None;
                }
                if record.journal.is_expired() {
                    expired.push((entry.key().clone(), Arc::clone(&record.instance)));
                    return None;
                }
                let Some((exit, ended_at)) = record.journal.ended() else {
                    return Some(record.listed_info());
                };
                let Some(
                    pplx_space_spaced_guest_protocol::proto::bridge_guest::process_event::Event::Exit(
                        exit,
                    ),
                ) = exit.event
                else {
                    return None;
                };
                include_exited.then(|| ProcessInfo {
                    exit: Some(exit),
                    ended_at: ended_at.and_then(|ended_at| {
                        pplx_space_spaced_guest_protocol::system_time_to_proto(ended_at).ok()
                    }),
                    ..record.listed_info()
                })
            })
            .collect();
        for (process_id, instance) in expired {
            self.remove_instance(&process_id, &instance);
        }
        listed
    }
}

fn replay_process_event_stream(
    replay: ProcessReplay,
) -> std::pin::Pin<Box<dyn futures_util::Stream<Item = Result<ProcessEvent, Status>> + Send>> {
    match replay {
        ProcessReplay::Running {
            started, cursor, ..
        } => process_event_stream_with_prefix(vec![started], Some(cursor)),
        ProcessReplay::Completed { started, exit } => {
            process_event_stream_with_prefix(vec![started, exit], None)
        }
    }
}

fn process_event_stream_with_prefix(
    prefix: Vec<ProcessEvent>,
    cursor: Option<ProcessJournalCursor>,
) -> std::pin::Pin<Box<dyn futures_util::Stream<Item = Result<ProcessEvent, Status>> + Send>> {
    // Pull directly from the bounded journal: a stalled subscriber owns only
    // its cursor, without a second payload queue or a detached pump task.
    Box::pin(futures_util::stream::unfold(
        (prefix.into_iter(), cursor),
        |(mut prefix, mut cursor)| async move {
            if let Some(event) = prefix.next() {
                return Some((Ok(event), (prefix, cursor)));
            }
            let current = cursor.as_mut()?;
            let result = loop {
                let Some(journal) = current.journal.upgrade() else {
                    break evicted_process_journal_result(current);
                };
                let read = journal.read(current.next_sequence);
                drop(journal);
                match read {
                    ProcessJournalRead::Event(event) => {
                        current.next_sequence += 1;
                        if let Some(primary) = &current.primary {
                            primary.store(current.next_sequence, Ordering::Release);
                            if let Some(journal) = current.journal.upgrade() {
                                journal.consumed.send_replace(());
                            }
                        }
                        return Some((Ok(event), (prefix, cursor)));
                    }
                    ProcessJournalRead::Exit(exit) => break Ok(exit),
                    ProcessJournalRead::Lagged { first_sequence } => {
                        break Err(process_output_lagged_status(Some(first_sequence)));
                    }
                    ProcessJournalRead::Ahead => break Err(process_output_cursor_ahead_status()),
                    ProcessJournalRead::Pending => {
                        if current.changed.changed().await.is_err() {
                            break evicted_process_journal_result(current);
                        }
                    }
                }
            };
            Some((result, (prefix, None)))
        },
    ))
}

fn process_output_cursor_ahead_status() -> Status {
    let mut status = Status::out_of_range(PROCESS_OUTPUT_CURSOR_AHEAD_MESSAGE);
    status.metadata_mut().insert(
        pplx_space_guest_process::status::ERROR_REASON_METADATA_KEY,
        tonic::metadata::MetadataValue::from_static(
            pplx_space_guest_process::status::PROCESS_OUTPUT_CURSOR_AHEAD,
        ),
    );
    status
}

/// The status that ends a stream whose cursor is before the oldest retained
/// output, naming where that output starts, `first_sequence`, so the caller
/// can continue from there. `None` once the journal itself is gone.
fn process_output_lagged_status(first_sequence: Option<u64>) -> Status {
    let mut status =
        Status::resource_exhausted(pplx_space_guest_process::status::PROCESS_OUTPUT_LAGGED_MESSAGE);
    let metadata = status.metadata_mut();
    metadata.insert(
        pplx_space_guest_process::status::ERROR_REASON_METADATA_KEY,
        tonic::metadata::MetadataValue::from_static(
            pplx_space_guest_process::status::PROCESS_OUTPUT_LAGGED,
        ),
    );
    if let Some(first_sequence) = first_sequence {
        metadata.insert(
            pplx_space_guest_process::status::PROCESS_OUTPUT_FIRST_SEQUENCE_METADATA_KEY,
            tonic::metadata::MetadataValue::from(first_sequence),
        );
    }
    status
}

fn evicted_process_journal_result(cursor: &ProcessJournalCursor) -> Result<ProcessEvent, Status> {
    match cursor.changed.borrow().clone() {
        ProcessJournalChange::Exit {
            event,
            next_sequence,
        } if cursor.next_sequence >= next_sequence => Ok(event),
        ProcessJournalChange::Exit { .. } => Err(process_output_lagged_status(None)),
        ProcessJournalChange::OutputChanged => Err(Status::resource_exhausted(
            "process replay state was evicted",
        )),
    }
}

fn process_started_event(process_id: &ProcessId, pid: Option<u32>) -> Result<ProcessEvent, Status> {
    let start_time = pplx_space_spaced_guest_protocol::system_time_to_proto(SystemTime::now())?;
    Ok(ProcessEvent {
        process_id: process_id.as_str().to_string(),
        pid,
        event: Some(
            pplx_space_spaced_guest_protocol::proto::bridge_guest::process_event::Event::Started(
                pplx_space_spaced_guest_protocol::proto::bridge_guest::ProcessStarted {
                    start_time: Some(start_time),
                },
            ),
        ),
    })
}

fn process_connected_event(
    process_id: &ProcessId,
    pid: Option<u32>,
    output_cursor: Option<u64>,
) -> ProcessEvent {
    ProcessEvent {
        process_id: process_id.as_str().to_string(),
        pid,
        event: Some(
            pplx_space_spaced_guest_protocol::proto::bridge_guest::process_event::Event::Connected(
                pplx_space_spaced_guest_protocol::proto::bridge_guest::ProcessConnected {
                    output_cursor,
                },
            ),
        ),
    }
}

fn process_stdout_event(process_id: &ProcessId, pid: Option<u32>, data: Vec<u8>) -> ProcessEvent {
    ProcessEvent {
        process_id: process_id.as_str().to_string(),
        pid,
        event: Some(
            pplx_space_spaced_guest_protocol::proto::bridge_guest::process_event::Event::Stdout(
                pplx_space_spaced_guest_protocol::proto::bridge_guest::ProcessOutput { data },
            ),
        ),
    }
}

fn process_stderr_event(process_id: &ProcessId, pid: Option<u32>, data: Vec<u8>) -> ProcessEvent {
    ProcessEvent {
        process_id: process_id.as_str().to_string(),
        pid,
        event: Some(
            pplx_space_spaced_guest_protocol::proto::bridge_guest::process_event::Event::Stderr(
                pplx_space_spaced_guest_protocol::proto::bridge_guest::ProcessOutput { data },
            ),
        ),
    }
}

struct ProcessOutputTask {
    task: tokio::task::JoinHandle<()>,
    source: OwnedFd,
}

impl ProcessOutputTask {
    fn writers_closed(&self) -> io::Result<bool> {
        use nix::poll::{PollFd, PollFlags, PollTimeout, poll};
        // POLLHUP observes the last writer closing even while unread bytes
        // remain. Waiting for the reader task instead confuses consumer
        // backpressure with a descendant keeping the pipe or PTY open.
        let mut sources = [PollFd::new(self.source.as_fd(), PollFlags::empty())];
        loop {
            match poll(&mut sources, PollTimeout::ZERO) {
                Ok(_) => {
                    let events = sources[0]
                        .revents()
                        .ok_or_else(|| io::Error::other("unrecognized output poll events"))?;
                    if events.contains(PollFlags::POLLHUP) {
                        return Ok(true);
                    }
                    if events.intersects(PollFlags::POLLERR | PollFlags::POLLNVAL) {
                        return Err(io::Error::other("output descriptor poll failed"));
                    }
                    return Ok(false);
                }
                Err(nix::errno::Errno::EINTR) => continue,
                Err(error) => return Err(error.into()),
            }
        }
    }
}

fn spawn_process_output_reader<R>(
    mut reader: R,
    source: OwnedFd,
    record: Arc<ProcessRecord>,
    process_id: ProcessId,
    pid: u32,
    kind: ProcessOutputKind,
) -> ProcessOutputTask
where
    R: AsyncRead + Unpin + Send + 'static,
{
    let task = tokio::spawn(async move {
        let mut buffer = vec![0; 8192];
        loop {
            match reader.read(&mut buffer).await {
                Ok(0) => break,
                Ok(n) => {
                    let Some(data) = buffer.get(..n) else {
                        break;
                    };
                    let event = match kind {
                        ProcessOutputKind::Stdout => {
                            process_stdout_event(&process_id, Some(pid), data.to_vec())
                        }
                        ProcessOutputKind::Stderr => {
                            process_stderr_event(&process_id, Some(pid), data.to_vec())
                        }
                    };
                    record.journal.publish_output(event).await;
                }
                Err(error) => {
                    tracing::warn!(
                        %error,
                        process_id = process_id.as_str(),
                        pid,
                        stream = kind.as_str(),
                        "process output reader failed"
                    );
                    break;
                }
            }
        }
    });
    ProcessOutputTask { task, source }
}

async fn drain_process_output_tasks(
    output_tasks: &mut VecDeque<ProcessOutputTask>,
    process_id: &ProcessId,
    pid: u32,
    abort_on_timeout: bool,
) -> bool {
    let mut fully_drained = true;
    loop {
        let drain = async {
            while let Some(output) = output_tasks.front_mut() {
                match (&mut output.task).await {
                    Ok(()) => {}
                    Err(error) if error.is_cancelled() => {}
                    Err(error) => tracing::warn!(%error, pid, "process output task failed"),
                }
                output_tasks.pop_front();
            }
        };
        if tokio::time::timeout(PROCESS_OUTPUT_DRAIN_TIMEOUT, drain)
            .await
            .is_ok()
        {
            return fully_drained;
        }

        let mut writers_open = false;
        // Inspect every source, including stderr behind a backpressured stdout.
        // Closed sources can finish delivering their finite buffered output at
        // the consumer's pace. Open sources keep the inherited-writer deadline.
        for output in output_tasks.iter() {
            if output.task.is_finished() {
                continue;
            }
            match output.writers_closed() {
                Ok(true) => {}
                Ok(false) => {
                    writers_open = true;
                    if abort_on_timeout {
                        output.task.abort();
                        fully_drained = false;
                    }
                }
                Err(error) => {
                    // An observation failure is not evidence for killing the
                    // process group. Bound our own reader and report the error.
                    tracing::warn!(%error, pid, "failed to observe process output closure");
                    output.task.abort();
                    fully_drained = false;
                }
            }
        }
        if writers_open {
            tracing::warn!(
                process_id = process_id.as_str(),
                pid,
                drain_timeout_ms = PROCESS_OUTPUT_DRAIN_TIMEOUT.as_millis() as u64,
                abort_on_timeout,
                "process output writers remained open after drain deadline"
            );
        }
        if !abort_on_timeout {
            return !writers_open;
        }
    }
}

enum ProcessExitOutcome {
    Exited(i32),
    Signaled(i32),
    TimedOut(i32),
    Unknown,
}

fn process_id_in_use() -> Status {
    Status::already_exists("process id is already in use by a running or retained process")
}

/// The command may have run: say so, rather than read as a start that failed.
fn process_replay_expired() -> Status {
    with_start_reason(
        Status::failed_precondition("process replay state expired"),
        pplx_space_guest_process::status::PROCESS_REPLAY_EXPIRED,
    )
}

fn validate_process_tag(tag: Option<String>) -> Result<Option<String>, Status> {
    if tag
        .as_ref()
        .is_some_and(|tag| tag.len() > MAX_PROCESS_TAG_BYTES || tag.contains('\0'))
    {
        return Err(Status::invalid_argument(
            "process tag must be NUL-free and at most 4096 bytes",
        ));
    }
    Ok(tag)
}

fn process_status_outcome(status: Option<std::process::ExitStatus>) -> ProcessExitOutcome {
    let Some(status) = status else {
        return ProcessExitOutcome::Unknown;
    };
    if let Some(code) = status.code() {
        return ProcessExitOutcome::Exited(code);
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        if let Some(signal) = status.signal() {
            return ProcessExitOutcome::Signaled(signal);
        }
    }
    ProcessExitOutcome::Unknown
}

/// Kill a child that has not been waited, and its process group.
fn kill_spawned_child(child: &mut std::process::Child) {
    let pid = child.id();
    // The child has not been waited, so its process-group identity cannot
    // have been reused.
    if let Ok(process_group) = i32::try_from(pid) {
        if let Err(error) = nix::sys::signal::killpg(
            nix::unistd::Pid::from_raw(process_group),
            nix::sys::signal::Signal::SIGKILL,
        ) && error != nix::errno::Errno::ESRCH
        {
            tracing::warn!(%error, pid, "failed to kill the process group of a spawned child");
        }
    } else {
        tracing::error!(pid, "child pid is outside the Unix process-group range");
    }
    // Also address the child directly, in case it leads no group or group
    // signalling failed.
    if let Err(error) = child.kill() {
        tracing::warn!(%error, pid, "failed to kill a spawned child");
    }
}

#[cfg(target_os = "linux")]
async fn drain_dispatch_tree(
    tree: Option<&Arc<crate::placement::DispatchTree>>,
    shutdown: &CancellationToken,
) {
    let Some(tree) = tree else { return };
    while !matches!(tree.drain(), Ok(true)) {
        tokio::select! {
            () = shutdown.cancelled() => break,
            () = tokio::time::sleep(Duration::from_millis(100)) => {}
        }
    }
}

fn terminate_and_reap_failed_start(
    mut child: OwnedChild,
    process_reservation: ProcessRecordReservation,
    inner: &crate::execution::ExecutionServiceInner,
) {
    child.kill();
    // Cleanup outlives the request and retains admission until reaping finishes.
    // A slow or failed kill must not allow unbounded unreaped failed starts.
    #[cfg(target_os = "linux")]
    let shutdown = inner.shutdown.clone();
    inner.process_tasks.spawn(async move {
        if let Err(error) = child.wait().await {
            tracing::warn!(%error, pid = child.id(), "failed to reap child after start failure");
        }
        #[cfg(target_os = "linux")]
        drain_dispatch_tree(process_reservation.tree.as_ref(), &shutdown).await;
        drop(process_reservation);
    });
}

fn process_exit_event(
    process_id: &ProcessId,
    pid: Option<u32>,
    outcome: ProcessExitOutcome,
) -> ProcessEvent {
    let outcome = match outcome {
        ProcessExitOutcome::Exited(exit_code) => {
            pplx_space_spaced_guest_protocol::proto::bridge_guest::process_exit::Outcome::Exited(
                pplx_space_spaced_guest_protocol::proto::bridge_guest::ProcessExited { exit_code },
            )
        }
        ProcessExitOutcome::Signaled(signal) => {
            pplx_space_spaced_guest_protocol::proto::bridge_guest::process_exit::Outcome::Signaled(
                pplx_space_spaced_guest_protocol::proto::bridge_guest::ProcessSignaled {
                    signal: Some(signal),
                },
            )
        }
        ProcessExitOutcome::TimedOut(signal) => {
            pplx_space_spaced_guest_protocol::proto::bridge_guest::process_exit::Outcome::TimedOut(
                pplx_space_spaced_guest_protocol::proto::bridge_guest::ProcessTimedOut {
                    signal: Some(signal),
                },
            )
        }
        ProcessExitOutcome::Unknown => {
            pplx_space_spaced_guest_protocol::proto::bridge_guest::process_exit::Outcome::Unknown(
                pplx_space_spaced_guest_protocol::proto::bridge_guest::ProcessUnknown {},
            )
        }
    };
    ProcessEvent {
        process_id: process_id.as_str().to_string(),
        pid,
        event: Some(
            pplx_space_spaced_guest_protocol::proto::bridge_guest::process_event::Event::Exit(
                pplx_space_spaced_guest_protocol::proto::bridge_guest::ProcessExit {
                    outcome: Some(outcome),
                },
            ),
        ),
    }
}

#[tonic::async_trait]
impl Process for ExecutionService {
    async fn close_dispatch(
        &self,
        request: Request<ProcessDispatch>,
    ) -> Result<Response<DispatchClosure>, Status> {
        #[cfg(not(target_os = "linux"))]
        {
            let _ = request;
            Err(Status::unimplemented("dispatch requires Linux"))
        }
        #[cfg(target_os = "linux")]
        {
            let dispatch = request.into_inner();
            if self.inner.dispatch_daemon.get() != Some(&dispatch.daemon_id) {
                return Err(Status::failed_precondition("dispatch daemon mismatch"));
            }
            let (mut closure, tree) = {
                let mut gate = self
                    .inner
                    .start_gate
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let closure = gate.settle(&dispatch, None)?;
                let tree = gate
                    .spent
                    .get(dispatch.operation_id.as_slice())
                    .and_then(|claim| claim.tree.clone());
                (closure, tree)
            };
            if let Some(tree) = tree {
                closure.tree_drained = tree.drain().map_err(map_io_error)?;
            }
            Ok(Response::new(closure))
        }
    }
    type StartStream =
        std::pin::Pin<Box<dyn futures_util::Stream<Item = Result<ProcessEvent, Status>> + Send>>;
    type ConnectProcessStream =
        std::pin::Pin<Box<dyn futures_util::Stream<Item = Result<ProcessEvent, Status>> + Send>>;
    type ListProcessesStream =
        std::pin::Pin<Box<dyn futures_util::Stream<Item = Result<ProcessInfo, Status>> + Send>>;

    async fn start(
        &self,
        mut request: Request<StartRequest>,
    ) -> Result<Response<Self::StartStream>, Status> {
        let _operation = self.inner.lifecycle.admit()?;
        crate::payload::check_message(
            request.get_ref(),
            pplx_space_spaced_guest_protocol::process_limits::MAX_MESSAGE_BYTES,
        )?;
        let received_at = Instant::now();
        #[cfg(target_os = "linux")]
        let (dispatch, deadline, withdrawal) = match request.get_ref().dispatch()? {
            Some(send) => {
                use pplx_space_spaced_guest_protocol::proto::operations::dispatch_start::Target;
                let Some(Target::Binding(binding)) = &send.target else {
                    return Err(Status::permission_denied("missing dispatch binding"));
                };
                let (deadline, withdrawal) = StartGate::deadline(binding, send.start_by)?;
                (Some(binding.clone()), Some(deadline), Some(withdrawal))
            }
            None => (None, None, None),
        };
        #[cfg(not(target_os = "linux"))]
        let (deadline, withdrawal) = (None, None);
        #[cfg(target_os = "linux")]
        let limits = self.launch_limits(&mut request)?;
        #[cfg(not(target_os = "linux"))]
        if request.get_ref().confinement.is_some() {
            return Err(Status::failed_precondition("confinement requires Linux"));
        }
        #[cfg(target_os = "linux")]
        let scope = limits.as_ref().map(|limits| limits.id());
        #[cfg(not(target_os = "linux"))]
        let scope = None;
        let ingress = request
            .extensions_mut()
            .remove::<pplx_space_common_grpc::RequestPermit>();
        let request = request.into_inner();
        let process_command =
            ProcessCommand::new(request.command).map_err(invalid_argument_status)?;
        let requested_cwd = request.cwd;
        let requested_env = request.env;
        let user = request
            .user
            .map(GuestUserName::parse)
            .transpose()
            .map_err(invalid_argument_status)?;
        let listed_user = user.as_ref().map(|user| user.as_str().to_string());
        let listed_tag = validate_process_tag(request.tag)?;

        // A caller-assigned id lets the control plane name the process before it
        // starts. A minted id cannot collide, so both cases share one identity
        // and one uniqueness check, taken again below under the start gate.
        let process_id = request
            .process_id
            .map(ProcessId::parse)
            .transpose()
            .map_err(invalid_argument_status)?
            .unwrap_or_else(ProcessId::new);
        // An assigned id that is already in use is a definitive answer, so give
        // it precedence over every later rejection and wait in this handler.
        // The data plane reconnects only on `AlreadyExists`, and a reconnect
        // re-sends Start whenever the first attach dropped before binding its
        // session, which is what a timed-out start leaves behind. Every later
        // step can fail or stall for such a retry of a still-running process:
        // the account lookup or PTY setup hits the descriptor limit,
        // `reserve_or_get` fails an idempotency key past
        // `IDEMPOTENCY_RECORD_TTL`, and `reserve` reports exhaustion when every
        // record slot holds a running process. Answering here also keeps the
        // outcome independent of the idempotency record's lifetime. Payload
        // admission in front of this handler, here and in spaced-host, still
        // applies: it runs before the request is decoded, so while every start
        // slot is held by a stalled spawn, a reconnect waits or is refused there
        // until `START_ADMISSION_HOLD_LIMIT` trades the stalled start's slots
        // for a detached-start slot.
        // Only a published process can be reconnected to. A same-key retry of
        // a start that is still publishing goes on to wait for its outcome.
        if self.inner.processes.is_published(&process_id) {
            return Err(process_id_in_use());
        }
        if self.inner.processes.evicted_ids().contains(&process_id) {
            return Err(process_replay_expired());
        }
        let account_name = user.unwrap_or_else(|| self.inner.default_operation_user.clone());
        #[cfg(target_os = "linux")]
        if let Some(rules) = self.active_rules()? {
            rules.require_user(&account_name)?;
        }
        let (account, _start_admission) = resolve_process_account(
            self.inner.process_tasks.clone(),
            self.inner.process_payload_slots.clone(),
            self.inner.start_admission.clone(),
            ingress,
            move || {
                GuestAccount::resolve(account_name).map_err(|error| {
                    let not_found = error.is_not_found();
                    let status = error.into_status();
                    if not_found {
                        with_start_reason(
                            status,
                            pplx_space_guest_process::status::PROCESS_START_USER,
                        )
                    } else {
                        status
                    }
                })
            },
        )
        .await?;
        let account_lookup = received_at.elapsed();
        let listed_command = process_command.argv().to_vec();
        let env = parse_env(requested_env);
        let listed_env = proto_env(&env);
        let default_cwd = self
            .inner
            .default_working_dir
            .as_deref()
            .map(|path| {
                path.to_str()
                    .ok_or_else(|| Status::internal("image working directory is not UTF-8"))
            })
            .transpose()?;
        // A command's explicit cwd wins over the image's WORKDIR.
        let cwd = requested_cwd
            .as_deref()
            .or(default_cwd)
            .map(|cwd| guest_path::normalize_for_account(cwd, &account))
            .transpose()?;
        let listed_cwd = cwd.as_ref().map(|cwd| cwd.expose().to_string());
        let timeout = withdrawal
            .or(validate_optional_timeout(request.timeout)?.map(ProcessTimeout::Relative));
        let background = request.background;
        let stdin_enabled = request.stdin;
        let pty_config = request.pty;
        let clean_env = request.clean_env;
        let idempotency_key =
            require_idempotency_key(request.idempotency_key.clone(), "process_start")?;

        let process_command = Pii::new(&process_command);
        let argv = process_command.expose_pii().argv();
        let Some((program, args)) = argv.split_first() else {
            return Err(Status::invalid_argument("command argv must not be empty"));
        };
        #[cfg(target_os = "linux")]
        let mut command = match &limits {
            Some(crate::confinement::LaunchPolicy::Selected(_, pin)) => {
                use std::os::unix::process::CommandExt;
                let mut command = Command::new(pin.path());
                command.as_std_mut().arg0(program);
                command
            }
            _ => Command::new(program),
        };
        #[cfg(not(target_os = "linux"))]
        let mut command = Command::new(program);
        command.args(args);
        if deadline.is_some() {
            command.env_clear();
        } else {
            account.login_environment(&mut command, account.shell());
        }
        let uses_pty = pty_config.is_some();
        if uses_pty {
            command.envs(PTY_DEFAULT_ENV);
        } else {
            command.process_group(0);
        }
        if !clean_env {
            self.inherit_process_env(&mut command).await;
        }
        apply_env(&mut command, &env);
        let working_dir = cwd
            .as_ref()
            .map(|cwd| std::path::Path::new(cwd.expose()))
            .unwrap_or(account.home());
        let spawn_progress = SpawnProgress::new().map_err(map_io_error)?;
        let placement = self.inner.guest_cgroups.as_deref();
        #[cfg(target_os = "linux")]
        let (tree, leaf) = match (&dispatch, placement) {
            (Some(binding), Some(parent)) => {
                let id = uuid::Uuid::from_slice(&binding.dispatch_id)
                    .map_err(|_| Status::invalid_argument("invalid dispatch id"))?;
                let (tree, placement) =
                    crate::placement::DispatchTree::create(parent, id, spawn_progress.clone())
                        .map_err(map_io_error)?;
                (Some(Arc::new(tree)), Some(placement))
            }
            _ => (None, None),
        };
        #[cfg(target_os = "linux")]
        let placement = leaf.as_ref().or(placement);
        self.prepare_workload(
            &mut command,
            &account,
            working_dir,
            &spawn_progress,
            placement,
        )?;
        let mut prepared_pty = pty_config
            .map(|pty_config| prepare_pty(pty_config.size))
            .transpose()?;
        if let Some(pty) = prepared_pty.as_mut() {
            let control_fd = pty.control_fd.as_raw_fd();
            // SAFETY: pre_exec runs this in the forked child before exec, and
            // the child gives up its inherited slave to `login_tty`.
            let configure = move || unsafe { configure_child_pty(control_fd) };
            // SAFETY: the pre_exec hook calls libc `login_tty` and captures a
            // pty slave fd kept open until `spawn` completes.
            unsafe {
                command.pre_exec(configure);
            }
        } else {
            if stdin_enabled {
                command.stdin(std::process::Stdio::piped());
            } else {
                command.stdin(std::process::Stdio::null());
            }
            command.stdout(std::process::Stdio::piped());
            command.stderr(std::process::Stdio::piped());
        }
        let reservation = match self
            .inner
            .idempotency
            .reserve_or_get(idempotency_key)
            .await?
        {
            IdempotencyLookup::Completed(Ok(IdempotencyRecord::ProcessStarted {
                instance,
                process_id,
                scope: previous,
            })) => {
                if previous != scope {
                    return Err(Status::failed_precondition(
                        "start key belongs to another launch profile",
                    ));
                }
                // A lost Start response may hide both identity and earlier output.
                // Recover the original stream, rather than attaching at its tail.
                let replay = self
                    .inner
                    .processes
                    .replay(&process_id, None, Some(&instance), Some(0), false)
                    .ok_or_else(process_replay_expired)?;
                return Ok(Response::new(
                    replay_process_event_stream(replay) as Self::StartStream
                ));
            }
            IdempotencyLookup::Completed(Err(status)) => return Err(status),
            IdempotencyLookup::Reserved(reservation) => reservation,
        };

        #[cfg(target_os = "linux")]
        if let Some(rules) = self.active_rules()? {
            match limits {
                Some(policy) => {
                    policy
                        .configure(self, &_start_admission, &rules, &mut command)
                        .await?
                }
                None => rules.configure(&mut command, None)?,
            }
        }
        // The last hook, so it runs only once every other one has.
        spawn_progress.record_exec(&mut command, deadline);
        // Before the start begins: a refused thread ends this start with its
        // key released, so a retry with the same key can succeed.
        let spawn_thread = SpawnThread::start(None).map_err(|error| {
            crate::refused(Status::unavailable(format!(
                "cannot start a process spawn thread: {error}"
            )))
        })?;

        // Cancellation while waiting for admission has no effect to replay:
        // the unstarted reservation releases its key on Drop. From `begin` until
        // the owner below is tracked there are no suspension points, and from
        // then on the owner, not this request, carries the start through
        // publication and supervisor handoff.
        let start_gate = self
            .inner
            .start_gate
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        crate::execution::require_running(&self.inner.shutdown)?;
        // Re-claim the identity inside the gate. The check at the top of this
        // handler is reachable across suspension points, so on its own it would
        // let two starts carrying the same assigned id both pass and have the
        // second publication replace the first, leaving its live process
        // unreachable. The claim is authoritative until the record is
        // published, and it is taken before `spawn` so a refused start never
        // leaves a child behind.
        let process_id_claim = match self.inner.processes.claim(&process_id) {
            Ok(claim) => claim,
            Err(ProcessIdTaken::Published) => return Err(process_id_in_use()),
            // A reconnect cannot succeed either: the record is gone.
            Err(ProcessIdTaken::Evicted) => return Err(process_replay_expired()),
            // `AlreadyExists` would send the caller to reconnect, which cannot
            // succeed until the other start publishes its process.
            Err(ProcessIdTaken::Starting) => {
                return Err(Status::unavailable(
                    "process id is held by a start that has not published its process yet; retry",
                ));
            }
        };
        // Only a new identity may displace another process's history.
        let process_reservation = self.inner.processes.reserve(scope)?;
        #[cfg(target_os = "linux")]
        let (start_gate, process_reservation) = {
            let mut gate = start_gate;
            let mut slot = process_reservation;
            if let Some(binding) = &dispatch {
                if deadline
                    .is_none_or(|(wall, mono)| SystemTime::now() >= wall || Instant::now() >= mono)
                {
                    return Err(Status::deadline_exceeded("dispatch deadline elapsed"));
                }
                slot.dispatch_id = Some(
                    binding
                        .dispatch_id
                        .as_slice()
                        .try_into()
                        .map_err(|_| Status::invalid_argument("invalid dispatch id"))?,
                );
                let tree =
                    tree.ok_or_else(|| Status::failed_precondition("missing dispatch tree"))?;
                gate.settle(binding, Some(tree.clone()))?;
                slot.tree = Some(tree);
            }
            (gate, slot)
        };
        let operation = reservation.begin()?;
        let request_lifetime = _start_admission.request_lifetime();
        let launch = ProcessLaunch {
            command,
            spawn_progress,
            prepared_pty,
            stdin_enabled,
            info: ProcessInfo {
                process_id: process_id.as_str().to_string(),
                pid: 0,
                command: listed_command,
                cwd: listed_cwd,
                env: listed_env,
                user: listed_user,
                tag: listed_tag,
                pty: Some(uses_pty),
                exit: None,
                ended_at: None,
            },
            timeout,
            process_id: process_id.clone(),
            spawn_thread,
            claim: process_id_claim,
            process_reservation,
            start_admission: _start_admission,
            account_lookup,
            inner: Arc::clone(&self.inner),
        };
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        self.inner.process_tasks.spawn(async move {
            // The request may be gone. The process stays supervised either way,
            // and a same-key retry replays it.
            match launch.run(operation).await {
                Ok(LaunchedProcess {
                    pid,
                    started,
                    cursor,
                    supervision,
                }) => {
                    let _ = started_tx.send(Ok((pid, started, cursor)));
                    supervision.run().await;
                }
                Err(status) => {
                    let _ = started_tx.send(Err(status));
                }
            }
        });
        drop(start_gate);

        let (pid, started, cursor) = request_lifetime
            .observe(started_rx)
            .await
            .map_err(|_| Status::internal("process start ended without a result"))??;
        tracing::debug!(
            command = "bridge_guest_process_start",
            process_id = %process_id,
            pid,
            background,
            "spaced bridge guest command succeeded"
        );
        Ok(Response::new(
            process_event_stream_with_prefix(vec![started], Some(cursor)) as Self::StartStream,
        ))
    }

    async fn connect_process(
        &self,
        request: Request<ConnectProcessRequest>,
    ) -> Result<Response<Self::ConnectProcessStream>, Status> {
        let _operation = self.inner.lifecycle.admit()?;
        crate::payload::check_message(
            request.get_ref(),
            pplx_space_spaced_guest_protocol::process_limits::MAX_MESSAGE_BYTES,
        )?;
        let request = request.into_inner();
        let process_id = ProcessId::parse(request.process_id).map_err(invalid_argument_status)?;
        // Validate the field for wire compatibility, but do not turn it into a
        // total stream-lifetime deadline here. ECW and native callers own
        // their outer stream budgets; enforcing the same value again in the
        // guest can truncate a healthy, continuously producing process.
        validate_optional_timeout(request.timeout)?;
        let replay = self
            .inner
            .processes
            .replay(
                &process_id,
                request.dispatch_id.as_deref(),
                None,
                request.output_cursor,
                request.resume_from_oldest_retained,
            )
            .ok_or_else(|| Status::not_found("process not found"))?;
        let pid = match &replay {
            ProcessReplay::Running { started, .. } | ProcessReplay::Completed { started, .. } => {
                started.pid
            }
        };
        let stream = match replay {
            ProcessReplay::Running { cursor, .. } => {
                let output_cursor = request.output_cursor.map(|_| cursor.next_sequence);
                process_event_stream_with_prefix(
                    vec![process_connected_event(&process_id, pid, output_cursor)],
                    Some(cursor),
                )
            }
            replay @ ProcessReplay::Completed { .. } => replay_process_event_stream(replay),
        };
        tracing::debug!(
            command = "bridge_guest_process_connect",
            process_id = %process_id,
            ?pid,
            "spaced bridge guest command succeeded"
        );
        Ok(Response::new(stream as Self::ConnectProcessStream))
    }

    async fn list_processes(
        &self,
        request: Request<ListProcessesRequest>,
    ) -> Result<Response<Self::ListProcessesStream>, Status> {
        #[cfg(target_os = "linux")]
        let _operation = if request.get_ref().process_id.is_some() {
            self.admit_drain()?
        } else {
            self.inner.lifecycle.admit()?
        };
        #[cfg(not(target_os = "linux"))]
        let _operation = self.inner.lifecycle.admit()?;
        crate::payload::check_message(
            request.get_ref(),
            pplx_space_spaced_guest_protocol::process_limits::MAX_MESSAGE_BYTES,
        )?;
        let request = request.into_inner();
        let processes = match request.dispatch_id.as_deref() {
            Some(id) => {
                let target = request.process_id.as_deref().ok_or_else(|| {
                    Status::invalid_argument("dispatch inspection requires a process")
                })?;
                self.inner
                    .processes
                    .list_bound(request.include_exited, Some(target), Some(id))
            }
            None => self
                .inner
                .processes
                .list(request.include_exited, request.process_id.as_deref()),
        };
        tracing::debug!(
            command = "bridge_guest_process_list",
            count = processes.len(),
            "spaced bridge guest command succeeded"
        );
        Ok(Response::new(
            Box::pin(tokio_stream::iter(processes.into_iter().map(Ok)))
                as Self::ListProcessesStream,
        ))
    }

    async fn send_signal(
        &self,
        request: Request<SendSignalRequest>,
    ) -> Result<Response<SendSignalResponse>, Status> {
        #[cfg(target_os = "linux")]
        let _operation = if request.get_ref().signal == libc::SIGKILL {
            self.admit_drain()?
        } else {
            self.inner.lifecycle.admit()?
        };
        #[cfg(not(target_os = "linux"))]
        let _operation = self.inner.lifecycle.admit()?;
        crate::payload::check_message(
            request.get_ref(),
            pplx_space_spaced_guest_protocol::process_limits::MAX_MESSAGE_BYTES,
        )?;
        let request = request.into_inner();
        let process_id = ProcessId::parse(request.process_id).map_err(invalid_argument_status)?;
        let signal =
            ProcessSignal::try_from_i32(request.signal).map_err(invalid_argument_status)?;
        let handle = self
            .inner
            .processes
            .get_running(&process_id)
            .ok_or_else(|| Status::not_found("process not found"))?;
        let kill = signal.as_i32() == libc::SIGKILL;
        match handle.signal_handle.signal(signal) {
            Ok(()) => {}
            // The leader can be reaped while buffered output still awaits its reader.
            Err(error) if kill && error.code() == tonic::Code::NotFound => {}
            Err(error) => return Err(error),
        }
        if kill {
            handle.journal.release_backpressure();
        }
        tracing::debug!(
            command = "bridge_guest_process_send_signal",
            process_id = %process_id,
            pid = handle.info.pid,
            "spaced bridge guest command succeeded"
        );
        Ok(Response::new(SendSignalResponse {}))
    }

    async fn send_input(
        &self,
        mut request: Request<SendInputRequest>,
    ) -> Result<Response<SendInputResponse>, Status> {
        let _operation = self.inner.lifecycle.admit()?;
        let _admission = crate::payload::admit(
            &mut request,
            &self.inner.process_payload_slots,
            1,
            pplx_space_grpc_metrics::payload::Budget::GuestProcess,
            pplx_space_spaced_guest_protocol::process_limits::MAX_MESSAGE_BYTES,
        )?;
        let mut request = request.into_inner();
        let process_id = ProcessId::parse(std::mem::take(&mut request.process_id))
            .map_err(invalid_argument_status)?;
        let record = self
            .inner
            .processes
            .get_running(&process_id)
            .ok_or_else(|| Status::not_found("process not found"))?;
        record.write_stdin(&request.data).await?;
        tracing::debug!(
            command = "bridge_guest_process_send_input",
            process_id = %process_id,
            bytes = request.data.len(),
            "spaced bridge guest command succeeded"
        );
        Ok(Response::new(SendInputResponse {}))
    }

    async fn close_stdin(
        &self,
        request: Request<CloseStdinRequest>,
    ) -> Result<Response<CloseStdinResponse>, Status> {
        let _operation = self.inner.lifecycle.admit()?;
        crate::payload::check_message(
            request.get_ref(),
            pplx_space_spaced_guest_protocol::process_limits::MAX_MESSAGE_BYTES,
        )?;
        let request = request.into_inner();
        let process_id = ProcessId::parse(request.process_id).map_err(invalid_argument_status)?;
        let record = self
            .inner
            .processes
            .get_running(&process_id)
            .ok_or_else(|| Status::not_found("process not found"))?;
        record.close_stdin().await?;
        tracing::debug!(
            command = "bridge_guest_process_close_stdin",
            process_id = %process_id,
            "spaced bridge guest command succeeded"
        );
        Ok(Response::new(CloseStdinResponse {}))
    }

    async fn resize_pty(
        &self,
        request: Request<ResizePtyRequest>,
    ) -> Result<Response<ResizePtyResponse>, Status> {
        let _operation = self.inner.lifecycle.admit()?;
        crate::payload::check_message(
            request.get_ref(),
            pplx_space_spaced_guest_protocol::process_limits::MAX_MESSAGE_BYTES,
        )?;
        let request = request.into_inner();
        let process_id = ProcessId::parse(request.process_id).map_err(invalid_argument_status)?;
        let size = request
            .size
            .ok_or_else(|| Status::invalid_argument("pty size is required"))?;
        let record = self
            .inner
            .processes
            .get_running(&process_id)
            .ok_or_else(|| Status::not_found("process not found"))?;
        record.resize_pty(size)?;
        tracing::debug!(
            command = "bridge_guest_process_resize_pty",
            process_id = %process_id,
            "spaced bridge guest command succeeded"
        );
        Ok(Response::new(ResizePtyResponse {}))
    }
}

#[cfg(all(test, unix))]
mod tests;
