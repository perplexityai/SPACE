//! The drain's work: the suspends, snapshot publications and uploads it starts
//! as detached state writers, and what it remembers of them between passes.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, MutexGuard};
use std::time::Instant;

use super::planner::*;
use crate::proto::EnqueueArtifactBackupRequest;
use crate::service::grpc_lifecycle::{BackupCaller, SuspendRequestContext};
use crate::service::write_gate::DrainCompatible;
use crate::service::*;
use pplx_space_events::SandboxEventTrigger;

/// How many sandboxes the drain's suspends and publications may hold on the
/// node at once, from each one's start until the upload it leaves pending
/// ends, unless
/// [`DRAIN_NODE_WINDOW_ENV`] sets another positive number. Beside the idle
/// auto-suspend scheduler's 8, at most 16 suspends from these two callers
/// reach node-manager's Filesystem lane at once, below the 20 arrivals (4
/// permits and 16 waiting, its default) past which the lane refuses one,
/// which would roll that suspend back. The lane is shared: a caller's
/// suspend or snapshot, a snapshot rollback or restore, the rootfs sends and
/// receives, a sandbox instance's creation and a guest sync arrive there
/// too, so this keeps the drain and the scheduler from filling it, not every
/// caller. The uploads themselves are narrower still: sandbox-manager's
/// snapshot-upload worker runs 4 jobs of its kind at once.
pub(super) const DEFAULT_DRAIN_NODE_WINDOW: usize = 8;

/// The largest window [`DRAIN_NODE_WINDOW_ENV`] may set: with the idle
/// auto-suspend scheduler's 8, 12 drain suspends make the lane's default 20
/// arrivals, the most those two callers take without refusing one of their
/// own suspends, whatever else shares the lane.
pub(super) const MAX_DRAIN_NODE_WINDOW: usize = 12;

pub(super) const DRAIN_NODE_WINDOW_ENV: &str = "SPACE_DRAIN_NODE_WINDOW";

/// How long one `DrainNode` call may run, its scans included, before it
/// answers `DeadlineExceeded` and frees the node for the next call: under
/// the control plane's own timeout for the call, so the node answers first.
pub(super) const DRAIN_CALL_TIMEOUT: Duration = Duration::from_secs(45);

/// How long one kind of the drain's work on a sandbox waits, after its
/// second failure in a row under the generation, before it is eligible to
/// start again. A single failure waits nothing, so the next call retries it;
/// each failure after the second doubles the wait ([`retry_backoff`]).
pub(super) const DRAIN_RETRY_BACKOFF_BASE: Duration = Duration::from_secs(5);

/// The longest wait [`retry_backoff`] gives: work that keeps failing, such as
/// the suspend of a VM whose capture the control plane keeps refusing, is
/// eligible again every five minutes, plus how long each attempt takes,
/// until the generation ends. Eligible work still goes through the pass's
/// ordinary admission (the window, the cache disk, the hold, an upload job
/// still active), so the cap bounds when work may start, not when it does.
/// The drain keeps one upload failure per sandbox, so the bound holds for an
/// upload only while it is the one artifact of its sandbox that keeps
/// failing: two that keep failing replace each other's failure and restart
/// its count, and one of their uploads can start on every call.
pub(super) const DRAIN_RETRY_BACKOFF_CAP: Duration = Duration::from_secs(5 * 60);

/// How long, from the end of its `attempts`-th failure in a row, work waits
/// before it is eligible to start again: nothing after the first,
/// [`DRAIN_RETRY_BACKOFF_BASE`] after the second, doubled for each failure
/// after that, at most [`DRAIN_RETRY_BACKOFF_CAP`].
pub(super) fn retry_backoff(attempts: u32) -> Duration {
    let Some(doublings) = attempts.checked_sub(2) else {
        return Duration::ZERO;
    };
    // Seven doublings of the base are past the cap already.
    DRAIN_RETRY_BACKOFF_BASE
        .saturating_mul(1 << doublings.min(7))
        .min(DRAIN_RETRY_BACKOFF_CAP)
}

/// [`DEFAULT_DRAIN_NODE_WINDOW`], or the positive number
/// [`DRAIN_NODE_WINDOW_ENV`] sets, at most [`MAX_DRAIN_NODE_WINDOW`].
pub(in crate::service) fn drain_node_window_from_env() -> usize {
    drain_node_window(std::env::var(DRAIN_NODE_WINDOW_ENV).ok().as_deref())
}

/// The window `raw`, [`DRAIN_NODE_WINDOW_ENV`]'s value, sets: a number
/// above [`MAX_DRAIN_NODE_WINDOW`], however large, is lowered to it.
pub(super) fn drain_node_window(raw: Option<&str>) -> usize {
    let Some(raw) = raw else {
        return DEFAULT_DRAIN_NODE_WINDOW;
    };
    let trimmed = raw.trim();
    // The parser reports an overflow as soon as the digits overflow, before
    // it reaches a trailing non-digit, so only a value of digits alone is a
    // number too large.
    let digits = trimmed.strip_prefix('+').unwrap_or(trimmed);
    let parsed = match trimmed.parse::<usize>() {
        Err(error)
            if *error.kind() == std::num::IntErrorKind::PosOverflow
                && digits.bytes().all(|byte| byte.is_ascii_digit()) =>
        {
            Some(usize::MAX)
        }
        parsed => parsed.ok().filter(|window| *window > 0),
    };
    match parsed {
        Some(window) if window > MAX_DRAIN_NODE_WINDOW => {
            tracing::warn!(
                var = DRAIN_NODE_WINDOW_ENV,
                raw = %raw,
                max = MAX_DRAIN_NODE_WINDOW,
                "drain window above the most the drain and the idle auto-suspend can have on \
                 node-manager's Filesystem lane; using the largest window"
            );
            MAX_DRAIN_NODE_WINDOW
        }
        Some(window) => window,
        None => {
            tracing::warn!(
                var = DRAIN_NODE_WINDOW_ENV,
                raw = %raw,
                default = DEFAULT_DRAIN_NODE_WINDOW,
                "not a positive drain window; using the default"
            );
            DEFAULT_DRAIN_NODE_WINDOW
        }
    }
}

/// The drain's work in flight in this process, by sandbox, and what it
/// remembers between calls.
pub(in crate::service) struct DrainActions {
    /// How many sandboxes the drain's suspends and snapshot publications may
    /// hold at once ([`DEFAULT_DRAIN_NODE_WINDOW`]).
    pub(super) window: usize,
    /// Taken for the whole of one `DrainNode` call, drain or cancel, so one
    /// runs at a time and each plans with the work earlier ones started,
    /// from the seal as it stands.
    call: CallSlot,
    /// Taken for the whole of one cheap `PreviewDrainNode` call, so one
    /// cheap preview runs at a time.
    preview: CallSlot,
    /// Taken for the whole of one full `PreviewDrainNode` call
    /// (`include_orphan_inventory`), so one full preview runs at a time. Its
    /// own slot: a full preview's orphan walk can take
    /// [`ORPHAN_INVENTORY_DEADLINE`](super::rpc::ORPHAN_INVENTORY_DEADLINE),
    /// and a cheap preview meanwhile still runs.
    full_preview: CallSlot,
    /// How long one call may run ([`DRAIN_CALL_TIMEOUT`]).
    pub(super) call_timeout: Duration,
    /// The generation a call has said to evacuate under: the drain suspends
    /// started sandboxes under it from then on, until a cancel or another
    /// generation, whatever a later call under it says. In memory only, so
    /// after a restart the drain holds again until a call says to evacuate.
    evacuating: Mutex<Option<u64>>,
    /// The last live call named this worker for the generation. An older
    /// controller or a restart provides no such placement.
    cleanup_generation: Mutex<Option<u64>>,
    /// The action running for each sandbox, with the disk its suspend
    /// reserves.
    running: Mutex<BTreeMap<String, RunningAction>>,
    /// The failures under the generation they happened under; a pass under
    /// another generation starts from none.
    failures: Mutex<(Option<u64>, DrainFailures)>,
    /// How far a test has moved the drain's clock ([`Self::now`]) ahead.
    #[cfg(test)]
    clock_offset: Mutex<Duration>,
}

impl Default for DrainActions {
    fn default() -> Self {
        Self::with_window(DEFAULT_DRAIN_NODE_WINDOW)
    }
}

impl DrainActions {
    pub(in crate::service) fn with_window(window: usize) -> Self {
        Self {
            window: window.max(1),
            call: CallSlot::default(),
            preview: CallSlot::default(),
            full_preview: CallSlot::default(),
            call_timeout: DRAIN_CALL_TIMEOUT,
            evacuating: Mutex::default(),
            cleanup_generation: Mutex::default(),
            running: Mutex::default(),
            failures: Mutex::default(),
            #[cfg(test)]
            clock_offset: Mutex::default(),
        }
    }

    /// The time the drain's retry backoff runs on: when an action failed and
    /// the pass that plans it again.
    pub(super) fn now(&self) -> Instant {
        #[cfg(test)]
        return Instant::now() + *lock(&self.clock_offset);
        #[cfg(not(test))]
        Instant::now()
    }

    /// Move the drain's clock ahead by `by`.
    #[cfg(test)]
    pub(super) fn advance(&self, by: Duration) {
        *lock(&self.clock_offset) += by;
    }

    /// Take the call slot for one `DrainNode` call until the guard drops,
    /// or refuse the call with `Aborted` and
    /// [`DRAIN_CALL_IN_PROGRESS_MARKER`] while another holds it.
    pub(super) fn enter_call(&self) -> Result<CallGuard<'_>, Status> {
        self.call.enter().ok_or_else(|| {
            Status::aborted(format!(
                "{DRAIN_CALL_IN_PROGRESS_MARKER}; this call changed nothing, retry it"
            ))
        })
    }

    /// Take the preview slot for one cheap `PreviewDrainNode` call until the
    /// guard drops, or refuse the preview with `Aborted` and
    /// [`DRAIN_CALL_IN_PROGRESS_MARKER`] while another cheap one holds it.
    pub(super) fn enter_preview(&self) -> Result<CallGuard<'_>, Status> {
        enter_preview_slot(&self.preview)
    }

    /// Take the full preview slot for one full `PreviewDrainNode` call until
    /// the guard drops, or refuse the preview as [`Self::enter_preview`] does
    /// while another full one holds it.
    pub(super) fn enter_full_preview(&self) -> Result<CallGuard<'_>, Status> {
        enter_preview_slot(&self.full_preview)
    }

    /// Evacuate under `generation` from now on, the node sealed under it.
    pub(super) fn evacuate(&self, generation: u64) {
        *lock(&self.evacuating) = Some(generation);
    }

    /// Whether a call under `generation` has said to evacuate.
    pub(super) fn evacuating(&self, generation: u64) -> bool {
        *lock(&self.evacuating) == Some(generation)
    }

    /// Forget the evacuating, at a cancel.
    pub(super) fn stop_evacuating(&self) {
        *lock(&self.evacuating) = None;
        self.set_cleanup_generation(None);
    }

    pub(in crate::service) fn set_cleanup_generation(&self, generation: Option<u64>) {
        *lock(&self.cleanup_generation) = generation;
    }

    pub(super) fn cleaning(&self, generation: u64) -> bool {
        self.evacuating(generation) && *lock(&self.cleanup_generation) == Some(generation)
    }

    pub(super) fn running(&self) -> BTreeMap<String, RunningAction> {
        lock(&self.running).clone()
    }

    /// Mark `action` running for `sandbox_id`, holding what it reserves
    /// until it finishes; false when something already is.
    pub(super) fn start(&self, sandbox_id: &str, action: RunningAction) -> bool {
        let mut running = lock(&self.running);
        if running.contains_key(sandbox_id) {
            return false;
        }
        running.insert(sandbox_id.to_owned(), action);
        true
    }

    /// End `sandbox_id`'s running action, started under `generation`, keeping
    /// `failure` as its last one, with the artifact an upload uploaded, if it
    /// failed and the failures are still that generation's. The failure is
    /// recorded before the action leaves `running`: a pass reads `running`
    /// before `failures`, so the next pass under that generation that no
    /// longer sees the action running sees its failure. A failure counts one
    /// more in a row for its kind of work on the sandbox, which is then
    /// eligible to start again [`retry_backoff`] after now, the action's end;
    /// a success clears its kind's count. An upload's count is its artifact's:
    /// a failure of another artifact starts it again from one, and only a
    /// success of the same artifact clears it. An upload fails or succeeds
    /// when the drain's action ends, its read of the job and its enqueue, not
    /// when the job it enqueued later fails or completes: the worker's job
    /// doesn't call this, so a job that completes leaves the count until the
    /// drain no longer works on the sandbox ([`Self::keep_failures_of`]).
    pub(super) fn finish(&self, generation: u64, sandbox_id: &str, failure: Option<String>) {
        self.finish_with_declined_capture(generation, sandbox_id, failure, None);
    }

    fn finish_with_declined_capture(
        &self,
        generation: u64,
        sandbox_id: &str,
        failure: Option<String>,
        declined: Option<String>,
    ) {
        let target = lock(&self.running)
            .get(sandbox_id)
            .map(|action| (action.kind(), action.artifact().map(str::to_owned)));
        if let Some((kind, artifact)) = target {
            let artifact = artifact.or(declined);
            let mut failures = lock(&self.failures);
            if failures.0 == Some(generation) {
                let key = (sandbox_id.to_owned(), kind);
                match failure {
                    Some(reason) => {
                        let attempts = failures
                            .1
                            .get(&key)
                            .filter(|last| last.artifact == artifact)
                            .map_or(0, |last| last.attempts)
                            + 1;
                        let retry_at = self.now() + retry_backoff(attempts);
                        failures.1.insert(
                            key,
                            DrainFailure {
                                reason,
                                artifact,
                                attempts,
                                retry_at,
                            },
                        );
                    }
                    None => {
                        if failures
                            .1
                            .get(&key)
                            .is_some_and(|last| last.artifact == artifact)
                        {
                            failures.1.remove(&key);
                        }
                    }
                }
            }
        }
        lock(&self.running).remove(sandbox_id);
    }

    /// The failures under `generation`; another generation's are forgotten first.
    pub(super) fn failures(&self, generation: u64) -> DrainFailures {
        let mut failures = lock(&self.failures);
        if failures.0 != Some(generation) {
            *failures = (Some(generation), DrainFailures::new());
        }
        failures.1.clone()
    }

    /// Forget the failures of every sandbox the drain no longer works on.
    pub(super) fn keep_failures_of(&self, working: &BTreeSet<String>) {
        lock(&self.failures)
            .1
            .retain(|(sandbox_id, _), _| working.contains(sandbox_id));
    }

    /// Wait, at most ten seconds, until no drain action is running.
    #[cfg(test)]
    pub(super) async fn wait_idle(&self) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while !self.running().is_empty() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("drain actions finish within ten seconds");
    }
}

pub(super) use pplx_space_rpc_contracts::drain_node_signals::DRAIN_CALL_IN_PROGRESS_MARKER;

/// The failure of an upload the backup worker gave up on with `error`: the
/// error alone, which the planner names the last upload's failure.
pub(super) fn upload_gave_up(error: String) -> Status {
    Status::unavailable(error)
}

/// A slot one call holds at a time ([`CallGuard`]).
#[derive(Debug, Default)]
pub(super) struct CallSlot(AtomicBool);

impl CallSlot {
    /// The slot until the guard drops, or none while another call holds it.
    pub(super) fn enter(&self) -> Option<CallGuard<'_>> {
        self.0
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .ok()
            .map(|_| CallGuard(&self.0))
    }
}

/// Holds a [`CallSlot`] until dropped, however the call ends: answered,
/// failed, timed out, or dropped by a caller that went away.
#[must_use = "dropping the guard frees the slot"]
#[derive(Debug)]
pub(super) struct CallGuard<'slot>(&'slot AtomicBool);

impl Drop for CallGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

fn enter_preview_slot(slot: &CallSlot) -> Result<CallGuard<'_>, Status> {
    slot.enter().ok_or_else(|| {
        Status::aborted(format!(
            "{DRAIN_CALL_IN_PROGRESS_MARKER}; this preview changed nothing, retry it"
        ))
    })
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    // Every critical section leaves its map whole before it can panic.
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl SandboxManagerService {
    /// Start what the plan asks for that isn't already running. Each action
    /// is a detached state writer: once a restart handoff closes admission,
    /// nothing starts, and a call to the next process starts it.
    pub(super) fn start_actions(&self, generation: u64, plan: &mut DrainPlan) {
        for action in std::mem::take(&mut plan.actions) {
            let (sandbox_id, kind) = action.target();
            let sandbox_id = sandbox_id.to_owned();
            if !self.drain_actions.start(&sandbox_id, action.running()) {
                continue;
            }
            let service = self.clone();
            let task_sandbox_id = sandbox_id.clone();
            // A state writer, so a restart handoff waits for it rather than
            // letting the next process start the same work beside it.
            let spawned = self.spawn_detached_state_writer("NodeDrain", &sandbox_id, async move {
                let disposal = match &action {
                    PlannedAction::Dispose { artifact_id, .. } => Some(artifact_id.clone()),
                    _ => None,
                };
                let result = service.run_drain_action(generation, action).await;
                if let Err(status) = &result {
                    tracing::warn!(
                        sandbox_id = %task_sandbox_id,
                        action = kind.as_str(),
                        error = %status,
                        "node drain action failed; planned again once its retry backoff has passed"
                    );
                }
                // A refused handoff leaves the durable capture in place.
                // A busy owner or failed transport instead retries the check.
                let declined = disposal.filter(|_| {
                    matches!(&result, Err(status)
                    if status.code() == tonic::Code::FailedPrecondition)
                });
                service.drain_actions.finish_with_declined_capture(
                    generation,
                    &task_sandbox_id,
                    result.err().map(|status| status.message().to_owned()),
                    declined,
                );
            });
            if spawned.is_err() {
                // Draining for a restart: a call to the next process starts it.
                self.drain_actions.finish(generation, &sandbox_id, None);
            }
        }
    }

    /// Run one action, only while the node is still sealed under `generation`:
    /// once a cancel or a later drain has taken over, a later call plans
    /// again.
    pub(super) async fn run_drain_action(
        &self,
        generation: u64,
        action: PlannedAction,
    ) -> Result<(), Status> {
        if self.activation_seal.status().sealed_generation != Some(generation) {
            return Ok(());
        }
        match action {
            PlannedAction::DisposeCreated { sandbox_id } => {
                self.dispose_created_initialization(generation, &sandbox_id)
                    .await
            }
            PlannedAction::DisposeDownload { sandbox_id } => {
                self.drain_restore_download(generation, &sandbox_id).await
            }
            PlannedAction::Dispose {
                sandbox_id,
                artifact_id,
            } => {
                self.dispose_suspended_copy(generation, &sandbox_id, &artifact_id)
                    .await
            }
            PlannedAction::Suspend {
                sandbox_id, from, ..
            } => self.drain_suspend(generation, &sandbox_id, from).await,
            PlannedAction::PublishSnapshot { sandbox_id } => {
                self.publish_unpinned_snapshot(sandbox_id).await
            }
            PlannedAction::CheckCapture {
                sandbox_id,
                artifact_id,
            } => {
                self.check_retained_capture(generation, &sandbox_id, &artifact_id)
                    .await
            }
            PlannedAction::Upload {
                sandbox_id,
                artifact_id,
                kind,
            } => {
                // The backup worker retries an upload itself; one it gave up on
                // counts as one failure of the drain's, and the enqueue below
                // starts it again.
                let gave_up = self.failed_upload(&artifact_id)?;
                self.enqueue_artifact_backup_authorized(
                    EnqueueArtifactBackupRequest {
                        sandbox_id,
                        expected_artifact_kind: crate::proto::ArtifactKind::from(kind) as i32,
                        source: Some(
                            crate::proto::enqueue_artifact_backup_request::Source::LocalArtifactId(
                                artifact_id,
                            ),
                        ),
                    },
                    BackupCaller::NodeDrain,
                )
                .await?;
                gave_up.map_or(Ok(()), |error| Err(upload_gave_up(error)))
            }
        }
    }

    /// A location lookup is placement-scoped. Use eviction's exact readiness
    /// proof instead, even on a former host. A definite miss may permit a
    /// fenced retry of the same bytes. Disposal requires independent proof
    /// of permanent retirement, not a miss.
    async fn check_retained_capture(
        &self,
        generation: u64,
        id: &str,
        expected: &str,
    ) -> Result<(), Status> {
        // As for suspend, exclude resident Resume before taking publication
        // ownership. A seal alone doesn't cover a request already admitted.
        let _wake = if self.drain_actions.cleaning(generation) {
            Some(self.auto_lifecycle.wake_lock(id).lock_owned().await)
        } else {
            None
        };
        let (row, _guard) = self
            .lock_artifact_for_sandbox(id, DrainCompatible::DrainPublication)
            .await?;
        let Some(artifact) = row.current_local_artifact_id else {
            return Ok(());
        };
        if self.activation_seal.status().sealed_generation != Some(generation)
            || artifact.to_string() != expected
        {
            return Ok(());
        }
        let Some(hold) = self.automatic_suspend_hold(&row)? else {
            return Ok(());
        };
        if _wake.is_some()
            && self.drain_retain_paused_capture
            && self.drain_actions.cleaning(generation)
            && row.state.is_unowned(SandboxState::Paused)
            && Box::pin(self.reclaim_retired_capture(generation, &row, artifact)).await?
        {
            return Ok(());
        }
        let gave_up = self.failed_upload(expected)?;
        let current = || self.activation_seal.status().sealed_generation == Some(generation);
        let resolved = self
            .resolve_retained_capture(&row, hold, || {
                current()
                    .then_some(())
                    .ok_or_else(|| Status::aborted("drain cancelled"))
            })
            .await;
        if !current() || resolved? {
            return Ok(());
        }
        gave_up.map_or(Ok(()), |error| Err(upload_gave_up(error)))
    }

    /// `EnqueueArtifactBackup` of suspended `sandbox_id`'s current instance
    /// as a full artifact: the backup adopts the unpinned suspend snapshot as
    /// the row's full artifact and enqueues its upload.
    async fn publish_unpinned_snapshot(&self, sandbox_id: String) -> Result<(), Status> {
        self.enqueue_artifact_backup_authorized(
            EnqueueArtifactBackupRequest {
                sandbox_id,
                expected_artifact_kind: crate::proto::ArtifactKind::Full as i32,
                source: Some(
                    crate::proto::enqueue_artifact_backup_request::Source::CurrentInstance(
                        crate::proto::CurrentInstanceSource::default(),
                    ),
                ),
            },
            BackupCaller::NodeDrain,
        )
        .await
        .map(|_| ())
    }

    /// Whether `artifact_id`'s upload job is still queued or running. A job
    /// that can't be read counts as none, so the upload is enqueued again.
    pub(super) fn upload_job_active(&self, artifact_id: &str) -> bool {
        let Ok(artifact) = artifact_id.parse::<pplx_space_snapshot_model::LocalArtifactId>() else {
            return false;
        };
        self.snapshot_upload_worker
            .find_job_by_dedup_key(
                crate::snapshot_upload_jobs::SNAPSHOT_UPLOAD_JOB_KIND,
                &crate::snapshot_upload_jobs::artifact_backup_dedup_key(artifact),
            )
            .ok()
            .flatten()
            .and_then(|job| job.status.parse::<crate::db::jobs::JobStatus>().ok())
            .is_some_and(|status| !status.is_terminal())
    }

    /// Why the latest upload of `artifact_id` failed, if the backup worker
    /// gave up on it.
    fn failed_upload(&self, artifact_id: &str) -> Result<Option<String>, Status> {
        let artifact = artifact_id
            .parse::<pplx_space_snapshot_model::LocalArtifactId>()
            .map_err(|error| {
                Status::internal(format!("invalid local artifact id {artifact_id}: {error}"))
            })?;
        let job = self.snapshot_upload_worker.find_job_by_dedup_key(
            crate::snapshot_upload_jobs::SNAPSHOT_UPLOAD_JOB_KIND,
            &crate::snapshot_upload_jobs::artifact_backup_dedup_key(artifact),
        )?;
        Ok(job
            .filter(|job| job.status == crate::db::jobs::JobStatus::Failed.as_str())
            .map(|job| {
                job.error
                    .unwrap_or_else(|| "the backup worker gave up on it".to_owned())
            }))
    }

    /// The idle auto-suspend's suspend of a VM in a lifecycle `from` allows,
    /// for the drain under `generation`: under the wake and artifact locks, with a
    /// full snapshot published and its upload enqueued before the runtime is
    /// torn down. A row something else moved on first, a paused row resumed
    /// meanwhile among them, keeps its own lifecycle, which the next call
    /// plans from.
    ///
    /// The waits for the two locks can outlast the seal the suspend was
    /// planned under: once both are held, it suspends nothing unless the node
    /// is still sealed under `generation` and, for a started VM, the drain
    /// evacuates under `generation`. A suspend already past that check finishes,
    /// even if a cancel lands meanwhile.
    pub(super) async fn drain_suspend(
        &self,
        generation: u64,
        sandbox_id: &str,
        from: SuspendFrom,
    ) -> Result<(), Status> {
        let wake_lock = self.auto_lifecycle.wake_lock(sandbox_id);
        let wake_guard = wake_lock.lock_owned().await;
        let sandbox = self.lookup_sandbox(sandbox_id)?;
        if !from.allows(sandbox.state.unowned()) {
            return Ok(());
        }
        let artifact_guard = self
            .write_gate
            .lock_for_capture(&sandbox.id, DrainCompatible::DrainSuspend)
            .await;
        let sandbox = self.lookup_sandbox(sandbox_id)?;
        if !from.allows(sandbox.state.unowned()) {
            return Ok(());
        }
        let started = sandbox.state.is_unowned(SandboxState::Started);
        if self.activation_seal.status().sealed_generation != Some(generation)
            || (started && !self.drain_actions.evacuating(generation))
        {
            return Ok(());
        }
        if let Some(hold) = self.automatic_suspend_hold(&sandbox)? {
            return Err(Status::failed_precondition(hold.reason()));
        }
        let context = SuspendRequestContext::new(
            sandbox.id.clone(),
            true,
            0,
            true,
            Some(SandboxEventTrigger::System),
        );
        let (_, publication) = self
            .prepare_suspend_snapshot_publication_after_locks(
                &context,
                &wake_guard,
                &artifact_guard,
            )
            .await?;
        self.complete_suspend_snapshot_publication(publication)
            .await
    }
}
