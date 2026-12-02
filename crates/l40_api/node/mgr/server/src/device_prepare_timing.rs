//! Step timings for the encrypted-device prepare RPCs.
//!
//! `PrepareEncryptedRootfs` and `PrepareEncryptedVolume` run a long chain of
//! host commands, file operations and lock waits. A [`PrepareTimings`] follows
//! one prepare from arrival to completion. Each step gets:
//!
//! - a tracing span, `device_prepare.<step>`, nested under the prepare's
//!   `node_manager.device_prepare` span;
//! - a `node_mgr.device_prepare.step_ms` timing, emitted when the prepare
//!   ends so every step carries the branch (`kind`) the prepare finally took;
//! - an entry in one INFO log line per prepare that lists every step's
//!   milliseconds, so a single sandbox can be debugged from logs alone.
//!
//! Tags stay low-cardinality: method, kind, step, outcome and an optional
//! mode. The sandbox ID appears only on spans and in the log line. No key
//! material is recorded anywhere.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use pplx_space_sandbox_model::SandboxId;

use crate::metrics::node_manager::DevicePrepareExtentFile as ExtentFile;
pub(crate) use crate::metrics::node_manager::{
    DevicePrepareKind as Kind, DevicePrepareMethod as Method, DevicePrepareMode as Mode,
    DevicePrepareOutcome as Outcome, DevicePrepareStep as Step,
};

#[derive(Debug, Clone, Copy)]
struct Sample {
    step: Step,
    mode: Option<Mode>,
    outcome: Outcome,
    duration: Duration,
}

#[derive(Debug)]
struct State {
    kind: Option<Kind>,
    outcome: Option<Outcome>,
    finished: Option<Instant>,
    samples: Vec<Sample>,
    source_extents: Option<u32>,
    replaced_extents: Option<u32>,
}

/// The step record of one encrypted-device prepare. Metrics and the summary
/// log are emitted once, when the last reference drops, so a prepare that
/// times out waiting for a lock or loses its caller is still reported.
#[derive(Debug)]
pub(crate) struct PrepareTimings {
    method: Method,
    sandbox_id: Option<SandboxId>,
    started: Instant,
    span: tracing::Span,
    /// `false` for [`Self::detached`]: steps are timed but nothing is emitted.
    emit: bool,
    state: Mutex<State>,
}

impl PrepareTimings {
    /// Start timing a prepare. The returned span is the prepare's parent span;
    /// instrument the whole RPC future with it.
    pub(crate) fn start(method: Method, sandbox_id: SandboxId) -> Arc<Self> {
        let span = tracing::info_span!(
            "node_manager.device_prepare",
            otel.name = method.as_str(),
            method = method.as_str(),
            sandbox_id = %sandbox_id,
            kind = tracing::field::Empty,
            outcome = tracing::field::Empty,
            total_ms = tracing::field::Empty,
        );
        Arc::new(Self::new(method, Some(sandbox_id), span, true))
    }

    /// A recorder that times steps but emits nothing — for callers outside the
    /// RPC handlers, such as tests.
    pub(crate) fn detached(method: Method) -> Self {
        Self::new(method, None, tracing::Span::none(), false)
    }

    /// A detached recorder that lives for the rest of the test process, for
    /// tests that call a prepare path directly.
    #[cfg(test)]
    pub(crate) fn detached_for_tests(method: Method) -> &'static Self {
        Box::leak(Box::new(Self::detached(method)))
    }

    fn new(method: Method, sandbox_id: Option<SandboxId>, span: tracing::Span, emit: bool) -> Self {
        Self {
            method,
            sandbox_id,
            started: Instant::now(),
            span,
            emit,
            state: Mutex::new(State {
                kind: None,
                outcome: None,
                finished: None,
                samples: Vec::new(),
                source_extents: None,
                replaced_extents: None,
            }),
        }
    }

    pub(crate) fn span(&self) -> &tracing::Span {
        &self.span
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        // A poisoned recorder only loses telemetry; never propagate the panic.
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Set the branch this prepare took, replacing any earlier choice.
    pub(crate) fn set_kind(&self, kind: Kind) {
        self.state().kind = Some(kind);
    }

    /// Set the branch unless one was already chosen. A restore stages its
    /// backing and then reopens it; the earlier `restore` wins.
    pub(crate) fn set_kind_if_unset(&self, kind: Kind) {
        self.state().kind.get_or_insert(kind);
    }

    /// Record the prepare's outcome and freeze its total wall time.
    pub(crate) fn finish<T, E>(&self, result: &Result<T, E>) {
        let mut state = self.state();
        if state.outcome.is_none() {
            state.outcome = Some(if result.is_ok() {
                Outcome::Succeeded
            } else {
                Outcome::Failed
            });
            state.finished = Some(Instant::now());
        }
    }

    /// Record a step measured elsewhere (for example inside a blocking task).
    pub(crate) fn record(
        &self,
        step: Step,
        mode: Option<Mode>,
        outcome: Outcome,
        duration: Duration,
    ) {
        self.state().samples.push(Sample {
            step,
            mode,
            outcome,
            duration,
        });
    }

    /// Record the extent counts a restore staging observed.
    pub(crate) fn record_extents(&self, source: Option<u32>, replaced: Option<u32>) {
        let mut state = self.state();
        state.source_extents = source.or(state.source_extents);
        state.replaced_extents = replaced.or(state.replaced_extents);
    }

    /// Begin a step. The guard owns the step's span; finish it with
    /// [`StepGuard::finish`]. A guard dropped unfinished records `cancelled`.
    pub(crate) fn step(&self, step: Step) -> StepGuard<'_> {
        // A detached recorder has no parent span; its steps get none either,
        // rather than stray spans under whatever is current.
        let span = if !self.emit {
            tracing::Span::none()
        } else {
            self.span.in_scope(|| {
                tracing::info_span!(
                    "device_prepare.step",
                    otel.name = %format_args!("device_prepare.{step}"),
                    step = step.as_str(),
                    mode = tracing::field::Empty,
                    outcome = tracing::field::Empty,
                    source_extents = tracing::field::Empty,
                    replaced_extents = tracing::field::Empty,
                )
            })
        };
        StepGuard {
            timings: self,
            step,
            mode: None,
            started: Instant::now(),
            span,
            done: false,
        }
    }

    /// Time a fallible future as `step`, inside the step's span.
    pub(crate) async fn time<T, E>(
        &self,
        step: Step,
        future: impl std::future::Future<Output = Result<T, E>>,
    ) -> Result<T, E> {
        use tracing::Instrument as _;
        let guard = self.step(step);
        let result = future.instrument(guard.span.clone()).await;
        guard.finish(result)
    }

    /// Time a future that cannot fail, such as a lock acquisition.
    pub(crate) async fn time_infallible<T>(
        &self,
        step: Step,
        future: impl std::future::Future<Output = T>,
    ) -> T {
        use tracing::Instrument as _;
        let guard = self.step(step);
        let value = future.instrument(guard.span.clone()).await;
        guard.succeeded();
        value
    }

    /// The per-step breakdown for the summary log, in the order steps
    /// finished: `step=ms` or `step[mode]=ms`, with `!` marking a failed or
    /// cancelled step.
    fn breakdown(samples: &[Sample]) -> String {
        use std::fmt::Write as _;
        let mut out = String::new();
        for sample in samples {
            if !out.is_empty() {
                out.push(' ');
            }
            let _ = write!(out, "{}", sample.step);
            if let Some(mode) = sample.mode {
                let _ = write!(out, "[{mode}]");
            }
            let _ = write!(out, "={}", sample.duration.as_millis());
            if sample.outcome != Outcome::Succeeded {
                out.push('!');
            }
        }
        out
    }
}

impl Drop for PrepareTimings {
    fn drop(&mut self) {
        if !self.emit {
            return;
        }
        let state = self.state();
        let kind = state.kind.unwrap_or(Kind::Unknown);
        let outcome = state.outcome.unwrap_or(Outcome::Cancelled);
        let total = state
            .finished
            .unwrap_or_else(Instant::now)
            .saturating_duration_since(self.started);
        let total_ms = duration_ms(total);
        for sample in &state.samples {
            crate::metrics::node_manager::device_prepare_step(
                self.method,
                kind,
                sample.step,
                sample.mode,
                sample.outcome,
                duration_ms(sample.duration),
            );
        }
        crate::metrics::node_manager::device_prepare_total(self.method, kind, outcome, total_ms);
        for (file, extents) in [
            (ExtentFile::Source, state.source_extents),
            (ExtentFile::Replaced, state.replaced_extents),
        ] {
            if let Some(extents) = extents {
                crate::metrics::node_manager::device_prepare_stage_extents(
                    self.method,
                    file,
                    extents,
                );
            }
        }
        self.span.record("kind", kind.as_str());
        self.span.record("outcome", outcome.as_str());
        self.span.record("total_ms", total_ms);
        let steps = Self::breakdown(&state.samples);
        let sandbox_id = self.sandbox_id.map(|id| id.to_string()).unwrap_or_default();
        self.span.in_scope(|| {
            tracing::info!(
                method = self.method.as_str(),
                sandbox_id,
                kind = kind.as_str(),
                outcome = outcome.as_str(),
                total_ms = total.as_millis() as u64,
                steps,
                source_extents = state.source_extents,
                replaced_extents = state.replaced_extents,
                "encrypted device prepare step timings (ms)"
            );
        });
    }
}

/// One in-progress step. See [`PrepareTimings::step`].
pub(crate) struct StepGuard<'a> {
    timings: &'a PrepareTimings,
    step: Step,
    mode: Option<Mode>,
    started: Instant,
    span: tracing::Span,
    done: bool,
}

impl StepGuard<'_> {
    /// Tag the I/O or copy mode the step actually used.
    pub(crate) fn set_mode(&mut self, mode: Mode) {
        self.mode = Some(mode);
        self.span.record("mode", mode.as_str());
    }

    pub(crate) fn span(&self) -> &tracing::Span {
        &self.span
    }

    /// Record the step's outcome from its result and pass the result through.
    pub(crate) fn finish<T, E>(mut self, result: Result<T, E>) -> Result<T, E> {
        self.complete(if result.is_ok() {
            Outcome::Succeeded
        } else {
            Outcome::Failed
        });
        result
    }

    pub(crate) fn succeeded(mut self) {
        self.complete(Outcome::Succeeded);
    }

    fn complete(&mut self, outcome: Outcome) {
        if std::mem::replace(&mut self.done, true) {
            return;
        }
        self.span.record("outcome", outcome.as_str());
        self.timings
            .record(self.step, self.mode, outcome, self.started.elapsed());
    }
}

impl Drop for StepGuard<'_> {
    fn drop(&mut self) {
        self.complete(Outcome::Cancelled);
    }
}

fn duration_ms(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1000.0
}

/// Record the sub-steps of a contained staging copy. A sub-step that ran is
/// `succeeded` when a later one ran too or the whole stage succeeded.
pub(crate) fn record_stage(timings: &PrepareTimings, stage: &crate::contained_copy::StageTimings) {
    let outcome = |succeeded: bool| {
        if succeeded {
            Outcome::Succeeded
        } else {
            Outcome::Failed
        }
    };
    if let Some(copy) = stage.copy {
        let copied = stage.fsync.is_some() || stage.rename.is_some() || stage.succeeded;
        let mode = copied.then_some(if stage.reflinked {
            Mode::Reflink
        } else {
            Mode::ByteCopy
        });
        timings.record(Step::StageCopy, mode, outcome(copied), copy);
    }
    if let Some(fsync) = stage.fsync {
        let synced = stage.rename.is_some() || stage.succeeded;
        timings.record(Step::StageFsync, None, outcome(synced), fsync);
    }
    if let Some(rename) = stage.rename {
        let renamed = stage.old_inode_release.is_some() || stage.succeeded;
        timings.record(Step::StageRename, None, outcome(renamed), rename);
    }
    if let Some(trash) = stage.trash {
        // A trash refusal falls back to deleting the replaced inode inline.
        let trashed = stage.old_inode_release.is_none();
        timings.record(Step::StageTrash, None, outcome(trashed), trash);
    }
    if let Some(release) = stage.old_inode_release {
        timings.record(
            Step::StageOldInodeRelease,
            None,
            outcome(stage.succeeded),
            release,
        );
    }
    timings.record_extents(stage.source_extents, stage.replaced_extents);
}

/// Run a contained staging copy on the blocking pool as the `stage` step:
/// its span is entered on the blocking thread so the per-phase spans nest
/// under it, and its phases are recorded as `stage_*` sub-steps.
pub(crate) async fn time_stage<T: Send + 'static>(
    timings: &PrepareTimings,
    work: impl FnOnce(
        &mut crate::contained_copy::StageTimings,
    ) -> Result<T, crate::contained_copy::ContainedCopyError>
    + Send
    + 'static,
) -> Result<Result<T, crate::contained_copy::ContainedCopyError>, tokio::task::JoinError> {
    let step = timings.step(Step::Stage);
    let span = step.span().clone();
    let joined = tokio::task::spawn_blocking(move || {
        let _entered = span.enter();
        let mut stage = crate::contained_copy::StageTimings::default();
        let staged = work(&mut stage);
        (staged, stage)
    })
    .await;
    match joined {
        Ok((staged, stage)) => {
            record_stage(timings, &stage);
            let span = step.span().clone();
            if let Some(extents) = stage.source_extents {
                span.record("source_extents", extents);
            }
            if let Some(extents) = stage.replaced_extents {
                span.record("replaced_extents", extents);
            }
            Ok(step.finish(staged))
        }
        Err(error) => step.finish(Err(error)),
    }
}

#[cfg(test)]
mod tests;
