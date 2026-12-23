use super::*;

use super::bounded_stream::{BoundedStreamSender, bounded_stream_channel};
use crate::db::cleanup_target_scan::{BATCH_SIZE, CleanupTargetScan};
use crate::proto::{CleanupTargetBatch, CleanupTargetObservation, ScanCleanupTargetsRequest};

/// The directory iterator and rowid sweep live only as long as one bounded
/// stream. Ordinary List remains complete and is not silently truncated.
#[derive(Default)]
struct CleanupInventoryCursor {
    database: CleanupTargetScan,
    directory: Option<std::fs::ReadDir>,
    complete: bool,
}

impl CleanupInventoryCursor {
    fn next_batch(
        mut self,
        service: &SandboxManagerService,
        cache_dir: &Path,
    ) -> Result<(Self, CleanupTargetBatch), Status> {
        let mut targets = Vec::new();
        if !self.database.complete() {
            let observations =
                crate::db::scan::sandbox_pages(&*service.db_conn()?, &mut self.database)
                    .map_err(|error| error.into_status())?;
            targets.extend(observations.into_iter().map(|row| {
                CleanupTargetObservation {
                    sandbox_id: row.raw_id,
                    template: row
                        .metadata
                        .as_ref()
                        .map(|metadata| metadata.template.clone()),
                    metadata_valid: row.metadata.is_some(),
                }
            }));
            return Ok((self, CleanupTargetBatch { targets }));
        }
        if self.directory.is_none() {
            self.directory = match std::fs::read_dir(cache_dir) {
                Ok(entries) => Some(entries),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    self.complete = true;
                    return Ok((self, CleanupTargetBatch { targets }));
                }
                Err(error) => return Err(Status::internal(format!("scan sandbox cache: {error}"))),
            };
        }
        if let Some(entries) = self.directory.as_mut() {
            for _ in 0..BATCH_SIZE {
                let Some(entry) = entries.next() else {
                    self.complete = true;
                    break;
                };
                let entry = entry
                    .map_err(|error| Status::internal(format!("scan sandbox cache: {error}")))?;
                let name = entry.file_name().to_string_lossy().into_owned();
                let Ok(id) = name.parse::<SandboxId>() else {
                    continue;
                };
                let file_type = match entry.file_type() {
                    Ok(file_type) => file_type,
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(error) => {
                        return Err(Status::internal(format!("inspect sandbox cache: {error}")));
                    }
                };
                if !file_type.is_dir() {
                    continue;
                }
                // No filesystem operation runs while SQLite is locked. This
                // suppresses stable duplicates without retaining all seen IDs;
                // concurrent deletion can repeat a target, as the wire states.
                if crate::db::read::sandbox_view(&*service.db_conn()?, &name)
                    .exists()
                    .map_err(|error| Status::internal(format!("inspect cleanup target: {error}")))?
                {
                    continue;
                }
                targets.push(CleanupTargetObservation {
                    metadata_valid: id.to_string() == name,
                    sandbox_id: name,
                    template: None,
                });
            }
        }
        Ok((self, CleanupTargetBatch { targets }))
    }
}

impl SandboxManagerService {
    pub(super) async fn scan_cleanup_targets(
        &self,
        request: Request<ScanCleanupTargetsRequest>,
    ) -> Result<Response<BoxedStatusStream<CleanupTargetBatch>>, Status> {
        const ALLOWED: &[UdsPeerPrincipal] = &[
            UdsPeerPrincipal::Root,
            UdsPeerPrincipal::Role(LocalRole::Observer),
            UdsPeerPrincipal::Role(LocalRole::Operator),
            UdsPeerPrincipal::Service(user_names::SPACE_NODEAPI),
            UdsPeerPrincipal::Service(user_names::SPACE_NODECTL),
            UdsPeerPrincipal::Service(user_names::SPACE_SBXMGR),
        ];
        self.authorize_peer(&request, "ScanCleanupTargets", ALLOWED)?;
        // Match the ordinary node-local client's two-minute request budget.
        // A dispatched read-only page keeps its storage permit until it finishes,
        // but cannot keep the stream alive past its deadline or cancellation.
        let budget = super::activation_support::grpc_timeout_budget(&request)
            .unwrap_or(Duration::from_secs(120))
            .min(Duration::from_secs(120));
        let deadline = tokio::time::Instant::now() + budget;
        Ok(Response::new(self.start_cleanup_target_stream(
            PathBuf::from(CACHE_DIR),
            deadline,
        )?))
    }

    fn start_cleanup_target_stream(
        &self,
        cache_dir: PathBuf,
        deadline: tokio::time::Instant,
    ) -> Result<BoxedStatusStream<CleanupTargetBatch>, Status> {
        let permit = self
            .cleanup_target_streams
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("cleanup target inventory is busy"))?;
        if self.shutdown_token.is_cancelled() {
            return Err(Status::unavailable(
                "cleanup target inventory is shutting down",
            ));
        }
        let (sender, stream) = bounded_stream_channel();
        let service = self.clone();
        self.task_tracker.spawn(async move {
            let _permit = permit;
            let result = service
                .stream_cleanup_targets(&sender, deadline, cache_dir)
                .await;
            sender.finish(result);
        });
        Ok(stream)
    }

    async fn stream_cleanup_targets(
        &self,
        sender: &BoundedStreamSender<CleanupTargetBatch>,
        deadline: tokio::time::Instant,
        cache_dir: PathBuf,
    ) -> Result<(), Status> {
        let mut cursor = CleanupInventoryCursor::default();
        loop {
            if self.shutdown_token.is_cancelled() || sender.is_closed() {
                return Err(Status::cancelled("cleanup target inventory cancelled"));
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(Status::deadline_exceeded(
                    "cleanup target inventory incomplete",
                ));
            }
            let cache_dir = cache_dir.clone();
            let (next, batch) = tokio::select! {
                biased;
                _ = self.shutdown_token.cancelled() => return Err(Status::cancelled("cleanup target inventory cancelled")),
                _ = sender.closed() => return Err(Status::cancelled("cleanup target inventory reader closed")),
                _ = tokio::time::sleep_until(deadline) => return Err(Status::deadline_exceeded("cleanup target inventory incomplete")),
                result = self.blocking_io(move |service| cursor.next_batch(service, &cache_dir)) => result?,
            };
            cursor = next;
            if !batch.targets.is_empty() {
                tokio::select! {
                    biased;
                    _ = self.shutdown_token.cancelled() => return Err(Status::cancelled("cleanup target inventory cancelled")),
                    _ = tokio::time::sleep_until(deadline) => return Err(Status::deadline_exceeded("cleanup target inventory incomplete")),
                    result = sender.send(batch) => result?,
                }
            }
            if cursor.complete {
                return Ok(());
            }
        }
    }
}

impl SandboxManagerService {
    /// The root holding each sandbox's canonical cache directory. Tests may
    /// redirect it so rowless disk state is observable without host paths.
    pub(super) fn sandbox_cache_root(&self) -> PathBuf {
        #[cfg(test)]
        if let Some(cache_dir) = self.cleanup_executor.cache_dir.lock().unwrap().clone() {
            return cache_dir;
        }
        PathBuf::from(CACHE_DIR)
    }

    pub(super) async fn resolve_lifecycle_target(
        &self,
        sandbox_id: SandboxId,
        template: Option<&str>,
        template_manager: bool,
        running_only: bool,
    ) -> Result<Option<(String, Option<SandboxRuntimeLabel>)>, Status> {
        let permit = Arc::clone(&self.cleanup_io)
            .acquire_owned()
            .await
            .map_err(|_| Status::unavailable("cleanup storage is shutting down"))?;
        #[cfg(test)]
        let run_dir = self
            .cleanup_run_dir
            .clone()
            .unwrap_or_else(|| PathBuf::from(RUN_DIR));
        let cache_dir = self.sandbox_cache_root();
        let db = self.db.clone();
        let template = template.map(str::to_owned);
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            #[cfg(test)]
            let is_running = |id: &str| cache_cleanup::is_sandbox_running_in(&run_dir, id);
            #[cfg(not(test))]
            let is_running = is_sandbox_running;
            resolve_lifecycle_target_blocking(
                &db,
                &cache_dir,
                sandbox_id,
                template.as_deref(),
                template_manager,
                running_only,
                is_running,
            )
        })
        .await
        .map_err(|error| Status::internal(format!("cleanup lookup task failed: {error}")))?
    }
}

/// What `StopExecution` finds for a sandbox with no running runtime once it
/// has looked under the cleanup fence.
enum ExecutionStopLook {
    /// A runtime is there now: admit as `Stop` does.
    Runtime,
    /// Nothing holds the row that could launch a runtime, or there is no
    /// row: answer OK with no IDs.
    Nothing,
}

fn liveness_unreadable(id: &str, error: std::io::Error) -> Status {
    Status::unavailable(format!(
        "sandbox {id}'s runtime liveness can't be read: {error}"
    ))
}

impl SandboxManagerService {
    /// Whether the sandbox's `fc.pid` names a live process, `Err` when that
    /// can't be read. `Stop`'s selection reads an unreadable link as no
    /// runtime; `StopExecution` doesn't.
    fn execution_runtime_alive(&self, sandbox_id: &str) -> std::io::Result<bool> {
        #[cfg(test)]
        let run_dir = self
            .cleanup_run_dir
            .clone()
            .unwrap_or_else(|| PathBuf::from(RUN_DIR));
        #[cfg(not(test))]
        let run_dir = PathBuf::from(RUN_DIR);
        cache_cleanup::runtime_alive_in(&run_dir, sandbox_id)
    }

    /// `StopExecution`'s target: [`Self::resolve_lifecycle_target`]'s
    /// running-only selection, except for a row with no running runtime.
    /// For that row it takes the cleanup fence, which an activation holds
    /// until it records its runtime, and looks again:
    /// - a runtime is there now: the sandbox is the target, and admission
    ///   compares under the fence as for any other;
    /// - the runtime's liveness can't be read: `Unavailable`;
    /// - no runtime, but an open activation claim whose activation wasn't
    ///   rolled back, or a cleanup episode (an activation, its rollback, or a
    ///   quarantine recovery; on a quarantined row only a recovery's), holds
    ///   the row: the request is compared with the row's records. Another
    ///   execution is `FailedPrecondition`; the named one, or no record, is
    ///   `Unavailable`. Nothing is admitted;
    /// - no runtime and nothing that holds the row, or no row: no target,
    ///   so the answer is OK with no IDs.
    ///
    /// Every error is a refusal before admission. The fence is released
    /// before admission takes it again.
    pub(super) async fn resolve_execution_stop_target(
        &self,
        sandbox_id: SandboxId,
        expected: &super::cleanup::ExpectedExecution,
    ) -> Result<Option<(String, Option<SandboxRuntimeLabel>)>, Status> {
        let Some(target) = self
            .resolve_lifecycle_target(sandbox_id, None, false, false)
            .await?
        else {
            return Ok(None);
        };
        let id = sandbox_id.to_string();
        if self
            .execution_runtime_alive(&id)
            .map_err(|error| liveness_unreadable(&id, error))?
        {
            return Ok(Some(target));
        }
        let fence = crate::service::cleanup_support::CleanupLockGuard::new(
            Arc::clone(&self.cleanup_locks),
            id.clone(),
            self.cleanup_lock(&id),
        )
        .lock_owned()
        .await;
        let look = self.look_under_the_fence(&id, expected);
        drop(fence);
        match look? {
            ExecutionStopLook::Runtime => Ok(Some(target)),
            ExecutionStopLook::Nothing => Ok(None),
        }
    }

    /// [`Self::resolve_execution_stop_target`]'s look at a row with no
    /// running runtime, under its cleanup fence.
    fn look_under_the_fence(
        &self,
        id: &str,
        expected: &super::cleanup::ExpectedExecution,
    ) -> Result<ExecutionStopLook, Status> {
        if self
            .execution_runtime_alive(id)
            .map_err(|error| liveness_unreadable(id, error))?
        {
            return Ok(ExecutionStopLook::Runtime);
        }
        let read_error = |error: crate::db::Error| {
            Status::internal(format!(
                "inspect execution for StopExecution failed: {error}"
            ))
        };
        let db = self.db_conn()?;
        let Some(row) = crate::db::read::row_execution(&db, id).map_err(read_error)? else {
            return Ok(ExecutionStopLook::Nothing);
        };
        let claim = crate::db::read::open_activation_execution(&db, id).map_err(read_error)?;
        // A claim kept after its activation's rollback completed holds
        // nothing: the activation is over.
        let claim_holds = claim.is_some() && !row.claim_rolled_back;
        if !claim_holds && !row.episode {
            return Ok(ExecutionStopLook::Nothing);
        }
        match expected.compare(id, row.route.as_ref(), claim.as_ref()) {
            Err(super::cleanup::ExecutionMismatch::Another(message)) => {
                Err(Status::failed_precondition(message))
            }
            Ok(()) | Err(super::cleanup::ExecutionMismatch::NoRecord(_)) => {
                Err(Status::unavailable(format!(
                    "sandbox {id} has no running runtime, and an activation claim, an activation, \
                     its rollback or a recovery holds its row; nothing was admitted"
                )))
            }
        }
    }
}

fn resolve_lifecycle_target_blocking(
    db: &crate::db::SharedConnection,
    cache_dir: &Path,
    sandbox_id: SandboxId,
    template: Option<&str>,
    template_manager: bool,
    running_only: bool,
    is_running: impl Fn(&str) -> bool,
) -> Result<Option<(String, Option<SandboxRuntimeLabel>)>, Status> {
    // One logical identity, one indexed lookup. Missing rows may still own a
    // cache directory; neither case enumerates unrelated database or disk state.
    let id = sandbox_id.to_string();
    let row = {
        let db = db
            .lock()
            .map_err(|_| Status::internal("cleanup database mutex poisoned"))?;
        crate::db::read::sandbox_view(&db, &id)
            .cleanup_target()
            .map_err(|error| Status::internal(format!("read cleanup target: {error}")))?
    };
    if row.is_none() {
        match std::fs::metadata(cache_dir.join(&id)) {
            Ok(metadata) if metadata.is_dir() => {}
            Ok(_) => return Ok(None),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(Status::internal(format!("inspect sandbox cache: {error}"))),
        }
    }
    if running_only && !is_running(&id) {
        return Ok(None);
    }
    if template_manager {
        match row.as_ref() {
            Some(row) if row.user.kind() == SandboxOwnerKind::TemplateManager => {}
            Some(_) => {
                return Err(Status::permission_denied(
                    "space-tmplmgr may only clean up template-owned sandboxes",
                ));
            }
            None => return Ok(None),
        }
    }
    if template
        .is_some_and(|filter| filter != row.as_ref().map(|row| row.template.as_str()).unwrap_or(""))
    {
        return Ok(None);
    }
    Ok(Some((id, row.map(|row| row.uuid8))))
}

#[cfg(test)]
mod tests;
