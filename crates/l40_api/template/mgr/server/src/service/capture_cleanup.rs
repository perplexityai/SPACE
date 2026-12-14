//! Recovery owns sandbox disposal only, never snapshot files or publication.
use super::*;
use futures_util::{StreamExt, stream};
use pplx_space_accounts::TEMPLATE_MANAGER_SANDBOX_OWNER;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sbx_mgr_client::{lazy_dedicated, list_all_sandboxes};
use pplx_space_template_mgr_store::snapshots as journal;
use sbx_proto::{DeleteRequest, SandboxLifecycleState as State, SandboxListElement};
use std::time::Duration;

const RECOVERY_RPC_TIMEOUT: Duration = Duration::from_secs(5);

impl TemplateManagerService {
    async fn capture_db<T: Send + 'static>(
        &self,
        op: impl FnOnce(&crate::db::Connection) -> crate::db::Result<T> + Send + 'static,
    ) -> Result<T, Status> {
        let db = self.db.clone();
        tokio::task::spawn_blocking(move || {
            let conn = lock_status(&db, "capture journal")?;
            op(&conn).map_err(|error| Status::internal(format!("capture journal: {error}")))
        })
        .await
        .map_err(|error| Status::internal(error.to_string()))?
    }

    /// The service mutex outlives the runtime, including detached builds.
    /// Within that single active process, claim before recording, and keep
    /// the claim through inline cleanup. A dropped future releases only it.
    pub(super) async fn begin_capture(
        &self,
        request: &sbx_proto::CreateRequest,
    ) -> Result<InFlightGuard, Status> {
        let id = request
            .sandbox_id
            .clone()
            .ok_or_else(|| Status::internal("missing capture ID"))?;
        let template = request
            .environment
            .as_ref()
            .map_or(&request.template, |e| &e.template)
            .clone();
        let hash = request
            .content_hash
            .clone()
            .ok_or_else(|| Status::internal("missing capture digest"))?;
        if !self
            .active_captures
            .lock()
            .map_err(|_| Status::internal("capture set poisoned"))?
            .insert(id.clone())
        {
            return Err(Status::already_exists("capture already active"));
        }
        let claim = InFlightGuard {
            set: self.active_captures.clone(),
            key: id.clone(),
        };
        self.capture_db(move |db| journal::record_capture(db, &id, &template, &hash))
            .await?;
        Ok(claim)
    }

    pub(super) async fn observe_capture(&self, id: &str) {
        let id = id.to_owned();
        if let Err(error) = self
            .capture_db(move |db| journal::observe_capture(db, &id))
            .await
        {
            tracing::warn!(%error, "could not mark capture sandbox as observed");
        }
    }

    pub(super) async fn forget_capture(&self, id: &str) {
        let id = id.to_owned();
        if let Err(error) = self
            .capture_db(move |db| journal::forget_capture(db, &id))
            .await
        {
            tracing::warn!(%error, "could not retire capture cleanup record");
        }
    }

    pub(super) async fn recover_capture_sandboxes(&self) {
        let result = self
            .reconcile_captures(
                async { list_all_sandboxes(&mut lazy_dedicated()).await },
                |request| async move { lazy_dedicated().delete(request).await },
            )
            .await;
        if let Err(error) = result {
            tracing::warn!(%error, "capture cleanup deferred until the next recovery pass");
        }
    }

    pub(super) async fn reconcile_captures<F>(
        &self,
        list: impl Future<Output = Result<Vec<SandboxListElement>, Status>>,
        delete: impl Fn(DeleteRequest) -> F,
    ) -> Result<(), Status>
    where
        F: Future<Output = Result<Response<sbx_proto::DeleteResponse>, Status>>,
    {
        // Read the journal first. A scan begun before Create must never
        // retire a record acknowledged while that scan was in progress.
        let pending = self.capture_db(journal::pending_captures).await?;
        if pending.is_empty() && !self.recover_legacy_captures {
            return Ok(());
        }
        let rows = tokio::time::timeout(RECOVERY_RPC_TIMEOUT, list)
            .await
            .map_err(|_| Status::deadline_exceeded("capture inventory timed out"))??;
        let mut records: HashMap<_, _> = pending
            .into_iter()
            .map(|record| (record.sandbox_id.clone(), record))
            .collect();
        let mut targets = Vec::new();
        {
            let active = self
                .active_captures
                .lock()
                .map_err(|_| Status::internal("capture set poisoned"))?;
            records.retain(|id, _| !active.contains(id));
            for row in rows {
                let record = records.remove(&row.sandbox_id);
                if !active.contains(&row.sandbox_id)
                    && eligible(&row, record.as_ref(), self.recover_legacy_captures)
                {
                    targets.push((row, record));
                }
            }
        }
        // A missing row before the first positive observation can still be
        // in Create's template lookup. Neither time nor repeated misses fence it.
        for record in records.into_values().filter(|record| record.observed) {
            self.forget_capture(&record.sandbox_id).await;
        }
        // Never replay Stop: Delete may already have been admitted. A single
        // nonblocking Delete transfers durable ownership to sandbox-manager.
        stream::iter(targets)
            .for_each_concurrent(4, |(row, record)| {
                let delete = &delete;
                async move {
                    let id = row.sandbox_id;
                    if record.as_ref().is_some_and(|r| !r.observed) {
                        self.observe_capture(&id).await;
                    }
                    let request = DeleteRequest {
                        sandbox_id: id.clone(),
                        template_filter: row.template,
                        blocking: false,
                        discard_retained_filesystem_reason: None,
                    };
                    match tokio::time::timeout(RECOVERY_RPC_TIMEOUT, delete(request)).await {
                        Ok(Ok(_)) => {
                            if record.is_some() {
                                self.forget_capture(&id).await;
                            }
                        }
                        Ok(Err(error)) => tracing::warn!(%error, "capture cleanup not confirmed"),
                        Err(_) => tracing::warn!("capture cleanup timed out"),
                    }
                }
            })
            .await;
        Ok(())
    }
}

fn eligible(
    row: &SandboxListElement,
    record: Option<&journal::CaptureSandbox>,
    legacy: bool,
) -> bool {
    if row.owner.as_deref() != Some(TEMPLATE_MANAGER_SANDBOX_OWNER.as_str())
        || row.pool_template.is_some()
        || !row
            .sandbox_id
            .parse::<SandboxId>()
            .is_ok_and(|id| id.to_string() == row.sandbox_id)
    {
        return false;
    }
    let (Some(name), Some(hash)) = (&row.template, &row.image_hash) else {
        return false;
    };
    let Some(state) = row.observed_status().ok().and_then(|s| s.unowned()) else {
        return false;
    };
    if let Some(record) = record {
        // A remote Create or checkpoint can outlive its caller. Let the
        // owning operation or sandbox-manager's interrupted-work recovery finish.
        return name == &record.template
            && hash == &record.content_hash
            && !matches!(
                state,
                State::Creating | State::Checkpointing | State::Deleting
            );
    }
    // The reserved owner can only be created by template-manager. Both
    // donor creation paths set pool_template; adoption also changes owner.
    legacy
        && state == State::Created
        && row.cleanup.is_none()
        && row.runtime.as_deref() == Some(RUNTIME_FIRECRACKER_ALIAS)
        && validate_template_name(name).is_ok()
        && validate_content_hash(hash).is_ok()
}
