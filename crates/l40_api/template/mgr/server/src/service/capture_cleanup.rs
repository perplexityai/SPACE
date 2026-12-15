//! Recovery owns sandbox disposal only, never snapshot files or publication.
use super::*;
use futures_util::{StreamExt, stream};
use pplx_space_accounts::TEMPLATE_MANAGER_SANDBOX_OWNER;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sbx_mgr_client::{ListSelection, lazy_dedicated, list_sandboxes_by_page};
use pplx_space_template_mgr_store::capture_sandboxes as journal;
use sbx_proto::{DeleteRequest, SandboxLifecycleState as State, SandboxListElement};
use std::time::Duration;

const RECOVERY_RPC_TIMEOUT: Duration = Duration::from_secs(5);
const UNOBSERVED_RECHECK: Duration = Duration::from_secs(30 * 60);

/// A scan may beat a late insert. Suppress repeat work, not the obligation.
pub(super) struct CaptureMisses {
    ids: HashSet<String>,
    checked: tokio::time::Instant,
}

// Disjoint from canonical sandbox IDs. While the server assigns the ID,
// legacy inference must skip unrecorded rows for this template.
fn assigning(template: &str) -> String {
    format!("assigning:{template}")
}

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
    ) -> Result<(InFlightGuard, String), Status> {
        let template = request
            .environment
            .as_ref()
            .map_or(&request.template, |e| &e.template)
            .clone();
        let Some(id) = request.sandbox_id.clone() else {
            return Ok((self.claim_capture(assigning(&template))?, template));
        };
        let claim = self.claim_capture(id.clone())?;
        let hash = request
            .content_hash
            .clone()
            .ok_or_else(|| Status::internal("missing capture digest"))?;
        let template = self
            .capture_db(move |db| {
                journal::record_capture(db, &id, &template, &hash, false)?;
                Ok(template)
            })
            .await?;
        Ok((claim, template))
    }

    pub(super) fn claim_capture(&self, key: String) -> Result<InFlightGuard, Status> {
        if !self
            .active_captures
            .lock()
            .map_err(|_| Status::internal("capture set poisoned"))?
            .insert(key.clone())
        {
            return Err(Status::already_exists("capture already active"));
        }
        Ok(InFlightGuard {
            set: self.active_captures.clone(),
            key,
        })
    }

    pub(super) async fn record_assigned_capture(
        &self,
        id: &str,
        template: &str,
        hash: String,
    ) -> Result<(), Status> {
        let id = id.to_owned();
        let template = template.to_owned();
        self.capture_db(move |db| journal::record_capture(db, &id, &template, &hash, true))
            .await
    }

    pub(super) async fn observe_capture(&self, sandbox_id: &str, template: &str) {
        let id = sandbox_id.to_owned();
        if let Err(error) = self
            .capture_db(move |db| journal::observe_capture(db, &id))
            .await
        {
            tracing::warn!(%sandbox_id, %template, %error, "could not mark capture sandbox as observed");
        }
    }

    pub(super) async fn forget_capture(&self, sandbox_id: &str, template: &str) {
        let id = sandbox_id.to_owned();
        if let Err(error) = self
            .capture_db(move |db| journal::forget_capture(db, &id))
            .await
        {
            tracing::warn!(%sandbox_id, %template, %error, "could not retire capture cleanup record");
        }
    }

    pub(super) async fn recover_capture_sandboxes(&self) {
        if !self.recover_captures {
            return;
        }
        let client = lazy_dedicated();
        let result = self
            .reconcile_captures(
                |request| {
                    let mut client = client.clone();
                    async move { client.list(request).await }
                },
                |request| async move { lazy_dedicated().delete(request).await },
            )
            .await;
        if let Err(error) = result {
            let pending = self.capture_db(journal::pending_captures).await;
            tracing::warn!(%error, ?pending, "capture cleanup deferred until the next recovery pass");
        }
    }

    pub(super) async fn reconcile_captures<L, F>(
        &self,
        mut list: impl FnMut(sbx_proto::ListRequest) -> L,
        delete: impl Fn(DeleteRequest) -> F,
    ) -> Result<(), Status>
    where
        L: Future<Output = Result<Response<sbx_proto::ListResponse>, Status>>,
        F: Future<Output = Result<Response<sbx_proto::DeleteResponse>, Status>>,
    {
        if !self.recover_captures {
            return Ok(());
        }
        // Read the journal first. A scan begun before Create must never
        // retire a record acknowledged while that scan was in progress.
        let pending = self.capture_db(journal::pending_captures).await?;
        if !self.recover_legacy_captures {
            let mut misses = self
                .capture_misses
                .lock()
                .map_err(|_| Status::internal("capture misses poisoned"))?;
            if pending.is_empty() {
                *misses = None;
                return Ok(());
            }
            if let Some(last) = misses.as_ref()
                && last.checked.elapsed() < UNOBSERVED_RECHECK
                && last.ids.len() == pending.len()
                && pending
                    .iter()
                    .all(|r| !r.observed && last.ids.contains(&r.sandbox_id))
            {
                return Ok(());
            }
        }
        let mut records: HashMap<_, _> = pending
            .into_iter()
            .map(|record| (record.sandbox_id.clone(), record))
            .collect();
        let mut targets = Vec::new();
        list_sandboxes_by_page(
            ListSelection::All,
            |request| {
                let page = list(request);
                async move {
                    tokio::time::timeout(RECOVERY_RPC_TIMEOUT, page)
                        .await
                        .map_err(|_| {
                            Status::deadline_exceeded("capture inventory page timed out")
                        })?
                }
            },
            |rows| {
                let mut seen = Vec::new();
                for row in rows {
                    let record = records.remove(&row.sandbox_id);
                    if eligible(&row, record.as_ref(), self.recover_legacy_captures) {
                        targets.push((row, record.is_some()));
                    }
                    // Even an in-flight row proves the primary key was inserted.
                    if let Some(record) = record.filter(|r| !r.observed) {
                        seen.push(record.sandbox_id);
                    }
                }
                async move {
                    if !seen.is_empty() {
                        self.capture_db(move |db| {
                            for id in seen {
                                journal::observe_capture(db, &id)?;
                            }
                            Ok(())
                        })
                        .await?;
                    }
                    Ok(())
                }
            },
        )
        .await?;
        {
            let active = self
                .active_captures
                .lock()
                .map_err(|_| Status::internal("capture set poisoned"))?;
            targets.retain(|(row, recorded)| {
                !active.contains(&row.sandbox_id)
                    && (*recorded
                        || row
                            .template
                            .as_deref()
                            .is_some_and(|name| !active.contains(&assigning(name))))
            });
            records.retain(|id, record| !record.observed || !active.contains(id));
        }
        // A missing row before the first positive observation can still be
        // in Create's template lookup. Neither time nor repeated misses fence it.
        let mut unobserved = Vec::new();
        for record in records.into_values() {
            if record.observed {
                self.forget_capture(&record.sandbox_id, &record.template)
                    .await;
            } else {
                unobserved.push(record);
            }
        }
        {
            let mut misses = self
                .capture_misses
                .lock()
                .map_err(|_| Status::internal("capture misses poisoned"))?;
            let ids = unobserved
                .iter()
                .map(|r| r.sandbox_id.clone())
                .collect::<HashSet<_>>();
            if !ids.is_empty() && misses.as_ref().is_none_or(|last| last.ids != ids) {
                tracing::warn!(
                    ?unobserved,
                    "capture records still awaiting a confirmed Create outcome or inventory observation"
                );
            }
            *misses = (!ids.is_empty()).then(|| CaptureMisses {
                ids,
                checked: tokio::time::Instant::now(),
            });
        }
        // Never replay Stop: Delete may already have been admitted. A single
        // nonblocking Delete transfers durable ownership to sandbox-manager.
        stream::iter(targets)
            .for_each_concurrent(4, |(row, recorded)| {
                let delete = &delete;
                async move {
                    let id = row.sandbox_id;
                    let Some(template) = row.template else { return };
                    let request = DeleteRequest {
                        sandbox_id: id.clone(),
                        template_filter: Some(template.clone()),
                        blocking: false,
                        discard_retained_filesystem_reason: None,
                    };
                    match tokio::time::timeout(RECOVERY_RPC_TIMEOUT, delete(request)).await {
                        Ok(Ok(reply)) if reply.get_ref().deleted_ids.contains(&id) => {
                            if recorded {
                                self.forget_capture(&id, &template).await;
                            }
                        }
                        Ok(Ok(_)) => tracing::warn!(sandbox_id = %id, %template, "capture delete admission not acknowledged"),
                        Ok(Err(error)) => tracing::warn!(sandbox_id = %id, %template, %error, "capture cleanup not confirmed"),
                        Err(_) => tracing::warn!(sandbox_id = %id, %template, "capture cleanup timed out"),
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
        // Skip visible work. List is not a fence: a checkpoint may start
        // after this observation and an unconditional Delete can interrupt it.
        return name == &record.template
            && hash == &record.content_hash
            && !matches!(
                state,
                State::Creating | State::Checkpointing | State::Deleting
            );
    }
    // Legacy inference is limited to unrecorded Created rows without cleanup.
    // For another state, verify one inactive, non-pool capture and get the node
    // owner's approval before `space-sbxmgr delete <id> --template <name>`.
    legacy
        && state == State::Created
        && row.cleanup.is_none()
        && row.runtime.as_deref() == Some(RUNTIME_FIRECRACKER_ALIAS)
        && validate_template_name(name).is_ok()
        && validate_content_hash(hash).is_ok()
}
