//! Handoff of a committed suspend, never of a resident or staged upload.

use std::path::Path;
use std::time::Duration;

use pplx_space_node_api_client::proto::{
    AuthorizeLocalCopyCleanupRequest, authorize_local_copy_cleanup_request::Copy,
};
use tonic::Status;

use crate::db;
use crate::service::SandboxManagerService;
use crate::service::cleanup_support::CleanupLockTryResult;
use crate::service::suspend_snapshot_publication::{
    canonical_suspend_snapshot_dir, validate_suspend_snapshot_metadata,
};
use crate::service::write_gate::DrainCompatible;

impl SandboxManagerService {
    pub(in crate::service) async fn authorize_copy_cleanup(
        &self,
        seal: u64,
        id: &str,
        generation: pplx_space_sandbox_model::ExecutionGeneration,
        route: pplx_space_sandbox_model::SandboxActivationAttemptId,
        pod_uid: &str,
        copy: Copy,
    ) -> Result<(), Status> {
        let node = self
            .local_node_id
            .ok_or_else(|| Status::failed_precondition("unknown worker"))?;
        let request = AuthorizeLocalCopyCleanupRequest {
            drain_generation: seal,
            sandbox_id: id.to_owned(),
            node_id: node.to_string(),
            execution_generation: generation.get(),
            pod_uid: pod_uid.to_owned(),
            route_activation_id: route.to_string(),
            copy: Some(copy),
        };
        let reply = tokio::time::timeout(Duration::from_secs(5), async {
            let mut api = pplx_space_node_api_client::cluster::connect_from_env()
                .await
                .map_err(|e| Status::unavailable(format!("contact cluster: {e}")))?;
            api.authorize_local_copy_cleanup(request).await
        })
        .await
        .map_err(|_| Status::deadline_exceeded("copy cleanup not confirmed"))??
        .into_inner();
        if !reply.authorized || !reply.refusal.is_empty() {
            return Err(Status::failed_precondition(format!(
                "copy held: {}",
                reply.refusal
            )));
        }
        Ok(())
    }

    pub(in crate::service) fn check_disposal_seal(
        &self,
        id: &str,
        seal: u64,
    ) -> Result<(), Status> {
        let status = self.activation_seal.status();
        if status.sealed_generation != Some(seal)
            || !self.drain_actions.cleaning(seal)
            || status
                .in_flight
                .iter()
                .chain(&status.producers_in_flight)
                .any(|s| s == id)
        {
            return Err(Status::aborted("drain cancelled or producer still active"));
        }
        Ok(())
    }

    /// Hold the worker's proof across the request. A timeout may leave a
    /// valid recovery marker, never a local cleanup claim. Repeating the
    /// action then asks again, under the current seal and incarnation.
    pub(super) async fn dispose_suspended_copy(
        &self,
        seal: u64,
        id: &str,
        artifact: &str,
    ) -> Result<(), Status> {
        let unknown = || Status::failed_precondition("no exclusive, identified suspend copy");
        let busy = || Status::aborted("another operation owns the suspend copy");
        let sandbox = id.parse().map_err(|_| unknown())?;
        let _wake = self
            .auto_lifecycle
            .wake_lock(id)
            .try_lock_owned()
            .map_err(|_| busy())?;
        let _artifact = self
            .write_gate
            .try_lock(id, DrainCompatible::Eviction)
            .ok_or_else(busy)?;
        let CleanupLockTryResult::Acquired(_cleanup) = self.try_cleanup_fence(id) else {
            return Err(busy());
        };
        let _staging = self.auto_lifecycle.try_staging_guard(id).ok_or_else(busy)?;
        self.check_disposal_seal(id, seal)?;
        let copy = db::read::suspend_disposal(&*self.db_conn()?, sandbox, seal)
            .map_err(|e| Status::internal(format!("read suspended copy: {e}")))?
            .ok_or_else(unknown)?;
        let dir = canonical_suspend_snapshot_dir(&self.cache_root().join(id));
        if copy.artifact.to_string() != artifact
            || Path::new(&copy.path) != dir
            || validate_suspend_snapshot_metadata(&dir, Some(sandbox))
                .map_err(|_| unknown())?
                .local_artifact_id
                != copy.artifact
            || crate::capture_record::read_capture_order(&dir, copy.artifact)
                .map_err(|_| unknown())?
                != Some(copy.generation)
            || !self.unrecorded_snapshot_names(id)?.is_empty()
        {
            return Err(unknown());
        }
        self.authorize_copy_cleanup(
            seal,
            id,
            copy.generation,
            copy.route,
            copy.pod.as_str(),
            Copy::SuspendedArtifactId(artifact.to_owned()),
        )
        .await?;
        self.check_disposal_seal(id, seal)?;
        if !db::claim_suspend_disposal(&*self.db_conn()?, &copy)
            .map_err(|e| Status::internal(format!("schedule suspend disposal: {e}")))?
        {
            return Err(busy());
        }
        self.ensure_cleanup_executor();
        self.cleanup_executor.notify();
        Ok(())
    }
}
