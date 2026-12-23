//! Publish the attested execution on the control path. The manager never
//! receives SSH traffic and node-api cannot call the administrative socket.

use super::SandboxManagerService;
use pplx_space_api_route::ed25519::SshRoute;
use pplx_space_host_layout::paths;
use pplx_space_sandbox_model::SandboxId;
use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use tonic::Status;

impl SandboxManagerService {
    /// Activation applies stored settings before the sandbox is started, when
    /// its route cannot be published yet. Publish it here once it runs, rather
    /// than leaving SSH closed until the next node reconciliation.
    pub(super) async fn publish_missing_ssh_routes(&self) {
        use pplx_space_sbx_mgr_store::db::guest_config;
        let running = match self
            .db_conn()
            .map(|conn| guest_config::list_running_guest_configs(&conn))
        {
            Ok(Ok(running)) => running,
            _ => return,
        };
        for (id, state) in running {
            if crate::guest_config::activated_ssh_instance(&id, &state).is_none()
                || paths::ssh_route(&id).exists()
            {
                continue;
            }
            // Re-read under the lock: a disable may have been applied since.
            let _apply_guard = crate::guest_config::lock_sandbox_guest_config(&id).await;
            let current = self.db_conn().ok().and_then(|conn| {
                let state = guest_config::get_guest_config(&conn, &id).ok()??;
                let sandbox = crate::db::read::sandbox(&conn, &id).ok()??;
                Some((state, sandbox))
            });
            let Some((state, sandbox)) = current else {
                continue;
            };
            let instance = crate::guest_config::activated_ssh_instance(&id, &state);
            if instance.is_some()
                && let Err(error) = self.publish_ssh_route(&sandbox, instance.as_deref()).await
            {
                tracing::warn!(sandbox_id = %id, %error, "could not publish the SSH route; will retry");
            }
        }
    }

    pub(super) async fn publish_ssh_route(
        &self,
        sandbox: &crate::db::SandboxRow,
        instance: Option<&str>,
    ) -> Result<(), Status> {
        let instance =
            instance.ok_or_else(|| Status::failed_precondition("missing SSH host instance"))?;
        let sandbox_id = sandbox
            .id
            .parse::<SandboxId>()
            .map_err(|_| Status::invalid_argument("invalid sandbox id"))?;
        let mut identity = sandbox.space_api_route_identity.clone();
        identity.sandbox_id = Some(sandbox_id);
        let identity = identity
            .try_into_complete()
            .map_err(|_| Status::failed_precondition("incomplete SSH execution identity"))?;
        let fence = self.route_stream_identity_token(sandbox)?;
        let bundle = self
            .route_ed25519_verification_bundle
            .load_full()
            .ok_or_else(|| Status::failed_precondition("no route verification keys"))?;
        let route = SshRoute {
            instance: instance.to_owned(),
            identity,
            pid: sandbox
                .spaced_host_pid
                .and_then(|pid| i32::try_from(pid).ok())
                .filter(|pid| *pid > 0)
                .ok_or_else(|| Status::failed_precondition("no SSH endpoint PID"))?,
            uid: sandbox
                .uid
                .ok_or_else(|| Status::failed_precondition("no SSH endpoint UID"))?,
            issuer: bundle.issuer.to_string(),
            cluster_id: bundle.cluster_id.clone(),
            keys: bundle
                .keys
                .iter()
                .map(|key| (key.key_id.to_string(), key.public_key.clone()))
                .collect(),
        };
        let path = paths::ssh_route(&sandbox_id.to_string());
        let epochs = self.route_stream_epochs.clone();
        let bytes =
            serde_json::to_vec(&route).map_err(|_| Status::internal("serialize SSH route"))?;
        tokio::task::spawn_blocking(move || -> Result<(), Status> {
            let io = |err| Status::internal(format!("publish SSH route: {err}"));
            let parent = path
                .parent()
                .ok_or_else(|| Status::internal("missing SSH route directory"))?;
            let mut file = tempfile::NamedTempFile::new_in(parent).map_err(io)?;
            file.write_all(&bytes).map_err(io)?;
            file.as_file()
                .set_permissions(std::fs::Permissions::from_mode(0o644))
                .map_err(io)?;
            // Retirement holds this same lock. A stale publication must not
            // recreate the old route after its execution has been retired.
            let _epochs = epochs
                .lock()
                .map_err(|_| Status::internal("route epoch lock poisoned"))?;
            if fence.child_token().is_cancelled() {
                return Err(Status::aborted("execution changed during SSH apply"));
            }
            if std::fs::read(&path).ok().as_deref() != Some(&bytes) {
                file.persist(&path).map_err(|error| io(error.error))?;
            }
            Ok(())
        })
        .await
        .map_err(|_| Status::internal("SSH route task failed"))?
    }
}

pub(super) fn retire(id: SandboxId) {
    if let Err(error) = std::fs::remove_file(paths::ssh_route(&id.to_string()))
        && error.kind() != std::io::ErrorKind::NotFound
    {
        tracing::error!(%error, %id, "failed to retire SSH route");
    }
}
