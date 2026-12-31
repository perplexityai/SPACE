//! Resolve only operator-provisioned decisions. A caller supplies an opaque
//! UUID, never a path, signed document, deadline or execution identity.
use super::{Db, SandboxController, Uuid};
use crate::models::Sandbox;
use pplx_space_public_api::CreateCommandRequest;
use serde::Deserialize;
use time::OffsetDateTime;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LaunchApproval {
    name: String,
    request_id: uuid::Uuid,
    operation_id: uuid::Uuid,
    actor: String,
    org: String,
    sandbox: String,
    activation: String,
    execution_generation: i64,
    pod_uid: Option<String>,
    revision: i64,
    daemon: String,
    executable: String,
    launch_digest: [u8; 32],
    #[serde(with = "time::serde::rfc3339")]
    issued_at: OffsetDateTime,
    #[serde(with = "time::serde::rfc3339")]
    start_by: OffsetDateTime,
    #[serde(with = "time::serde::rfc3339")]
    recover_by: OffsetDateTime,
    #[serde(with = "time::serde::rfc3339")]
    expires_at: OffsetDateTime,
    withdrawal_margin_ms: u32,
    allow_vm_fence: bool,
}

impl SandboxController {
    pub(crate) async fn resolver_record(&self, reference: &str) -> Option<(Uuid, String, String)> {
        use tokio::io::AsyncReadExt;
        let id = Uuid::parse_str(reference).ok().filter(|id| !id.is_nil())?;
        let root = std::path::PathBuf::from(std::env::var_os("SPACE_POLICY_GRANT_DIRECTORY")?);
        if !root.is_absolute() {
            return None;
        }
        let mut record = String::new();
        let file = tokio::fs::File::open(root.join(id.to_string()))
            .await
            .ok()?;
        if !file.metadata().await.ok()?.is_file() {
            return None;
        }
        file.take(8193).read_to_string(&mut record).await.ok()?;
        if record.len() > 8192 {
            return None;
        }
        Some((
            id,
            std::env::var("SPACE_POLICY_RESOLVER_PUBLIC_KEY").ok()?,
            record,
        ))
    }

    pub(crate) async fn approved_command(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        actor: pplx_space_accounts::UserId,
        request: &CreateCommandRequest,
        grant: &str,
    ) -> Result<crate::public_sessions::grants::Reservation, ()> {
        let (reference, key, record) = self.resolver_record(grant).await.ok_or(())?;
        let payload = self
            .route_ed25519_authority
            .as_ref()
            .and_then(|authority| authority.approved_launch(key, record.trim()))
            .ok_or(())?;
        let a: LaunchApproval = serde_json::from_slice(&payload).map_err(|_| ())?;
        let now = OffsetDateTime::now_utc();
        let margin = time::Duration::milliseconds(i64::from(a.withdrawal_margin_ms));
        let activation = sandbox.active_activation_attempt_id.ok_or(())?;
        if a.actor != actor.to_string()
            || a.org != sandbox.org_id.to_string()
            || a.sandbox != sandbox.id.to_string()
            || a.activation != activation.to_string()
            || Some(a.execution_generation) != sandbox.active_execution_generation
            || a.request_id != reference
            || a.issued_at > now
            || a.issued_at >= a.start_by
            || a.start_by >= a.recover_by
            || a.withdrawal_margin_ms < crate::public_sessions::grants::MIN_WITHDRAWAL_MS
            || !a.allow_vm_fence
            || a.expires_at <= now
            || a.expires_at - a.issued_at > time::Duration::minutes(5)
            || a.expires_at - a.recover_by <= margin
            || a.launch_digest == [0; 32]
            || a.operation_id.is_nil()
            || a.name.is_empty()
            || a.name.len() > 128
            || !a
                .name
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_' | b'.'))
            || request.command.as_slice() != [a.name.as_str()]
            || request.cwd.as_deref().unwrap_or("/") != "/"
            || !request.env.as_map().is_empty()
            || request.user.is_some()
            || request.pty.is_some()
            || request.timeout.is_some()
            || request.stdin.unwrap_or(false)
        {
            return Err(());
        }
        let observed = pplx_space_sandbox_store::guest_config::get(db, sandbox.id)
            .await
            .map_err(|_| ())?
            .ok_or(())?;
        if observed.generation != a.revision
            || observed.service_generation.as_ref() != Some(&a.daemon)
            || observed.confinement_level()
                != Some(pplx_space_guest_config::registry::ConfinementLevel::ProcessTree)
            || !observed
                .sandbox_override
                .as_ref()
                .is_some_and(|config| config.eligible_launch(&a.executable))
        {
            return Err(());
        }
        use pplx_space_node_model::NodeManagedBy;
        let pod_uid = match sandbox.active_node_managed_by.ok_or(())? {
            NodeManagedBy::Space => None,
            NodeManagedBy::Kubernetes => Some(sandbox.active_pod_uid.as_ref().ok_or(())?.as_str()),
        };
        if a.pod_uid.as_deref() != pod_uid {
            return Err(());
        }
        let specification = crate::public_sessions::grants::LaunchSpec {
            name: a.name,
            executable: a.executable,
            allow_vm_fence: a.allow_vm_fence,
            withdrawal_margin_ms: a.withdrawal_margin_ms,
            issued_at: a.issued_at.unix_timestamp(),
            pod_uid: a.pod_uid,
        };
        Ok(crate::public_sessions::grants::Reservation {
            request_id: a.request_id,
            operation_id: a.operation_id,
            actor_id: actor,
            sandbox_id: sandbox.id,
            org_id: sandbox.org_id,
            revision: a.revision,
            launch_digest: a.launch_digest,
            specification,
            node_id: sandbox.active_node_id.ok_or(())?,
            activation_id: activation,
            execution_generation: a.execution_generation.try_into().map_err(|_| ())?,
            daemon_id: a.daemon,
            start_by: a.start_by,
            recover_by: a.recover_by,
            expires_at: a.expires_at,
        })
    }
}
