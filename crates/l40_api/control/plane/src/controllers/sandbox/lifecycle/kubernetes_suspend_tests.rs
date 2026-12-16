//! The suspend action's lifecycle write on the Kubernetes substrate, whose
//! `suspend_execution` commits `suspended` itself.

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use crate::metrics::sandbox::api::SandboxApiMetricIdentity;
use pplx_space_db_test_fixtures::pg_test_db;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_store::artifact_marker::set_current_local_artifact;
use pplx_space_sandbox_store::k8s_executions::transition::compare_and_set_active_state;
use pplx_space_snapshot_model::{ArtifactKind, ArtifactOrigin, LocalArtifactId};
use pplx_space_test_env::TestResult;

use super::*;
use crate::controllers::substrate::kubernetes::test_fixtures::{
    deleted_pod_kubernetes_client, substrate_with_store_and_client,
};
use pplx_space_sandbox_test_fixtures::{insert_running_k8s_execution, insert_unplaced_k8s_sandbox};

const POD_NAME: &str = "space-sbx-suspend-race-g1";
const POD_UID: &str = "suspend-race-uid";

/// A wake that claims the sandbox right after the substrate commits its
/// suspend keeps the row. The suspend action writes no lifecycle of its own
/// afterwards: a trailing `suspended` would put the woken, routed sandbox
/// back to `suspended` while its new execution stays active, the shape whose
/// pod holds the only copy of the sandbox's state.
///
/// A deferred trigger stands in for the wake: it moves the row to
/// `restoring` when the transaction that committed `suspended` commits,
/// which is after the substrate's write and before anything the controller
/// does next.
#[tokio::test(flavor = "current_thread")]
async fn suspend_keeps_a_wake_that_claimed_after_the_suspend_committed() -> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let sandbox_id = SandboxId::new();
    insert_unplaced_k8s_sandbox(pool, sandbox_id, "suspending").await?;
    // The node already committed the suspend, so the substrate only retires
    // the pod and finalizes the row; it never reaches the node.
    let artifact_id = LocalArtifactId::new();
    set_current_local_artifact(
        &mut *pool.acquire().await?,
        sandbox_id,
        Some((artifact_id, ArtifactKind::Full)),
        ArtifactOrigin::Suspend,
    )
    .await?;
    let pinned = pplx_space_sandbox_store::get(pool, sandbox_id)
        .await?
        .and_then(|row| row.current_local_artifact_id);
    if pinned != Some(artifact_id) {
        return Err("the suspending row takes the artifact pin".into());
    }
    insert_running_k8s_execution(pool, sandbox_id, 1, POD_NAME, POD_UID, None, true).await?;
    if compare_and_set_active_state(pool, sandbox_id, 1, "suspended", "running")
        .await?
        .is_none()
    {
        return Err("the seeded execution is not running".into());
    }
    sqlx::query(sql!(
        "CREATE FUNCTION wake_claims_after_suspend() RETURNS trigger AS $$
         BEGIN
             UPDATE sandboxes SET lifecycle = 'restoring' WHERE id = NEW.id;
             RETURN NULL;
         END;
         $$ LANGUAGE plpgsql"
    ))
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "CREATE CONSTRAINT TRIGGER wake_claims_after_suspend
             AFTER UPDATE OF lifecycle ON sandboxes
             DEFERRABLE INITIALLY DEFERRED
             FOR EACH ROW
             WHEN (OLD.lifecycle = 'suspending' AND NEW.lifecycle = 'suspended')
             EXECUTE FUNCTION wake_claims_after_suspend()"
    ))
    .execute(pool)
    .await?;

    let mut substrate = substrate_with_store_and_client(
        pool.clone(),
        deleted_pod_kubernetes_client(POD_NAME, POD_UID, Arc::new(AtomicUsize::new(0))),
    );
    substrate.k8s.k8s_blocking_delete_timeout = std::time::Duration::from_millis(500);
    let controller = SandboxController::new(
        crate::controllers::substrate::Substrate::from_kubernetes(substrate),
    );
    let sandbox = crate::controllers::sandbox::fetch_sandbox(pool, sandbox_id)
        .await?
        .expect("sandbox row exists");

    controller
        .action(
            &Db::from(pool.clone()),
            sandbox_id,
            Some(&sandbox),
            SandboxApiMetricIdentity::native(SandboxAction::Suspend.as_str()),
            SandboxAction::Suspend,
            None,
            crate::controllers::substrate::ActivationClient::Native,
        )
        .await?;

    let lifecycle = pplx_space_sandbox_store::get(pool, sandbox_id)
        .await?
        .ok_or("sandbox row exists")?
        .lifecycle;
    assert_eq!(lifecycle, "restoring");
    Ok(())
}
