//! What a successful start does to the sandbox row's artifact pin.
//!
//! The property: **once a start lands, a disk pin no longer describes the
//! sandbox, so it's dropped; a suspend pin is kept, and a row the start can't
//! write keeps whatever it had.** A stopped re-placement's finalize leaves its
//! disk pin in place, and a pin that outlived the next start and stop would
//! make every later forced drain of the sandbox's node refuse it.

use pplx_space_accounts::NodeId;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::{ArtifactKind, ArtifactOrigin, LocalArtifactId};
use sqlx::PgPool;

use super::*;
use pplx_space_db_test_fixtures::pg_test_db;
use pplx_space_sandbox_store::action_stamp::StartSubstrate;
use pplx_space_test_env::TestResult;

/// A worker the pinned rows were published from.
async fn register_worker(pool: &PgPool) -> TestResult<NodeId> {
    use pplx_space_node_registration_store::{K8sNodeRegistration, register_k8s_node};
    let node_id = NodeId::new();
    let name = format!("node-{node_id}");
    let uid = format!("uid-{node_id}");
    if !register_k8s_node(
        &mut *pool.acquire().await?,
        K8sNodeRegistration {
            node_id,
            name: &name,
            uid: &uid,
            role: pplx_space_node_model::NodeRole::Worker,
            address: Some("10.0.0.1"),
            state: "ready",
            manage_state: false,
            instance_id: None,
        },
        |_| {},
    )
    .await?
    {
        return Err(format!("node {node_id} registers").into());
    }
    Ok(node_id)
}

/// A Kubernetes sandbox in `lifecycle` whose node published `pin` as its
/// current local artifact (`artifact_marker::set_current_local_artifact`).
/// Created `creating` and unplaced, then moved by the post-action stamp that
/// ends in `stopped` or `suspended`. A `failed` row is a stopped one with
/// `node_id` as its active node (`create::record_created_placement`) whose
/// node then reported the runtime failed (`ingest::mark_published_failed`).
///
/// On a Kubernetes row the suspend stamp stands in for the Kubernetes
/// suspend's claim and finalize, which need a running execution; it sets
/// only the lifecycle, so the row keeps the node columns it had before the
/// stamp, where the finalize would clear `active_node_id`.
async fn insert_pinned(
    pool: &PgPool,
    node_id: NodeId,
    lifecycle: &str,
    pin: (LocalArtifactId, ArtifactKind, ArtifactOrigin),
) -> TestResult<SandboxId> {
    use pplx_space_sandbox_store::action_stamp::{ActionStamp, stamp_action_lifecycle};
    let sandbox_id = SandboxId::new();
    let network_policy = serde_json::to_value(pplx_space_net_common::NetworkPolicyV1::default())?;
    pplx_space_sandbox_store::create::insert_unplaced(
        pool,
        &pplx_space_sandbox_store::SandboxCreate {
            id: sandbox_id,
            name: None,
            user_id: pplx_space_accounts::UserId::from_uuid(
                pplx_space_db_test_fixtures::SEED_USER_ID,
            ),
            org_id: pplx_space_accounts::OrgId::from_uuid(pplx_space_db_test_fixtures::SEED_ORG_ID),
            managed_by: "k8s",
            template: "seed",
            content_hash: "hash-seed",
            vcpu: None,
            memory_mib: None,
            disk_mib: None,
            disk_io_limits: pplx_space_execution_spec::DiskIoLimits::default(),
            env: &std::collections::BTreeMap::new(),
            metadata: &pplx_space_sandbox_store::SandboxMetadata::new(),
            auto_lifecycle: &pplx_space_auto_lifecycle::AutoLifecyclePolicy::disabled(),
            network_policy_override_json: Some(&network_policy),
            egress_profiles: &[],
            activating_client_id: None,
            tenant_id: Default::default(),
        },
        false,
        None,
        0,
    )
    .await?;
    let stamped = match lifecycle {
        "stopped" => stamp_action_lifecycle(pool, sandbox_id, ActionStamp::Stop).await?,
        "suspended" => stamp_action_lifecycle(pool, sandbox_id, ActionStamp::Suspend).await?,
        "failed" => {
            pplx_space_sandbox_store::create::record_created_placement(pool, sandbox_id, node_id)
                .await?;
            stamp_action_lifecycle(pool, sandbox_id, ActionStamp::Stop).await?
        }
        _ => return Err(format!("no pinned {lifecycle} seed").into()),
    };
    if !stamped {
        return Err(format!("sandbox {sandbox_id} takes the {lifecycle} stamps").into());
    }
    let (artifact_id, kind, origin) = pin;
    pplx_space_sandbox_store::artifact_marker::set_current_local_artifact(
        &mut *pool.acquire().await?,
        sandbox_id,
        Some((artifact_id, kind)),
        origin,
    )
    .await?;
    if lifecycle == "failed" {
        let failed = pplx_space_sandbox_store::ingest::mark_published_failed(
            pool,
            node_id,
            serde_json::json!([{ "sandbox_id": sandbox_id.as_uuid(), "published_lifecycle": "failed" }]),
        )
        .await?;
        if failed.len() != 1 {
            return Err(format!("sandbox {sandbox_id} takes its node's failed report").into());
        }
    }
    Ok(sandbox_id)
}

async fn row(
    pool: &PgPool,
    sandbox_id: SandboxId,
) -> TestResult<(String, Option<LocalArtifactId>, Option<String>)> {
    let record = pplx_space_sandbox_store::get(pool, sandbox_id)
        .await?
        .ok_or_else(|| format!("sandbox {sandbox_id} exists"))?;
    Ok((
        record.lifecycle,
        record.current_local_artifact_id,
        record.current_local_artifact_kind,
    ))
}

#[tokio::test(flavor = "current_thread")]
async fn a_successful_start_drops_a_disk_pin_and_keeps_a_suspend_pin() -> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;

    let node_id = register_worker(pool).await?;
    let disk = LocalArtifactId::new();
    let re_placed = insert_pinned(
        pool,
        node_id,
        "stopped",
        (disk, ArtifactKind::Disk, ArtifactOrigin::Stop),
    )
    .await?;
    let full = LocalArtifactId::new();
    let suspended = insert_pinned(
        pool,
        node_id,
        "suspended",
        (full, ArtifactKind::Full, ArtifactOrigin::Suspend),
    )
    .await?;
    let failed_disk = LocalArtifactId::new();
    let failed = insert_pinned(
        pool,
        node_id,
        "failed",
        (failed_disk, ArtifactKind::Disk, ArtifactOrigin::Stop),
    )
    .await?;

    for (sandbox_id, substrate) in [
        (re_placed, StartSubstrate::ClaimsRestoring),
        (suspended, StartSubstrate::LeavesSuspended),
        (failed, StartSubstrate::ClaimsRestoring),
    ] {
        maybe_mark_started_after_start(&Db::from(pool.clone()), sandbox_id, substrate).await;
    }

    assert_eq!(
        row(pool, re_placed).await?,
        ("started".to_owned(), None, None),
        "a started guest can write past a stopped rootfs's disk pin"
    );
    assert_eq!(
        row(pool, suspended).await?,
        ("started".to_owned(), Some(full), Some("full".to_owned())),
        "a suspend pin stays, as the node keeps it on `started`"
    );
    assert_eq!(
        row(pool, failed).await?,
        (
            "failed".to_owned(),
            Some(failed_disk),
            Some("disk".to_owned())
        ),
        "a row the start may not write keeps its pin"
    );
    Ok(())
}
