use std::collections::BTreeMap;

use pplx_space_accounts::NodeId;
use pplx_space_snapshot_model::SnapshotId;

use pplx_space_accounts::{OrgId, UserId};
use pplx_space_accounts_store::organizations::{OrganizationPatch, update_organization};
use pplx_space_artifact_model::ExactStorageUri;
use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, TestDb, TestDbResult, pg_test_db};
use pplx_space_execution_spec::DiskIoLimits;
use pplx_space_net_common::NetworkPolicyV1;
use pplx_space_node_model::{NODE_MANAGED_BY_SPACE, NodeRole};
use pplx_space_node_registration_store::{K8sNodeRegistration, register_k8s_node};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_store::{SandboxCreate, SandboxMetadata, insert_unplaced};
use pplx_space_snapshot_model::{SnapshotKind, SnapshotState};
use pplx_space_snapshot_store::NewSnapshot;
use pplx_space_sql_locator::sql;
use pplx_space_template_model::{
    TemplateDesiredState, TemplateId, TemplateName, TemplateVisibility,
};
use pplx_space_template_store::templates::{NewTemplate, insert_if_absent};

use super::*;

/// Register `node_id` as a ready Kubernetes worker named `name` with `uid`.
async fn register_node_k8s(
    db: &TestDb,
    node_id: NodeId,
    name: &str,
    uid: &str,
) -> TestDbResult<()> {
    let mut conn = db.pool.acquire().await?;
    register_k8s_node(
        &mut *conn,
        K8sNodeRegistration {
            node_id,
            name,
            uid,
            role: NodeRole::Worker,
            address: Some("127.0.0.1"),
            state: "ready",
            manage_state: false,
            instance_id: None,
        },
        |_| {},
    )
    .await?;
    Ok(())
}

/// Set the seed organization's snapshot base URI.
async fn set_snapshot_base_uri(db: &TestDb, uri: &str) -> TestDbResult<()> {
    update_organization(
        &db.pool,
        OrgId::from_uuid(SEED_ORG_ID),
        OrganizationPatch {
            name: None,
            slug: None,
            theme_primary: None,
            theme_secondary: None,
            logo_url: None,
            snapshot_base_object_storage_uri: Some(Some(uri.to_owned())),
            byok_enabled: None,
        },
    )
    .await?
    .expect("seed organization");
    Ok(())
}

/// Create `sandbox_id` for the seed user and organization, unplaced; with
/// `node_id`, record it as the sandbox's active node, as a cold create does.
async fn seed_sandbox(
    db: &TestDb,
    sandbox_id: SandboxId,
    node_id: Option<NodeId>,
) -> TestDbResult<()> {
    let env = BTreeMap::new();
    let metadata = SandboxMetadata::new();
    let auto_lifecycle = AutoLifecyclePolicy::default();
    let create = SandboxCreate {
        id: sandbox_id,
        name: None,
        user_id: UserId::from_uuid(SEED_USER_ID),
        org_id: OrgId::from_uuid(SEED_ORG_ID),
        managed_by: NODE_MANAGED_BY_SPACE,
        template: "storage-vend-sandbox-template",
        content_hash: "storage-vend-sandbox-content",
        vcpu: None,
        memory_mib: None,
        disk_mib: None,
        disk_io_limits: DiskIoLimits::default(),
        env: &env,
        metadata: &metadata,
        auto_lifecycle: &auto_lifecycle,
        network_policy_override_json: None,
        egress_profiles: &[],
        activating_client_id: None,
        tenant_id: Default::default(),
    };
    insert_unplaced(&db.pool, &create, false, None, 0).await?;
    if let Some(node_id) = node_id {
        // A cold create's placement: the active node only, with no target, so
        // the attribution test pins the active-node arm on its own.
        pplx_space_sandbox_store::create::record_created_placement(&db.pool, sandbox_id, node_id)
            .await?;
    }
    Ok(())
}

#[tokio::test]
async fn reads_sandbox_template_and_per_org_vend_authority() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    let snapshot_id = SnapshotId::new();
    let template = TemplateName::parse("storage-vend-template")?;
    register_node_k8s(&db, node_id, "worker-a", "worker-a-uid").await?;
    set_snapshot_base_uri(&db, "s3://tenant-snapshots/acme?region=us-east-1").await?;
    seed_sandbox(&db, sandbox_id, Some(node_id)).await?;
    insert_if_absent(
        &db.pool,
        NewTemplate {
            id: TemplateId::new(),
            name: template.as_str(),
            description: None,
            org_id: Some(OrgId::from_uuid(SEED_ORG_ID)),
            visibility: TemplateVisibility::Generic,
            network_policy: &NetworkPolicyV1::deny_all(),
            desired_state: TemplateDesiredState::Present,
        },
    )
    .await?
    .expect("the template is new");
    let role = "arn:aws:iam::123456789012:role/acme-snapshots";
    // No SPACE code writes this table: the vend authority reads a row "when
    // one is registered" (docs/space/design/credential-token-exchange.md).
    sqlx::query(sql!(
        "INSERT INTO org_storage_vend_identities (org_id, provider, identity)
         VALUES ($1, 'aws-sts', $2)"
    ))
    .bind(SEED_ORG_ID)
    .bind(role)
    .execute(&db.pool)
    .await?;

    let store = PgStorageVendStore::new(Db::from(db.pool.clone()));
    let sandbox = store
        .sandbox_context(sandbox_id, snapshot_id)
        .await?
        .expect("sandbox context");
    assert_eq!(sandbox.organization_id, OrgId::from_uuid(SEED_ORG_ID));
    assert_eq!(sandbox.nodes[0].uid.as_str(), "worker-a-uid");
    assert_eq!(sandbox.snapshot_storage[0].bucket, "tenant-snapshots");
    assert_eq!(
        store.template_owner(&template).await?,
        Some(Some(OrgId::from_uuid(SEED_ORG_ID)))
    );
    assert_eq!(
        store
            .org_vend_identity(OrgId::from_uuid(SEED_ORG_ID))
            .await?
            .expect("org vend identity"),
        StorageVendIdentity {
            provider: StorageVendProvider::AwsSts,
            identity: role.to_string(),
        }
    );
    Ok(())
}

#[tokio::test]
async fn reads_unplaced_node_history_and_the_recorded_snapshot_uri() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let earlier_node_id = NodeId::new();
    let execution_node_id = NodeId::new();
    let snapshot_node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    let snapshot_id = SnapshotId::new();
    for (node_id, name, uid) in [
        (earlier_node_id, "worker-earlier", "earlier-uid"),
        (execution_node_id, "worker-execution", "execution-uid"),
        (snapshot_node_id, "worker-snapshot", "snapshot-uid"),
    ] {
        register_node_k8s(&db, node_id, name, uid).await?;
    }
    set_snapshot_base_uri(&db, "not a storage uri").await?;
    seed_sandbox(&db, sandbox_id, None).await?;
    // The sandbox ran on `worker-earlier`, then, at generation 2, on
    // `worker-execution`; both executions have ended. Only the latest
    // execution's node is attributed.
    for (pod_name, node_name) in [
        ("earlier-sandbox", "worker-earlier"),
        ("retired-sandbox", "worker-execution"),
    ] {
        use pplx_space_sandbox_store::k8s_executions::{claim, materialize, retire};
        let mut tx = db.pool.begin().await?;
        let generation = claim::mint_generation(&mut *tx, sandbox_id).await?;
        claim::insert_creating_claim(&mut *tx, sandbox_id, generation, pod_name, "space")
            .await?
            .expect("the sandbox has no active execution");
        tx.commit().await?;
        let recorded = materialize::record_node_name(&db.pool, sandbox_id, node_name).await?
            && retire::finish_active(&db.pool, sandbox_id, "terminated").await?;
        recorded
            .then_some(())
            .expect("the execution ran on its node and ended");
    }
    let mut conn = db.pool.acquire().await?;
    pplx_space_snapshot_store::insert(
        &mut *conn,
        &NewSnapshot::new(
            snapshot_id,
            sandbox_id,
            SnapshotKind::Disk,
            SnapshotState::Ready,
            OrgId::from_uuid(SEED_ORG_ID),
            ExactStorageUri::parse("s3://historical-snapshots/old-prefix?region=us-east-1")?,
        )
        .with_source_node_id(Some(snapshot_node_id)),
    )
    .await?;
    drop(conn);

    let context = PgStorageVendStore::new(Db::from(db.pool.clone()))
        .sandbox_context(sandbox_id, snapshot_id)
        .await?
        .expect("sandbox context");
    let node_uids: Vec<_> = context.nodes.iter().map(|node| node.uid.as_str()).collect();
    assert!(node_uids.contains(&"execution-uid"));
    assert!(
        !node_uids.contains(&"earlier-uid"),
        "an earlier execution's node is not attributed"
    );
    assert!(node_uids.contains(&"snapshot-uid"));
    assert_eq!(context.snapshot_storage.len(), 1);
    assert_eq!(context.snapshot_storage[0].bucket, "historical-snapshots");
    assert!(context.snapshot_storage_configuration_invalid);
    Ok(())
}
