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
        .sandbox_context(sandbox_id, snapshot_id, None)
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
        .sandbox_context(sandbox_id, snapshot_id, None)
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

#[tokio::test]
async fn cold_snapshot_write_requires_the_matching_active_archive_operation() -> TestDbResult<()> {
    use crate::{
        auth::{ClientService, K8sIdentity, ResolvedCaller},
        proto::ExchangeTokenRequest,
        storage_exchange::{StorageExchangeError, authorize_exchange},
    };
    use pplx_space_accounts_store::{NewOrganization, organizations::create_organization};
    use pplx_space_artifact_model::snapshot_shard;
    use pplx_space_credmgr_client::{
        AWS_CREDENTIALS_TOKEN_TYPE, STORAGE_READ_SCOPE, STORAGE_SESSION_TTL_SECONDS,
        STORAGE_TOKEN_AUDIENCE, STORAGE_WRITE_SCOPE, SUBJECT_ID_TOKEN_TYPE,
        TOKEN_EXCHANGE_GRANT_TYPE,
    };

    let db = pg_test_db().await?;
    let org = OrgId::from_uuid(SEED_ORG_ID);
    let other_org = OrgId::new();
    create_organization(
        &db.pool,
        NewOrganization {
            id: other_org,
            name: "Other organization".into(),
            slug: "other-organization".into(),
            parent_id: None,
            theme_primary: None,
            theme_secondary: None,
            logo_url: None,
        },
    )
    .await?;
    let (sandbox, other_sandbox) = (SandboxId::new(), SandboxId::new());
    let snapshot = SnapshotId::new();
    let operation = uuid::Uuid::now_v7();
    let store = PgStorageVendStore::new(Db::from(db.pool.clone()));
    let base = format!("tenant/cold/{operation}");
    let shard = snapshot_shard(&sandbox.to_string());
    let frozen = format!(
        "s3://example-snapshots/{base}/suspend_snapshots/{shard:02x}/{sandbox}/{snapshot}?region=us-east-1"
    );
    let wrong_frozen = frozen.replace("/tenant/", "/elsewhere/");
    set_snapshot_base_uri(&db, "s3://example-snapshots/tenant?region=us-east-1").await?;
    let node_id = NodeId::new();
    register_node_k8s(&db, node_id, "attributed-worker", "attributed-worker-uid").await?;
    seed_sandbox(&db, sandbox, Some(node_id)).await?;
    seed_sandbox(&db, other_sandbox, None).await?;
    sqlx::query(sql!(
        "INSERT INTO public_operations
        (operation_id, org_id, kind, target_type, target_id, state, payload_json)
        VALUES ($1, $2, 'archive_sandbox', 'sandbox', $3, 'queued', $4)"
    ))
    .bind(operation)
    .bind(org)
    .bind(format!("sbx_{sandbox}"))
    .bind(serde_json::json!({}))
    .execute(&db.pool)
    .await?;
    let caller = ResolvedCaller::K8sJwt(K8sIdentity::from_token_review(
        ClientService::VolumeManager,
        "credential-client",
        "credential-client-uid",
        "unplaced-worker",
        "unplaced-worker-uid",
    )?);
    let attributed = ResolvedCaller::K8sJwt(K8sIdentity::from_token_review(
        ClientService::VolumeManager,
        "credential-client",
        "credential-client-uid",
        "attributed-worker",
        "attributed-worker-uid",
    )?);
    let request = |base: &str, sandbox: SandboxId, snapshot: SnapshotId| {
        let shard = snapshot_shard(&sandbox.to_string());
        ExchangeTokenRequest {
            grant_type: TOKEN_EXCHANGE_GRANT_TYPE.into(),
            resource: format!(
                "arn:aws:s3:::example-snapshots/{base}/suspend_snapshots/{shard:02x}/{sandbox}/{snapshot}/metadata.json"
            ),
            audience: Some(STORAGE_TOKEN_AUDIENCE.into()),
            scope: Some(STORAGE_WRITE_SCOPE.into()),
            requested_token_type: AWS_CREDENTIALS_TOKEN_TYPE.into(),
            subject_token: Some(format!("sandbox:{sandbox}")),
            subject_token_type: Some(SUBJECT_ID_TOKEN_TYPE.into()),
            actor_token: None,
            actor_token_type: None,
            requested_expires_in: Some(STORAGE_SESSION_TTL_SECONDS),
            copy_source_resource: None,
        }
    };
    let exact = request(&base, sandbox, snapshot);
    let ordinary = request("tenant", sandbox, snapshot);
    let mut copy = exact.clone();
    copy.copy_source_resource = Some(ordinary.resource.clone());
    copy.scope = Some(format!("{STORAGE_READ_SCOPE} {STORAGE_WRITE_SCOPE}"));
    authorize_exchange(&store, &attributed, ordinary).await?;
    let destination = Some(frozen.as_str());
    for (state, kind, public_id, operation_org, uri, allowed) in [
        ("queued", "archive_sandbox", true, org, destination, true),
        ("running", "archive_sandbox", false, org, destination, true),
        ("failed", "archive_sandbox", false, org, destination, false),
        (
            "succeeded",
            "archive_sandbox",
            false,
            org,
            destination,
            false,
        ),
        ("queued", "fork_sandbox", false, org, destination, false),
        (
            "queued",
            "archive_sandbox",
            false,
            other_org,
            destination,
            false,
        ),
        ("queued", "archive_sandbox", false, org, None, false),
        (
            "queued",
            "archive_sandbox",
            false,
            org,
            Some(wrong_frozen.as_str()),
            false,
        ),
        ("queued", "archive_sandbox", false, org, destination, true),
    ] {
        let target = if public_id {
            format!("sbx_{sandbox}")
        } else {
            sandbox.to_string()
        };
        sqlx::query(sql!(
            "UPDATE public_operations
                SET state = $2, kind = $3, target_id = $4, org_id = $5,
                    payload_json = $6::jsonb || jsonb_build_object(
                        'copy_issued', jsonb_build_object('not_after', NOW() + INTERVAL '1 hour'))
              WHERE operation_id = $1"
        ))
        .bind(operation)
        .bind(state)
        .bind(kind)
        .bind(&target)
        .bind(operation_org)
        .bind(serde_json::json!({
            "source_snapshot_id": snapshot.to_string(),
            "destination_uri": uri,
        }))
        .execute(&db.pool)
        .await?;
        for (case, node, request) in [
            ("unattributed put", &caller, &exact),
            ("unattributed copy", &caller, &copy),
            ("attributed put", &attributed, &exact),
            ("attributed copy", &attributed, &copy),
        ] {
            let result = authorize_exchange(&store, node, request.clone()).await;
            assert_eq!(
                result.is_ok(),
                allowed,
                "{case}: {state} {kind} {operation_org} {uri:?}: {result:?}"
            );
        }
    }

    let mut wildcard = exact.clone();
    wildcard.resource = wildcard.resource.replace("metadata.json", "*");
    authorize_exchange(&store, &attributed, wildcard.clone())
        .await
        .expect_err("node attribution does not authorize prefix writes to Cold");
    wildcard.scope = Some(STORAGE_READ_SCOPE.into());
    authorize_exchange(&store, &attributed, wildcard).await?;
    let mut glob = exact.clone();
    glob.resource = glob.resource.replace("/cold/", "/c?ld/");
    authorize_exchange(&store, &attributed, glob)
        .await
        .expect_err("an exact IAM resource cannot contain a wildcard");
    let mut nested_fork = exact.clone();
    nested_fork.resource = nested_fork.resource.replace(
        "metadata.json",
        &format!("fork/{sandbox}/{}/metadata.json", SnapshotId::new()),
    );
    authorize_exchange(&store, &attributed, nested_fork).await?;
    let mut wrong_bucket = exact.clone();
    wrong_bucket.resource = wrong_bucket
        .resource
        .replace("example-snapshots", "other-snapshots");
    let nested_base =
        format!("{base}/suspend_snapshots/{shard:02x}/{sandbox}/{snapshot}/cold/{operation}");
    for (case, wrong) in [
        (
            "operation",
            request(
                &format!("tenant/cold/{}", uuid::Uuid::now_v7()),
                sandbox,
                snapshot,
            ),
        ),
        ("sandbox", request(&base, other_sandbox, snapshot)),
        ("snapshot", request(&base, sandbox, SnapshotId::new())),
        ("ordinary path", request("tenant", sandbox, snapshot)),
        ("wrong bucket", wrong_bucket),
        ("nested path", request(&nested_base, sandbox, snapshot)),
        (
            "wrong base",
            request(
                &format!("tenant/elsewhere/cold/{operation}"),
                sandbox,
                snapshot,
            ),
        ),
    ] {
        assert!(
            authorize_exchange(&store, &caller, wrong).await.is_err(),
            "{case}"
        );
    }

    for deadline in [
        None,
        Some("2026-02-30T00:00:00Z"),
        Some("2000-01-01T00:00:00Z"),
    ] {
        sqlx::query(sql!(
            "UPDATE public_operations SET payload_json = (payload_json - 'copy_issued') ||
                CASE WHEN $2::text IS NULL THEN '{}'::jsonb ELSE
                    jsonb_build_object('copy_issued', jsonb_build_object('not_after', $2)) END
              WHERE operation_id = $1"
        ))
        .bind(operation)
        .bind(deadline)
        .execute(&db.pool)
        .await?;
        assert!(
            matches!(
                authorize_exchange(&store, &attributed, exact.clone()).await,
                Err(crate::storage_exchange::StorageExchangeError::UnauthorizedResource)
            ),
            "archive grant was not refused cleanly for deadline {deadline:?}"
        );
    }
    sqlx::query(sql!(
        "UPDATE public_operations SET payload_json = jsonb_set(
             payload_json, '{copy_issued,not_after}', to_jsonb(NOW() + INTERVAL '1 hour'))
         WHERE operation_id = $1"
    ))
    .bind(operation)
    .execute(&db.pool)
    .await?;
    set_snapshot_base_uri(&db, "s3://example-snapshots/elsewhere?region=us-east-1").await?;
    for denied in [
        exact.clone(),
        request(&format!("elsewhere/cold/{operation}"), sandbox, snapshot),
    ] {
        authorize_exchange(&store, &caller, denied)
            .await
            .expect_err("a changed organization base must not grant either destination");
    }
    // Same bucket and prefix, another region: the frozen destination no
    // longer equals the one the current base derives.
    set_snapshot_base_uri(&db, "s3://example-snapshots/tenant?region=us-west-2").await?;
    authorize_exchange(&store, &caller, exact)
        .await
        .expect_err("a base change in region alone must not grant the frozen destination");

    // A base that itself ends in `cold/<uuid>` keeps its ordinary snapshot
    // keys under node attribution.
    let cold_named_base = format!("tenant/cold/{}", uuid::Uuid::now_v7());
    set_snapshot_base_uri(
        &db,
        &format!("s3://example-snapshots/{cold_named_base}?region=us-east-1"),
    )
    .await?;
    let ordinary = request(&cold_named_base, sandbox, snapshot);
    authorize_exchange(&store, &attributed, ordinary.clone()).await?;
    assert!(matches!(
        authorize_exchange(&store, &caller, ordinary).await,
        Err(StorageExchangeError::WrongNode)
    ));
    Ok(())
}
