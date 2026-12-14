use pplx_space_db_test_fixtures::{TestDb, TestDbResult, pg_test_db};
use pplx_space_sql_locator::sql;
use rstest::{fixture, rstest};

use super::*;

/// The Kubernetes Node UID [`register_k8s_builder`] registers `node_id` under.
fn k8s_builder_uid(node_id: NodeId) -> String {
    format!("{node_id}-uid")
}

/// Register `node_id` as a ready Kubernetes builder at `address`, as the
/// node sync does: Node `builder-{node_id}`, UID [`k8s_builder_uid`].
async fn register_k8s_builder(
    pool: &sqlx::PgPool,
    node_id: NodeId,
    address: &str,
) -> TestDbResult<()> {
    let mut tx = pool.begin().await?;
    pplx_space_node_registration_store::register_k8s_node(
        &mut *tx,
        pplx_space_node_registration_store::K8sNodeRegistration {
            node_id,
            name: &format!("builder-{node_id}"),
            uid: &k8s_builder_uid(node_id),
            role: pplx_space_node_model::NodeRole::Builder,
            address: Some(address),
            state: "ready",
            manage_state: true,
            instance_id: None,
        },
        |_| {},
    )
    .await?;
    tx.commit().await?;
    Ok(())
}

const TEST_ORG: OrgId = OrgId::from_uuid(uuid::Uuid::from_u128(1));

struct StoreFixture {
    store: TemplateBuildJobsStore,
    builder_nodes: [NodeId; 2],
    db: TestDb,
}

#[fixture]
async fn store_fixture() -> TestDbResult<StoreFixture> {
    let db = pg_test_db().await?;
    let store = TemplateBuildJobsStore::new(db.pool.clone());
    let builder_nodes = [NodeId::new(), NodeId::new()];
    for (index, node_id) in builder_nodes.iter().enumerate() {
        register_k8s_builder(&db.pool, *node_id, &format!("10.0.0.{}", index + 1)).await?;
    }
    Ok(StoreFixture {
        store,
        builder_nodes,
        db,
    })
}

/// Register `name` as a generic template owned by `TEST_ORG`, with the
/// default network policy.
async fn insert_owned_template(pool: &sqlx::PgPool, name: &TemplateName) -> TestDbResult<()> {
    crate::templates::insert_if_absent(
        pool,
        crate::templates::NewTemplate {
            id: pplx_space_template_model::TemplateId::new(),
            name: name.as_str(),
            description: None,
            org_id: Some(TEST_ORG),
            visibility: pplx_space_template_model::TemplateVisibility::Generic,
            network_policy: &pplx_space_net_common::NetworkPolicyV1::default(),
            desired_state: pplx_space_template_model::TemplateDesiredState::Present,
        },
    )
    .await?
    .ok_or_else(|| format!("template {name} is already registered"))?;
    Ok(())
}

fn template_name() -> TemplateName {
    TemplateName::parse("code-runtime").unwrap()
}

#[rstest]
#[tokio::test]
async fn records_e2b_build_on_the_pending_job(
    #[future] store_fixture: TestDbResult<StoreFixture>,
) -> TestDbResult<()> {
    let fixture = store_fixture.await?;
    let template_name = template_name();
    let client_build_id = BuildRunId::new().to_string();
    let daemon_job_id = BuildRunId::new();
    let spec = BuildSpec {
        tags: vec!["latest".to_string()],
        cpu_count: Some(4),
        memory_mb: Some(8192),
    };
    fixture
        .store
        .record_build_spec(TEST_ORG, &template_name, &client_build_id, spec.clone())
        .await?;

    fixture
        .store
        .record_accepted_build(
            TEST_ORG,
            &template_name,
            Some(&client_build_id),
            daemon_job_id,
            Some(fixture.builder_nodes[0]),
            BuilderPinnedGrants::default(),
        )
        .await?;
    let job = fixture
        .store
        .lookup_build(TEST_ORG, &template_name, &client_build_id)
        .await?;
    let stored_spec = fixture
        .store
        .lookup_build_spec(TEST_ORG, &template_name, &client_build_id)
        .await?;
    let builder_node = fixture.store.find_builder_node(daemon_job_id).await?;

    assert_eq!(job.map(|job| job.daemon_job_id), Some(daemon_job_id));
    assert_eq!(stored_spec, Some(spec));
    assert_eq!(builder_node, Some(fixture.builder_nodes[0]));
    Ok(())
}

#[rstest]
#[tokio::test]
async fn records_admin_build_with_the_daemon_job_id_as_its_build_id(
    #[future] store_fixture: TestDbResult<StoreFixture>,
) -> TestDbResult<()> {
    let fixture = store_fixture.await?;
    let template_name = template_name();
    let daemon_job_id = BuildRunId::new();

    fixture
        .store
        .record_accepted_build(
            TEST_ORG,
            &template_name,
            None,
            daemon_job_id,
            Some(fixture.builder_nodes[0]),
            BuilderPinnedGrants::default(),
        )
        .await?;
    let job = fixture
        .store
        .lookup_build(TEST_ORG, &template_name, &daemon_job_id.to_string())
        .await?;

    assert_eq!(job.map(|job| job.daemon_job_id), Some(daemon_job_id));
    Ok(())
}

#[rstest]
#[tokio::test]
async fn recording_unknown_builder_node_is_atomic(
    #[future] store_fixture: TestDbResult<StoreFixture>,
) -> TestDbResult<()> {
    let fixture = store_fixture.await?;
    let template_name = template_name();
    let daemon_job_id = BuildRunId::new();

    let error = fixture
        .store
        .record_accepted_build(
            TEST_ORG,
            &template_name,
            None,
            daemon_job_id,
            Some(NodeId::new()),
            BuilderPinnedGrants::default(),
        )
        .await
        .unwrap_err();
    let job = fixture
        .store
        .lookup_build(TEST_ORG, &template_name, &daemon_job_id.to_string())
        .await?;

    assert!(matches!(
        error,
        TemplateBuildJobsStoreError::Storage(ref error)
            if error.kind() == pplx_space_postgres_pool::DbErrorKind::ForeignKeyViolation
    ));
    assert_eq!(job, None);
    Ok(())
}

#[rstest]
#[tokio::test]
async fn deleting_builder_node_keeps_job_for_unpinned_fallback(
    #[future] store_fixture: TestDbResult<StoreFixture>,
) -> TestDbResult<()> {
    let fixture = store_fixture.await?;
    let template_name = template_name();
    let daemon_job_id = BuildRunId::new();
    fixture
        .store
        .record_accepted_build(
            TEST_ORG,
            &template_name,
            None,
            daemon_job_id,
            Some(fixture.builder_nodes[0]),
            BuilderPinnedGrants::default(),
        )
        .await?;

    // The builder has no drain or sandboxes: an orphan.
    let mut tx = fixture.db.pool.begin().await?;
    if !pplx_space_node_registration_store::orphaned_nodes::delete_if_orphan(
        &mut *tx,
        fixture.builder_nodes[0],
        Some(&k8s_builder_uid(fixture.builder_nodes[0])),
    )
    .await?
    {
        return Err("the builder node was not deleted".into());
    }
    tx.commit().await?;
    let job = fixture
        .store
        .lookup_build(TEST_ORG, &template_name, &daemon_job_id.to_string())
        .await?;
    let builder_node = fixture.store.find_builder_node(daemon_job_id).await?;

    assert_eq!(job.map(|job| job.daemon_job_id), Some(daemon_job_id));
    assert_eq!(builder_node, None);
    Ok(())
}

#[rstest]
#[tokio::test]
async fn job_writes_preserve_owner_and_legacy_nulls(
    #[future] store_fixture: TestDbResult<StoreFixture>,
) -> TestDbResult<()> {
    let fixture = store_fixture.await?;
    let name = template_name();
    let other = OrgId::from_uuid(uuid::Uuid::from_u128(2));
    fixture
        .store
        .record_build_spec(TEST_ORG, &name, "owned", BuildSpec::default())
        .await?;
    // A build an older release recorded before jobs carried an owner.
    sqlx::query(sql!(
        "INSERT INTO template_build_jobs (template_id, build_id) VALUES ($1, 'legacy')"
    ))
    .bind(name.as_str())
    .execute(&fixture.db.pool)
    .await?;
    let job = BuildRunId::new();

    let conflict = fixture
        .store
        .record_build_spec(other, &name, "owned", BuildSpec::default())
        .await;
    fixture
        .store
        .record_accepted_build(
            TEST_ORG,
            &name,
            Some("owned"),
            job,
            None,
            BuilderPinnedGrants::default(),
        )
        .await?;
    fixture
        .store
        .record_accepted_build(
            TEST_ORG,
            &name,
            Some("legacy"),
            job,
            None,
            BuilderPinnedGrants::default(),
        )
        .await?;

    assert!(matches!(
        conflict,
        Err(TemplateBuildJobsStoreError::OwnershipConflict)
    ));
    let rows: Vec<(String, Option<uuid::Uuid>)> =
        crate::test_support::build_jobs(&fixture.db.pool, &name)
            .await?
            .into_iter()
            .map(|row| (row.build_id, row.org_id))
            .collect();
    assert_eq!(
        rows,
        vec![
            ("legacy".into(), None),
            ("owned".into(), Some(TEST_ORG.as_uuid()))
        ]
    );
    Ok(())
}

#[rstest]
#[tokio::test]
async fn input_writes_reject_a_different_template_owner(
    #[future] store_fixture: TestDbResult<StoreFixture>,
) -> TestDbResult<()> {
    let fixture = store_fixture.await?;
    let name = template_name();
    insert_owned_template(&fixture.db.pool, &name).await?;
    let other = OrgId::from_uuid(uuid::Uuid::from_u128(2));

    let rejected = fixture
        .store
        .record_build_spec(other, &name, "foreign", BuildSpec::default())
        .await;
    fixture
        .store
        .record_build_spec(TEST_ORG, &name, "owner", BuildSpec::default())
        .await?;

    assert!(matches!(
        rejected,
        Err(TemplateBuildJobsStoreError::OwnershipConflict)
    ));
    let count = crate::test_support::build_jobs(&fixture.db.pool, &name)
        .await?
        .len();
    assert_eq!(count, 1);
    Ok(())
}

#[rstest]
#[case::owner(Some(1), 1, true)]
#[case::other_org(Some(1), 2, false)]
#[case::legacy(None, 1, true)]
#[case::legacy_other_org(None, 2, true)]
#[tokio::test]
async fn build_reads_enforce_known_owners_and_preserve_legacy_builds(
    #[future] store_fixture: TestDbResult<StoreFixture>,
    #[case] owner: Option<u128>,
    #[case] caller: u128,
    #[case] visible: bool,
) -> TestDbResult<()> {
    let fixture = store_fixture.await?;
    let name = template_name();
    let job = BuildRunId::new();
    match owner {
        Some(owner) => {
            let owner = OrgId::from_uuid(uuid::Uuid::from_u128(owner));
            fixture
                .store
                .record_build_spec(
                    owner,
                    &name,
                    "build",
                    BuildSpec {
                        cpu_count: Some(4),
                        ..Default::default()
                    },
                )
                .await?;
            fixture
                .store
                .record_accepted_build(
                    owner,
                    &name,
                    Some("build"),
                    job,
                    None,
                    BuilderPinnedGrants::default(),
                )
                .await?;
        }
        // A build an older release recorded before jobs carried an owner.
        None => {
            sqlx::query(sql!(
                "INSERT INTO template_build_jobs (template_id, build_id, daemon_job_id, cpu_count)
                 VALUES ($1, 'build', $2, 4)"
            ))
            .bind(name.as_str())
            .bind(job.to_string())
            .execute(&fixture.db.pool)
            .await?;
        }
    }
    let caller = OrgId::from_uuid(uuid::Uuid::from_u128(caller));

    let read_job = fixture.store.lookup_build(caller, &name, "build").await?;
    let spec = fixture
        .store
        .lookup_build_spec(caller, &name, "build")
        .await?;

    assert_eq!(
        read_job.map(|row| row.daemon_job_id),
        visible.then_some(job)
    );
    assert_eq!(spec.map(|row| row.cpu_count), visible.then_some(Some(4)));
    Ok(())
}

#[rstest]
#[tokio::test]
async fn new_create_old_submit_new_poll_preserves_in_flight_build(
    #[future] store_fixture: TestDbResult<StoreFixture>,
) -> TestDbResult<()> {
    let fixture = store_fixture.await?;
    let name = template_name();
    let job = BuildRunId::new();
    fixture
        .store
        .record_build_spec(
            TEST_ORG,
            &name,
            "build",
            BuildSpec {
                cpu_count: Some(4),
                ..Default::default()
            },
        )
        .await?;
    let old_spec = fixture
        .store
        .lookup_build_spec(TEST_ORG, &name, "build")
        .await?
        .ok_or("the build's spec is recorded")?
        .cpu_count;

    // The submit of a release from before jobs carried an owner.
    sqlx::query(sql!(
        "INSERT INTO template_build_jobs (template_id, build_id, daemon_job_id)
         VALUES ($1, 'build', $2)
         ON CONFLICT (template_id, build_id) DO UPDATE
         SET daemon_job_id = EXCLUDED.daemon_job_id"
    ))
    .bind(name.as_str())
    .bind(job.to_string())
    .execute(&fixture.db.pool)
    .await?;
    let read_job = fixture.store.lookup_build(TEST_ORG, &name, "build").await?;

    assert_eq!(old_spec, Some(4));
    assert_eq!(read_job.map(|row| row.daemon_job_id), Some(job));
    assert!(
        fixture
            .store
            .lookup_build(OrgId::from_uuid(uuid::Uuid::from_u128(2)), &name, "build")
            .await?
            .is_none()
    );
    Ok(())
}

#[rstest]
#[tokio::test]
async fn legacy_build_reads_respect_a_registered_template_owner(
    #[future] store_fixture: TestDbResult<StoreFixture>,
) -> TestDbResult<()> {
    let fixture = store_fixture.await?;
    let name = template_name();
    insert_owned_template(&fixture.db.pool, &name).await?;
    // A build an older release recorded before jobs carried an owner.
    sqlx::query(sql!(
        "INSERT INTO template_build_jobs (template_id, build_id, daemon_job_id) VALUES ($1, 'legacy', $2)"
    )).bind(name.as_str()).bind(BuildRunId::new().to_string()).execute(&fixture.db.pool).await?;
    let other = OrgId::from_uuid(uuid::Uuid::from_u128(2));

    let job = fixture.store.lookup_build(other, &name, "legacy").await?;
    let spec = fixture
        .store
        .lookup_build_spec(other, &name, "legacy")
        .await?;

    assert!(job.is_none());
    assert!(spec.is_none());
    assert!(
        fixture
            .store
            .lookup_build(TEST_ORG, &name, "legacy")
            .await?
            .is_some()
    );
    Ok(())
}

/// Each system build submission records a fresh grant of its own, grants past
/// ClusterApi's freshness window are swept on the way, and withdrawing one
/// submission's grant leaves the others alone.
#[rstest]
#[tokio::test]
async fn system_publication_grants_are_per_submission_and_swept_when_stale(
    #[future] store_fixture: TestDbResult<StoreFixture>,
) -> TestDbResult<()> {
    let fixture = store_fixture.await?;
    let pool = &fixture.db.pool;
    let seed = TemplateName::parse("seed").unwrap();
    // The database clock, read before the writes: the grants' ages are
    // database times.
    let clock: time::OffsetDateTime = sqlx::query_scalar(sql!("SELECT clock_timestamp()"))
        .fetch_one(pool)
        .await?;
    let stale = pplx_space_accounts::SystemPublicationGrantId::new();
    crate::publication_grants::insert_system(pool, stale, &seed).await?;
    // Backdated past the longest validity: only time passing ages a grant.
    sqlx::query(sql!(
        "UPDATE template_system_publication_grants
         SET granted_at = NOW() - INTERVAL '8 days'
         WHERE id = $1"
    ))
    .bind(stale.as_uuid())
    .execute(pool)
    .await?;

    let first = fixture.store.record_system_publication_grant(&seed).await?;
    let second = fixture.store.record_system_publication_grant(&seed).await?;
    let recent = clock - time::Duration::minutes(1);
    let grants: Vec<(uuid::Uuid, bool)> = crate::test_support::system_publication_grants(pool)
        .await?
        .into_iter()
        .filter(|grant| grant.template_name == "seed")
        .map(|grant| (grant.id, grant.granted_at > recent))
        .collect();
    assert_eq!(
        grants,
        vec![(first.as_uuid(), true), (second.as_uuid(), true)]
    );

    fixture.store.revoke_system_publication_grant(first).await?;
    let remaining: Vec<uuid::Uuid> = crate::test_support::system_publication_grants(pool)
        .await?
        .into_iter()
        .map(|grant| grant.id)
        .collect();
    assert_eq!(remaining, vec![second.as_uuid()]);
    Ok(())
}

/// Each organization build submission records a grant of its own for its
/// target and organization, stale grants are swept on the way, accepting one
/// build pins only that build's grant to its builder, and withdrawing one
/// submission's grant leaves the others alone.
#[rstest]
#[tokio::test]
async fn tenant_publication_grants_are_per_submission_and_pinned_to_their_builder(
    #[future] store_fixture: TestDbResult<StoreFixture>,
) -> TestDbResult<()> {
    let fixture = store_fixture.await?;
    let pool = &fixture.db.pool;
    let name = template_name();
    // `TEST_ORG` is the database's seeded org.
    let stale = pplx_space_accounts::TenantPublicationGrantId::new();
    crate::publication_grants::insert_tenant(pool, stale, &name, TEST_ORG).await?;
    // Backdated past the longest validity: only time passing ages a grant.
    sqlx::query(sql!(
        "UPDATE template_tenant_publication_grants
         SET granted_at = NOW() - INTERVAL '8 days'
         WHERE id = $1"
    ))
    .bind(stale.as_uuid())
    .execute(pool)
    .await?;

    let first = fixture
        .store
        .record_tenant_publication_grant(TEST_ORG, &name)
        .await?;
    let second = fixture
        .store
        .record_tenant_publication_grant(TEST_ORG, &name)
        .await?;
    let withdrawn = fixture
        .store
        .record_tenant_publication_grant(TEST_ORG, &name)
        .await?;
    fixture
        .store
        .revoke_tenant_publication_grant(withdrawn)
        .await?;
    fixture
        .store
        .record_accepted_build(
            TEST_ORG,
            &name,
            None,
            BuildRunId::new(),
            Some(fixture.builder_nodes[1]),
            BuilderPinnedGrants {
                base: None,
                tenant_publication: Some(second),
            },
        )
        .await?;
    let grants: Vec<(uuid::Uuid, String, uuid::Uuid, Option<uuid::Uuid>)> =
        crate::test_support::tenant_publication_grants(pool)
            .await?
            .into_iter()
            .map(|grant| {
                (
                    grant.id,
                    grant.template_name,
                    grant.org_id,
                    grant.builder_node_id,
                )
            })
            .collect();
    assert_eq!(
        grants,
        vec![
            (first.as_uuid(), name.to_string(), TEST_ORG.as_uuid(), None),
            (
                second.as_uuid(),
                name.to_string(),
                TEST_ORG.as_uuid(),
                Some(fixture.builder_nodes[1].as_uuid())
            ),
        ]
    );
    Ok(())
}
