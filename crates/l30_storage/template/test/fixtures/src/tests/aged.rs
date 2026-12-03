//! Each [`crate::aged`] scenario dates the row it names, read back through
//! the stores.

use pplx_space_accounts::{OrgId, SystemPublicationGrantId, TenantPublicationGrantId};
use pplx_space_accounts_store::organizations::{self, NewOrganization};
use pplx_space_db_test_fixtures::{SEED_ORG_ID, pg_test_db};
use pplx_space_public_api::{OperationId, OperationKind, OperationTargetType};
use pplx_space_public_operation_store::operations;
use pplx_space_template_model::TemplateName;
use pplx_space_template_store::test_support::{self, StoredBaseGrant};
use pplx_space_template_store::{build_base_grants, publication_grants, release_tags, templates};
use uuid::Uuid;

use super::*;
use crate::{DbTime, aged};

fn name(name: &str) -> TemplateName {
    TemplateName::parse(name).expect("a template name")
}

#[tokio::test(flavor = "current_thread")]
async fn release_registered_with_id_writes_its_id_owner_and_age() -> TestResult {
    let db = pg_test_db().await?;
    template(&db.pool, "seed", None).await?;
    template(&db.pool, "owned", Some(OrgId::from_uuid(SEED_ORG_ID))).await?;
    let (old, new) = (Uuid::now_v7(), Uuid::now_v7());

    aged::release_registered_with_id(&db.pool, old, "seed", &hash(1), None, DbTime::Ago(5 * DAY))
        .await?;
    aged::release_registered_with_id(
        &db.pool,
        new,
        "owned",
        &hash(2),
        Some(OrgId::from_uuid(SEED_ORG_ID)),
        DbTime::Ago(HOUR),
    )
    .await?;

    let (old_row, new_row) = (
        original(&db.pool, "seed", &hash(1)).await?,
        original(&db.pool, "owned", &hash(2)).await?,
    );
    assert_eq!((old_row.id, old_row.hash.as_str()), (old, hash(1).as_str()));
    assert_eq!(old_row.release_type, "fc");
    assert_eq!((old_row.org_id, old_row.environment), (None, None));
    assert_eq!(new_row.id, new);
    assert_eq!(new_row.org_id, Some(OrgId::from_uuid(SEED_ORG_ID)));
    assert_apart(old_row.created_at, new_row.created_at, 5 * DAY - HOUR);
    assert_apart(new_row.created_at, db_now(&db.pool).await?, HOUR);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn release_registered_returns_the_id_it_dates() -> TestResult {
    let db = pg_test_db().await?;
    template(&db.pool, "seed", None).await?;

    let id =
        aged::release_registered(&db.pool, "seed", &hash(1), None, DbTime::Ago(3 * DAY)).await?;

    let row = original(&db.pool, "seed", &hash(1)).await?;
    assert_eq!((row.id, row.org_id, row.environment), (id, None, None));
    assert_apart(row.created_at, db_now(&db.pool).await?, 3 * DAY);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn release_registered_an_hour_ago_moves_only_its_age() -> TestResult {
    let db = pg_test_db().await?;
    template(&db.pool, "seed", None).await?;
    let before = register(&db.pool, "seed", &hash(1), Some(&bound_execution())).await?;

    aged::release_registered_an_hour_ago(&db.pool, before.id).await?;
    assert_not_found(aged::release_registered_an_hour_ago(&db.pool, missing()).await);

    let after = original(&db.pool, "seed", &hash(1)).await?;
    assert_apart(after.created_at, before.created_at, HOUR);
    assert_eq!(
        RegisteredRelease {
            created_at: before.created_at,
            ..after
        },
        before
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn release_registered_in_order_records_its_id_and_execution() -> TestResult {
    let db = pg_test_db().await?;
    template(&db.pool, "seed", None).await?;
    let id = Uuid::now_v7();

    aged::release_registered_in_order(&db.pool, id, "seed", &hash(1), &bound_execution()).await?;

    let row = original(&db.pool, "seed", &hash(1)).await?;
    assert_eq!((row.id, row.org_id), (id, None));
    assert_eq!(
        row.environment.as_deref(),
        bound_execution()["environment"].as_str()
    );
    let mut tx = db.pool.begin().await?;
    let execution = registration::lock_execution_metadata(&mut *tx, id).await?;
    tx.rollback().await?;
    assert_eq!(execution, Some(bound_execution()));
    assert_apart(row.created_at, db_now(&db.pool).await?, Duration::ZERO);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn releases_registered_in_order_register_each_in_turn() -> TestResult {
    let db = pg_test_db().await?;
    for name in ["first", "second"] {
        template(&db.pool, name, None).await?;
    }
    let ids = [Uuid::now_v7(), Uuid::now_v7(), Uuid::now_v7()];
    let hashes = [hash(1), hash(2), hash(3)];

    aged::releases_registered_in_order(
        &db.pool,
        &ids,
        &["first", "second", "first"],
        &hashes,
        &bound_execution(),
    )
    .await?;
    assert_not_found(
        aged::releases_registered_in_order(&db.pool, &[], &[], &[], &bound_execution()).await,
    );

    let rows = [
        original(&db.pool, "first", &hashes[0]).await?,
        original(&db.pool, "second", &hashes[1]).await?,
        original(&db.pool, "first", &hashes[2]).await?,
    ];
    assert_eq!(rows.each_ref().map(|row| row.id), ids);
    for row in &rows {
        assert_eq!(
            row.environment.as_deref(),
            bound_execution()["environment"].as_str()
        );
    }
    // Each row's own clock time, in the order given. One statement can stamp
    // two rows in the same microsecond, so equal stamps are allowed; the ids
    // above carry the registration order.
    assert!(rows[0].created_at <= rows[1].created_at);
    assert!(rows[1].created_at <= rows[2].created_at);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn release_without_execution_metadata_clears_only_the_metadata() -> TestResult {
    let db = pg_test_db().await?;
    template(&db.pool, "legacy", None).await?;
    let before = register(&db.pool, "legacy", &hash(1), Some(&bound_execution())).await?;

    aged::release_without_execution_metadata(&db.pool, before.id).await?;
    assert_not_found(aged::release_without_execution_metadata(&db.pool, missing()).await);

    let mut tx = db.pool.begin().await?;
    let execution = registration::lock_execution_metadata(&mut *tx, before.id).await?;
    tx.rollback().await?;
    assert_eq!(execution, None);
    assert_eq!(
        original(&db.pool, "legacy", &hash(1)).await?,
        RegisteredRelease {
            environment: None,
            ..before
        }
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn tag_moved_points_the_tag_at_the_release_and_dates_the_move() -> TestResult {
    let db = pg_test_db().await?;
    template(&db.pool, "seed", None).await?;
    let first = register(&db.pool, "seed", &hash(1), None).await?.id;
    let second = register(&db.pool, "seed", &hash(2), None).await?.id;
    release_tags::upsert(&db.pool, first, "seed", "latest").await?;

    aged::tag_moved(&db.pool, "seed", "latest", second, DbTime::Ago(HOUR)).await?;
    assert_not_found(
        aged::tag_moved(&db.pool, "seed", "missing", second, DbTime::Ago(MINUTE)).await,
    );

    let tags = release_tags::list_for_releases(&db.pool, &[first, second]).await?;
    assert_eq!(
        tags.iter()
            .map(|tag| (tag.template_release_id, tag.tag.as_str()))
            .collect::<Vec<_>>(),
        vec![(second, "latest")]
    );
    let moved = test_support::tag_modified_at(&db.pool, "seed", "latest")
        .await?
        .ok_or("the tag exists")?;
    assert_apart(moved, db_now(&db.pool).await?, HOUR);
    Ok(())
}

/// Every base grant, by id.
async fn base_grants(pool: &PgPool) -> TestResult<Vec<StoredBaseGrant>> {
    let mut grants = test_support::base_grants(pool).await?;
    grants.sort_by_key(|grant| grant.id);
    Ok(grants)
}

/// Register the base templates the grants name.
async fn bases(pool: &PgPool) -> TestResult {
    for base in ["base", "other-base"] {
        template(pool, base, None).await?;
    }
    Ok(())
}

/// Record a fresh grant of `base` for `template`'s build by the seed org.
async fn base_grant(pool: &PgPool, template: &str, base: &str) -> TestResult<Uuid> {
    let id = Uuid::now_v7();
    build_base_grants::insert(
        pool,
        id,
        &name(template),
        &name(base),
        OrgId::from_uuid(SEED_ORG_ID),
    )
    .await?;
    Ok(id)
}

#[tokio::test(flavor = "current_thread")]
async fn stale_base_grant_and_template_grants_aged_date_each_grant_it_matches() -> TestResult {
    let db = pg_test_db().await?;
    bases(&db.pool).await?;
    let stale = base_grant(&db.pool, "stale-child", "base").await?;
    let child = [
        base_grant(&db.pool, "child", "base").await?,
        base_grant(&db.pool, "child", "base").await?,
    ];
    let other = base_grant(&db.pool, "other-child", "base").await?;

    aged::stale_base_grant_and_template_grants_aged(&db.pool, stale, "child").await?;
    assert_not_found(
        aged::stale_base_grant_and_template_grants_aged(&db.pool, missing(), "nothing").await,
    );

    let now = db_now(&db.pool).await?;
    for grant in base_grants(&db.pool).await? {
        let age = if grant.id == stale {
            8 * DAY
        } else if child.contains(&grant.id) {
            2 * HOUR
        } else {
            assert_eq!(grant.id, other);
            Duration::ZERO
        };
        assert_apart(grant.granted_at, now, age);
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn every_base_grant_granted_eight_days_ago_dates_them_all() -> TestResult {
    let db = pg_test_db().await?;
    bases(&db.pool).await?;
    assert_not_found(aged::every_base_grant_granted_eight_days_ago(&db.pool).await);
    base_grant(&db.pool, "child", "base").await?;
    base_grant(&db.pool, "other-child", "other-base").await?;

    aged::every_base_grant_granted_eight_days_ago(&db.pool).await?;

    let now = db_now(&db.pool).await?;
    let grants = base_grants(&db.pool).await?;
    assert_eq!(grants.len(), 2);
    for grant in grants {
        assert_apart(grant.granted_at, now, 8 * DAY);
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn base_grants_of_template_granted_eight_days_ago_date_only_that_templates() -> TestResult {
    let db = pg_test_db().await?;
    bases(&db.pool).await?;
    let child = base_grant(&db.pool, "child", "base").await?;
    let other = base_grant(&db.pool, "other-child", "base").await?;

    aged::base_grants_of_template_granted_eight_days_ago(&db.pool, "child").await?;
    assert_not_found(
        aged::base_grants_of_template_granted_eight_days_ago(&db.pool, "nothing").await,
    );

    let now = db_now(&db.pool).await?;
    for grant in base_grants(&db.pool).await? {
        let age = if grant.id == child {
            8 * DAY
        } else {
            Duration::ZERO
        };
        assert!(grant.id == child || grant.id == other);
        assert_apart(grant.granted_at, now, age);
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn base_grant_issued_two_hours_ago_records_the_grant() -> TestResult {
    let db = pg_test_db().await?;
    bases(&db.pool).await?;
    let id = Uuid::now_v7();

    aged::base_grant_issued_two_hours_ago(
        &db.pool,
        id,
        "child",
        "base",
        OrgId::from_uuid(SEED_ORG_ID),
    )
    .await?;

    let [grant] = <[StoredBaseGrant; 1]>::try_from(base_grants(&db.pool).await?)
        .map_err(|grants| format!("expected one grant, got {grants:?}"))?;
    assert_eq!(
        (
            grant.id,
            grant.template_id.as_str(),
            grant.base_template_name.as_str(),
            grant.org_id,
            grant.builder_node_id
        ),
        (id, "child", "base", SEED_ORG_ID, None)
    );
    assert_apart(grant.granted_at, db_now(&db.pool).await?, 2 * HOUR);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn system_publication_grant_issued_eight_days_ago_records_the_grant() -> TestResult {
    let db = pg_test_db().await?;
    let id = Uuid::now_v7();

    aged::system_publication_grant_issued_eight_days_ago(&db.pool, id, "code-runtime").await?;

    let grants = test_support::system_publication_grants(&db.pool).await?;
    assert_eq!(grants.len(), 1, "{grants:?}");
    assert_eq!(
        (grants[0].id, grants[0].template_name.as_str()),
        (id, "code-runtime")
    );
    assert_apart(grants[0].granted_at, db_now(&db.pool).await?, 8 * DAY);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn system_publication_grant_granted_eight_days_ago_dates_only_that_grant() -> TestResult {
    let db = pg_test_db().await?;
    let (stale, fresh) = (
        SystemPublicationGrantId::new(),
        SystemPublicationGrantId::new(),
    );
    for grant in [stale, fresh] {
        publication_grants::insert_system(&db.pool, grant, &name("seed")).await?;
    }

    aged::system_publication_grant_granted_eight_days_ago(&db.pool, stale.as_uuid()).await?;
    assert_not_found(
        aged::system_publication_grant_granted_eight_days_ago(&db.pool, missing()).await,
    );

    let now = db_now(&db.pool).await?;
    for grant in test_support::system_publication_grants(&db.pool).await? {
        let age = if grant.id == stale.as_uuid() {
            8 * DAY
        } else {
            Duration::ZERO
        };
        assert_apart(grant.granted_at, now, age);
    }
    Ok(())
}

/// The ids of every tenant publication grant once the expired ones are
/// swept, which removes those granted more than seven days ago.
async fn unexpired_tenant_grants(pool: &PgPool) -> TestResult<Vec<Uuid>> {
    publication_grants::delete_expired_tenant(pool).await?;
    Ok(test_support::tenant_publication_grants(pool)
        .await?
        .into_iter()
        .map(|grant| grant.id)
        .collect())
}

#[tokio::test(flavor = "current_thread")]
async fn tenant_publication_grant_granted_eight_days_ago_expires_only_that_grant() -> TestResult {
    let db = pg_test_db().await?;
    let (stale, fresh) = (
        TenantPublicationGrantId::new(),
        TenantPublicationGrantId::new(),
    );
    for grant in [stale, fresh] {
        publication_grants::insert_tenant(
            &db.pool,
            grant,
            &name("tenant-output"),
            OrgId::from_uuid(SEED_ORG_ID),
        )
        .await?;
    }

    aged::tenant_publication_grant_granted_eight_days_ago(&db.pool, stale.as_uuid()).await?;
    assert_not_found(
        aged::tenant_publication_grant_granted_eight_days_ago(&db.pool, missing()).await,
    );

    assert_eq!(
        unexpired_tenant_grants(&db.pool).await?,
        vec![fresh.as_uuid()]
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn tenant_publication_grant_issued_records_the_grant_at_its_age() -> TestResult {
    let db = pg_test_db().await?;
    let builder = pplx_space_accounts::NodeId::new();
    pplx_space_db_test_fixtures::insert_ready_worker_node(&db.pool, builder).await?;
    let (stale, fresh) = (Uuid::now_v7(), Uuid::now_v7());
    let org = OrgId::from_uuid(SEED_ORG_ID);

    aged::tenant_publication_grant_issued(
        &db.pool,
        stale,
        "tenant-output",
        org,
        Some(builder),
        DbTime::Ago(8 * DAY),
    )
    .await?;
    aged::tenant_publication_grant_issued(
        &db.pool,
        fresh,
        "tenant-output",
        org,
        None,
        DbTime::Ago(6 * DAY),
    )
    .await?;

    let grants = test_support::tenant_publication_grants(&db.pool).await?;
    assert_eq!(
        grants
            .iter()
            .map(|grant| (
                grant.id,
                grant.template_name.as_str(),
                grant.org_id,
                grant.builder_node_id
            ))
            .collect::<Vec<_>>(),
        vec![
            (stale, "tenant-output", SEED_ORG_ID, Some(builder.as_uuid())),
            (fresh, "tenant-output", SEED_ORG_ID, None),
        ]
    );
    // Eight days is past the seven-day sweep, six isn't.
    assert_eq!(unexpired_tenant_grants(&db.pool).await?, vec![fresh]);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn template_delete_requested_eight_days_ago_dates_the_request() -> TestResult {
    let db = pg_test_db().await?;
    let org = OrgId::new();
    organizations::create_organization(
        &db.pool,
        NewOrganization {
            id: org,
            name: "Template Fixture Org".to_owned(),
            slug: format!("template-fixture-{org}"),
            parent_id: None,
            theme_primary: None,
            theme_secondary: None,
            logo_url: None,
        },
    )
    .await?;
    template(&db.pool, "owned", Some(org)).await?;
    // Deleting, as every delete request leaves a template, under the
    // operation that requests it.
    let operation = OperationId::new();
    operations::insert(
        &db.pool,
        operations::NewOperation {
            operation_id: operation,
            org_id: org,
            actor_user_id: None,
            api_product: "admin",
            kind: OperationKind::DeleteTemplate,
            target_type: Some(&OperationTargetType::Template),
            target_id: Some("owned"),
            payload_json: serde_json::json!({ "template": "owned" }),
            gc_after_days: 7,
            traceparent: None,
        },
    )
    .await?;
    templates::mark_deleting(&db.pool, &name("owned"), None, operation.as_uuid()).await?;

    aged::template_delete_requested_eight_days_ago(&db.pool, "owned").await?;
    assert_not_found(aged::template_delete_requested_eight_days_ago(&db.pool, "missing").await);

    let summary = templates::org_templates(&db.pool, org, Duration::ZERO).await?;
    let requested = summary.retained_until.ok_or("the org owns a template")?;
    assert_apart(requested, db_now(&db.pool).await?, 8 * DAY);
    Ok(())
}
