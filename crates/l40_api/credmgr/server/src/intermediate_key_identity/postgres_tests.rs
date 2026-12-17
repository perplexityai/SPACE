use std::collections::BTreeMap;

use pplx_space_accounts::UserId;
use pplx_space_sandbox_model::SandboxId;

use pplx_space_accounts_store::organizations::{
    FederatedOrganization, NewOrganization, create_organization, upsert_federated_organization,
};
use pplx_space_accounts_store::users::{FederatedUser, upsert_federated_user};
use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
use pplx_space_db_test_fixtures::try_pg_test_db;
use pplx_space_execution_spec::DiskIoLimits;
use pplx_space_federated_grant_store::{
    FederatedGrantOwnerRef, FederatedServiceGrantRef, upsert_sandbox_federated_service_grant,
};
use pplx_space_node_model::NODE_MANAGED_BY_SPACE;
use pplx_space_sandbox_store::{SandboxCreate, SandboxMetadata, insert_unplaced};
use pplx_space_sql_locator::sql;
use time::OffsetDateTime;
use uuid::Uuid;

use super::*;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

const ISSUER: &str = "https://identity.example";
const TEST_GRANT_AUDIENCE: &str = "test-provider";

async fn seed_local_org(pool: &sqlx::PgPool) -> TestResult<OrgId> {
    let org = OrgId::new();
    create_organization(
        pool,
        NewOrganization {
            id: org,
            name: org.as_uuid().to_string(),
            slug: org.as_uuid().to_string(),
            parent_id: None,
            theme_primary: None,
            theme_secondary: None,
            logo_url: None,
        },
    )
    .await?;
    Ok(org)
}

async fn seed_federated_org(pool: &sqlx::PgPool, upstream_org_id: &str) -> TestResult<OrgId> {
    let org = OrgId::new();
    let name = org.as_uuid().to_string();
    Ok(upsert_federated_organization(
        pool,
        FederatedOrganization {
            proposed_id: org,
            name: &name,
            slug: &name,
            upstream_issuer: ISSUER,
            upstream_org_id,
        },
    )
    .await?)
}

/// A federated sandbox with its owner, returning the sandbox id.
async fn seed_sandbox(
    pool: &sqlx::PgPool,
    org: OrgId,
    upstream_subject_id: &str,
) -> TestResult<SandboxId> {
    let user_id = UserId::new();
    let email = format!("{user_id}@space.invalid");
    let user = upsert_federated_user(
        pool,
        FederatedUser {
            proposed_id: user_id,
            proposed_email: &email,
            display_name: &email,
            org_id: org,
            upstream_issuer: ISSUER,
            upstream_subject_id,
        },
    )
    .await?;

    let sandbox_id = SandboxId::new();
    let env = BTreeMap::new();
    let metadata = SandboxMetadata::new();
    let auto_lifecycle = AutoLifecyclePolicy::default();
    insert_unplaced(
        pool,
        &SandboxCreate {
            id: sandbox_id,
            name: None,
            user_id: user.id,
            org_id: org,
            managed_by: NODE_MANAGED_BY_SPACE,
            template: "federated-sandbox-template",
            content_hash: "federated-sandbox-content",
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
        },
        false,
        None,
        0,
    )
    .await?;
    Ok(sandbox_id)
}

/// Store `blob` as `sandbox_id`'s owner grant for `audience`, as the grant
/// producer does, expiring at `expires_at`. `upstream_org_id` is the upstream
/// id of the sandbox's federated organization, and `upstream_subject_id` the
/// owner [`seed_sandbox`] gave the sandbox.
/// It writes nothing, and still returns `Ok`, when the stored grant for
/// `audience` is live and not superseded: this helper sends no issue time,
/// so a renewal that expires no later than the stored grant is skipped.
async fn store_grant(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    upstream_org_id: &str,
    upstream_subject_id: &str,
    audience: &str,
    blob: &[u8],
    expires_at: OffsetDateTime,
) -> TestResult {
    upsert_sandbox_federated_service_grant(
        &Db::from(pool.clone()),
        sandbox_id,
        FederatedGrantOwnerRef {
            issuer: ISSUER,
            org_id: upstream_org_id,
            subject_id: upstream_subject_id,
        },
        FederatedServiceGrantRef {
            bytes: blob,
            expires_at,
            issued_at: None,
        },
        audience,
        FEDERATED_OWNER_GRANT_PURPOSE,
    )
    .await?;
    Ok(())
}

/// A live owner grant for the test audience, expiring `expires_in_secs` from
/// now.
async fn seed_grant(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    upstream_org_id: &str,
    upstream_subject_id: &str,
    blob: &[u8],
    expires_in_secs: i64,
) -> TestResult {
    store_grant(
        pool,
        sandbox_id,
        upstream_org_id,
        upstream_subject_id,
        TEST_GRANT_AUDIENCE,
        blob,
        OffsetDateTime::now_utc() + time::Duration::seconds(expires_in_secs),
    )
    .await
}

/// `expires_in_secs` is relative to now, and negative: a lapsed grant, which
/// the grant producer never stores. The table's `grant_expires_at > updated_at`
/// check permits it only because `updated_at` is set here too.
async fn seed_lapsed_grant(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    blob: &[u8],
    expires_in_secs: i64,
) -> TestResult {
    sqlx::query(sql!(
        "INSERT INTO sandbox_federated_service_grants \
             (sandbox_id, grant_audience, grant_purpose, grant_blob, grant_expires_at, updated_at) \
         VALUES ($1, $2, $3, $4, now() + make_interval(secs => $5::double precision), \
                 now() + make_interval(secs => $5::double precision) - interval '1 second')"
    ))
    .bind(sandbox_id)
    .bind(TEST_GRANT_AUDIENCE)
    .bind(FEDERATED_OWNER_GRANT_PURPOSE)
    .bind(blob)
    .bind(expires_in_secs as f64)
    .execute(pool)
    .await?;
    Ok(())
}

/// A local org has no upstream id, and the branch key it already owns is scoped
/// by this uuid — sending anything else would strand it.
#[tokio::test]
async fn local_org_claims_the_space_uuid_and_no_grant() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let org = seed_local_org(&db.pool).await?;

    let lookup = PgIntermediateKeyIdentityLookup::new(
        Db::from(db.pool.clone()),
        FederatedGrantAudience::parse(TEST_GRANT_AUDIENCE)?,
    );
    let identity = lookup.identity(org).await?;

    assert_eq!(identity.wire_org_id, org.as_uuid().to_string());
    assert_eq!(identity.grant, None);

    let identity = lookup.identity_for_sandbox(org, SandboxId::new()).await?;
    assert_eq!(identity.wire_org_id, org.as_uuid().to_string());
    assert_eq!(identity.grant, None);
    Ok(())
}

/// The upstream id travels, not SPACE's own: the credential provider derives the key
/// scope from it and the grant is sealed for it.
#[tokio::test]
async fn federated_org_claims_the_upstream_id() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let upstream = Uuid::now_v7().to_string();
    let org = seed_federated_org(&db.pool, &upstream).await?;

    let identity = PgIntermediateKeyIdentityLookup::new(
        Db::from(db.pool.clone()),
        FederatedGrantAudience::parse(TEST_GRANT_AUDIENCE)?,
    )
    .identity(org)
    .await?;

    assert_eq!(identity.wire_org_id, upstream);
    assert_ne!(identity.wire_org_id, org.as_uuid().to_string());
    assert_eq!(identity.grant, None, "no sandbox, so no grant to present");
    Ok(())
}

/// Two live grants: the later expiry wins, so a renewed grant is preferred over
/// one about to lapse mid-flight.
#[tokio::test]
async fn presents_the_freshest_live_grant_with_its_user() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let upstream = Uuid::now_v7().to_string();
    let org = seed_federated_org(&db.pool, &upstream).await?;
    let soon = seed_sandbox(&db.pool, org, "user-soon").await?;
    let later = seed_sandbox(&db.pool, org, "user-later").await?;
    seed_grant(
        &db.pool,
        soon,
        &upstream,
        "user-soon",
        b"about-to-lapse",
        120,
    )
    .await?;
    seed_grant(&db.pool, later, &upstream, "user-later", b"renewed", 3600).await?;
    // Pin a fractional expiry so this test proves both the epoch conversion
    // and the ceil policy used to agree with `grant_expires_at > now()`.
    const FIXED_EXPIRY_SECOND: i64 = 2_000_000_000;
    store_grant(
        &db.pool,
        later,
        &upstream,
        "user-later",
        TEST_GRANT_AUDIENCE,
        b"renewed",
        OffsetDateTime::from_unix_timestamp(FIXED_EXPIRY_SECOND)?
            + time::Duration::milliseconds(400),
    )
    .await?;

    let identity = PgIntermediateKeyIdentityLookup::new(
        Db::from(db.pool.clone()),
        FederatedGrantAudience::parse(TEST_GRANT_AUDIENCE)?,
    )
    .identity(org)
    .await?;

    assert_eq!(identity.wire_org_id, upstream);
    let presented = identity.grant.expect("the freshest live grant");
    assert_eq!(presented.user_id, "user-later");
    assert_eq!(presented.grant, "renewed");
    assert_eq!(
        presented.expires_at,
        jiff::Timestamp::from_second(FIXED_EXPIRY_SECOND + 1)?
    );
    Ok(())
}

/// A lapsed grant is not presented. The provider would refuse it, and sending
/// it would spend the call to learn what the expiry already says.
#[tokio::test]
async fn skips_expired_grants_but_still_claims_the_upstream_id() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let upstream = Uuid::now_v7().to_string();
    let org = seed_federated_org(&db.pool, &upstream).await?;
    let sandbox = seed_sandbox(&db.pool, org, "user-lapsed").await?;
    seed_lapsed_grant(&db.pool, sandbox, b"lapsed", -60).await?;

    let identity = PgIntermediateKeyIdentityLookup::new(
        Db::from(db.pool.clone()),
        FederatedGrantAudience::parse(TEST_GRANT_AUDIENCE)?,
    )
    .identity(org)
    .await?;

    assert_eq!(identity.wire_org_id, upstream);
    assert_eq!(identity.grant, None);
    Ok(())
}

/// Another org's live grant is not borrowed: the grant names an org and the
/// provider checks it against the one on the request.
#[tokio::test]
async fn does_not_present_another_orgs_grant() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let mine = seed_federated_org(&db.pool, &Uuid::now_v7().to_string()).await?;
    let their_upstream = Uuid::now_v7().to_string();
    let theirs = seed_federated_org(&db.pool, &their_upstream).await?;
    let their_sandbox = seed_sandbox(&db.pool, theirs, "their-user").await?;
    seed_grant(
        &db.pool,
        their_sandbox,
        &their_upstream,
        "their-user",
        b"theirs",
        3600,
    )
    .await?;

    let identity = PgIntermediateKeyIdentityLookup::new(
        Db::from(db.pool.clone()),
        FederatedGrantAudience::parse(TEST_GRANT_AUDIENCE)?,
    )
    .identity(mine)
    .await?;

    assert_eq!(identity.grant, None);
    Ok(())
}

/// A grant written under a different audience or purpose belongs to another consumer;
/// picking it up would present the credential provider a grant sealed for someone
/// else's use.
#[tokio::test]
async fn ignores_grants_for_another_audience_or_purpose() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let upstream = Uuid::now_v7().to_string();
    let org = seed_federated_org(&db.pool, &upstream).await?;
    let sandbox = seed_sandbox(&db.pool, org, "user-1").await?;
    store_grant(
        &db.pool,
        sandbox,
        &upstream,
        "user-1",
        "somewhere-else",
        b"other",
        OffsetDateTime::now_utc() + time::Duration::hours(1),
    )
    .await?;

    let identity = PgIntermediateKeyIdentityLookup::new(
        Db::from(db.pool.clone()),
        FederatedGrantAudience::parse(TEST_GRANT_AUDIENCE)?,
    )
    .identity(org)
    .await?;

    assert_eq!(identity.grant, None);
    Ok(())
}

/// An org row that is not there at all is the provider's failure to report, not
/// this lookup's: claim the uuid and let the RPC answer.
#[tokio::test]
async fn unknown_org_claims_the_space_uuid() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let org = OrgId::new();

    let identity = PgIntermediateKeyIdentityLookup::new(
        Db::from(db.pool.clone()),
        FederatedGrantAudience::parse(TEST_GRANT_AUDIENCE)?,
    )
    .identity(org)
    .await?;

    assert_eq!(identity.wire_org_id, org.as_uuid().to_string());
    assert_eq!(identity.grant, None);
    Ok(())
}

#[tokio::test]
async fn sandbox_lookup_prefers_its_own_grant_over_a_fresher_siblings() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let upstream = Uuid::now_v7().to_string();
    let org = seed_federated_org(&db.pool, &upstream).await?;
    let own = seed_sandbox(&db.pool, org, "own-user").await?;
    let sibling = seed_sandbox(&db.pool, org, "sibling-user").await?;
    seed_grant(&db.pool, own, &upstream, "own-user", b"own-grant", 120).await?;
    seed_grant(
        &db.pool,
        sibling,
        &upstream,
        "sibling-user",
        b"sibling-fresher",
        3600,
    )
    .await?;

    let identity = PgIntermediateKeyIdentityLookup::new(
        Db::from(db.pool.clone()),
        FederatedGrantAudience::parse(TEST_GRANT_AUDIENCE)?,
    )
    .identity_for_sandbox(org, own)
    .await?;

    assert_eq!(identity.wire_org_id, upstream);
    let grant = identity.grant.expect("requesting sandbox's grant");
    assert_eq!(grant.user_id, "own-user");
    assert_eq!(grant.grant, "own-grant");
    Ok(())
}

#[tokio::test]
async fn sandbox_lookup_falls_back_when_its_own_grant_lapsed() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let upstream = Uuid::now_v7().to_string();
    let org = seed_federated_org(&db.pool, &upstream).await?;
    let own = seed_sandbox(&db.pool, org, "own-user").await?;
    let sibling = seed_sandbox(&db.pool, org, "sibling-user").await?;
    seed_lapsed_grant(&db.pool, own, b"own-lapsed", -60).await?;
    seed_grant(
        &db.pool,
        sibling,
        &upstream,
        "sibling-user",
        b"sibling-live",
        3600,
    )
    .await?;

    let identity = PgIntermediateKeyIdentityLookup::new(
        Db::from(db.pool.clone()),
        FederatedGrantAudience::parse(TEST_GRANT_AUDIENCE)?,
    )
    .identity_for_sandbox(org, own)
    .await?;

    let grant = identity.grant.expect("org fallback grant");
    assert_eq!(grant.user_id, "sibling-user");
    assert_eq!(grant.grant, "sibling-live");
    Ok(())
}

#[tokio::test]
async fn sandbox_lookup_with_no_live_grant_presents_none() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let upstream = Uuid::now_v7().to_string();
    let org = seed_federated_org(&db.pool, &upstream).await?;
    let sandbox = seed_sandbox(&db.pool, org, "own-user").await?;
    seed_lapsed_grant(&db.pool, sandbox, b"own-lapsed", -60).await?;

    let identity = PgIntermediateKeyIdentityLookup::new(
        Db::from(db.pool.clone()),
        FederatedGrantAudience::parse(TEST_GRANT_AUDIENCE)?,
    )
    .identity_for_sandbox(org, sandbox)
    .await?;

    assert_eq!(identity.wire_org_id, upstream);
    assert_eq!(identity.grant, None);
    Ok(())
}
