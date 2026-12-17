use pplx_space_accounts::{OrgId, UserId};
use pplx_space_sandbox_model::SandboxId;
use sqlx::PgPool;

use pplx_space_accounts::{UpstreamIssuer, UpstreamOrgId, UpstreamSubjectId};
use pplx_space_accounts_store::{
    self as accounts_store, FederatedOrganization, FederatedUser, NewOrganization, NewUser,
    UserRole,
};
use pplx_space_db_test_fixtures::{
    SEED_ORG_ID as LOCAL_ORG_ID, SEED_USER_ID as LOCAL_USER_ID, TestDb, pg_test_db,
};

use super::*;
use crate::controllers::sandbox::list_page::TEST_SANDBOX_LIST_PAGE_BYTES;

use pplx_space_test_env::TestResult;

const UPSTREAM_ORG_ID: &str = "example-org-not-a-space-uuid";
const UPSTREAM_SUBJECT_ID: &str = "123";

struct ScopeFixture {
    controller: SandboxController,
    db: TestDb,
}

async fn scope_fixture() -> TestResult<ScopeFixture> {
    let db = pg_test_db().await?;
    let controller = SandboxController::new(Substrate::from_env(&db.pool.clone().into()).await?);
    Ok(ScopeFixture { controller, db })
}

/// A seeded row's owner.
#[derive(Clone, Copy)]
struct Owner {
    user_id: UserId,
    org_id: OrgId,
}

fn local_owner() -> Owner {
    Owner {
        user_id: UserId::from_uuid(LOCAL_USER_ID),
        org_id: OrgId::from_uuid(LOCAL_ORG_ID),
    }
}

/// What a seeded row holds beyond its owner: its env and metadata, and the
/// lifecycle it reaches on [`Listed::on_node`].
#[derive(Default)]
struct Listed {
    env: std::collections::BTreeMap<String, String>,
    metadata: pplx_space_sandbox_store::SandboxMetadata,
    /// `None` for an unplaced `creating` row as a create inserts it.
    on_node: Option<(pplx_space_accounts::NodeId, &'static str)>,
}

/// Insert a sandbox of `owner` holding `listed`'s env and metadata, which the
/// store takes at any size, as rows ECW created without size limits hold.
/// On a node it is adopted from a warm pool (`paused`) and then moved to the
/// named lifecycle: `started` by a resume, `suspended` by a suspend, or the
/// `deleted` tombstone by a complete census of the node that omits it.
async fn insert_owned_sandbox(
    pool: &PgPool,
    owner: Owner,
    listed: &Listed,
) -> TestResult<SandboxId> {
    insert_owned_sandbox_as(pool, SandboxId::new(), owner, listed).await
}

/// [`insert_owned_sandbox`] under `sandbox_id`, minted earlier, as a create
/// does whose accepted operation published its sandbox's id before the row
/// was inserted.
async fn insert_owned_sandbox_as(
    pool: &PgPool,
    sandbox_id: SandboxId,
    owner: Owner,
    listed: &Listed,
) -> TestResult<SandboxId> {
    use pplx_space_sandbox_store::action_stamp::{ActionStamp, stamp_action_lifecycle};
    let create = pplx_space_sandbox_store::SandboxCreate {
        id: sandbox_id,
        name: None,
        user_id: owner.user_id,
        org_id: owner.org_id,
        managed_by: "space",
        template: "seed",
        content_hash: "hash-seed",
        vcpu: None,
        memory_mib: None,
        disk_mib: None,
        disk_io_limits: pplx_space_execution_spec::DiskIoLimits::default(),
        env: &listed.env,
        metadata: &listed.metadata,
        auto_lifecycle: &pplx_space_auto_lifecycle::AutoLifecyclePolicy::disabled(),
        network_policy_override_json: None,
        egress_profiles: &[],
        activating_client_id: None,
        tenant_id: Default::default(),
    };
    let Some((node_id, lifecycle)) = listed.on_node else {
        pplx_space_sandbox_store::insert_unplaced(pool, &create, false, None, 0).await?;
        return Ok(sandbox_id);
    };
    pplx_space_sandbox_store::insert_pooled(&mut *pool.acquire().await?, &create, Some(node_id))
        .await?;
    let moved = match lifecycle {
        "paused" => true,
        "started" => stamp_action_lifecycle(pool, sandbox_id, ActionStamp::Resume).await?,
        "suspended" => stamp_action_lifecycle(pool, sandbox_id, ActionStamp::Suspend).await?,
        "deleted" => {
            pplx_space_sandbox_store::ingest::prune_census_absent_sandboxes(
                &mut *pool.acquire().await?,
                node_id,
                &[sandbox_id],
                pplx_space_state_reconciliation::FACET_NETWORK_POLICY,
            )
            .await?;
            pplx_space_sandbox_store::get(pool, sandbox_id)
                .await?
                .is_some_and(|record| record.lifecycle == "deleted")
        }
        other => return Err(format!("no seed reaches {other}").into()),
    };
    if !moved {
        return Err(format!("the seeded row moves to {lifecycle}").into());
    }
    Ok(sandbox_id)
}

async fn insert_local_sandbox(pool: &PgPool) -> TestResult<SandboxId> {
    insert_owned_sandbox(pool, local_owner(), &Listed::default()).await
}

/// The federated subject `subject_id`'s local owner rows.
async fn federated_owner(pool: &PgPool, subject_id: &str) -> TestResult<Owner> {
    let proposed_org_id = OrgId::new();
    let org_id = accounts_store::organizations::upsert_federated_organization(
        pool,
        FederatedOrganization {
            proposed_id: proposed_org_id,
            name: &format!("Federated Org {UPSTREAM_ORG_ID}"),
            slug: &format!("federated-{proposed_org_id}"),
            upstream_issuer: "example-issuer",
            upstream_org_id: UPSTREAM_ORG_ID,
        },
    )
    .await?;
    let proposed_user_id = UserId::new();
    let user_id = accounts_store::users::upsert_federated_user(
        pool,
        FederatedUser {
            proposed_id: proposed_user_id,
            proposed_email: &format!("federated-{proposed_user_id}@space.invalid"),
            display_name: &format!("Federated User {subject_id}"),
            org_id,
            upstream_issuer: "example-issuer",
            upstream_subject_id: subject_id,
        },
    )
    .await?
    .id;
    Ok(Owner { user_id, org_id })
}

async fn insert_federated_sandbox(pool: &PgPool, subject_id: &str) -> TestResult<SandboxId> {
    let owner = federated_owner(pool, subject_id).await?;
    insert_owned_sandbox(pool, owner, &Listed::default()).await
}

fn local_scope() -> SandboxAccessScope {
    SandboxAccessScope::LocalOrg {
        org_id: OrgId::from_uuid(LOCAL_ORG_ID),
    }
}

/// Federated principal whose API key belongs to the seed org.
fn federated_scope(subject_id: &str) -> SandboxAccessScope {
    SandboxAccessScope::FederatedSubject {
        owner: FederatedOwner {
            issuer: UpstreamIssuer::parse("example-issuer").unwrap(),
            org_id: UpstreamOrgId::parse(UPSTREAM_ORG_ID).unwrap(),
            subject_id: UpstreamSubjectId::parse(subject_id).unwrap(),
        },
        legacy_org_id: OrgId::from_uuid(LOCAL_ORG_ID),
    }
}

async fn insert_local_sandbox_in_other_org(pool: &PgPool) -> TestResult<SandboxId> {
    let org_id = OrgId::new();
    accounts_store::organizations::create_organization(
        pool,
        NewOrganization {
            id: org_id,
            name: format!("Other Org {org_id}"),
            slug: format!("other-{org_id}"),
            parent_id: None,
            theme_primary: None,
            theme_secondary: None,
            logo_url: None,
        },
    )
    .await?;
    let user_id = UserId::new();
    accounts_store::users::create_user(
        pool,
        NewUser {
            id: user_id,
            email: format!("other-{user_id}@space.invalid"),
            password_hash: "other-user-no-password".to_owned(),
            display_name: "Other User".to_owned(),
            org_id,
            role: UserRole::Member,
        },
    )
    .await?;
    insert_owned_sandbox(pool, Owner { user_id, org_id }, &Listed::default()).await
}

#[tokio::test]
async fn scoped_sandbox_resolves_owner_rows_and_key_org_legacy_rows() -> TestResult {
    let fixture = scope_fixture().await?;
    let local_id = insert_local_sandbox(&fixture.db.pool).await?;
    let other_org_local_id = insert_local_sandbox_in_other_org(&fixture.db.pool).await?;
    let federated_id = insert_federated_sandbox(&fixture.db.pool, UPSTREAM_SUBJECT_ID).await?;

    let local = &local_scope();
    let federated = &federated_scope(UPSTREAM_SUBJECT_ID);
    let other_subject = &federated_scope("456");

    // Local org sees only its local row.
    assert!(
        fixture
            .controller
            .scoped_sandbox(&Db::from(fixture.db.pool.clone()), local, local_id)
            .await?
            .is_some()
    );
    assert!(
        fixture
            .controller
            .scoped_sandbox(&Db::from(fixture.db.pool.clone()), local, federated_id)
            .await?
            .is_none()
    );
    // The owning federated subject sees its row; other subjects do not.
    assert!(
        fixture
            .controller
            .scoped_sandbox(&Db::from(fixture.db.pool.clone()), federated, federated_id)
            .await?
            .is_some()
    );
    assert!(
        fixture
            .controller
            .scoped_sandbox(
                &Db::from(fixture.db.pool.clone()),
                other_subject,
                federated_id
            )
            .await?
            .is_none()
    );
    // Federated subjects reach the key org's legacy local rows, not other orgs'.
    assert!(
        fixture
            .controller
            .scoped_sandbox(&Db::from(fixture.db.pool.clone()), federated, local_id)
            .await?
            .is_some()
    );
    assert!(
        fixture
            .controller
            .scoped_sandbox(
                &Db::from(fixture.db.pool.clone()),
                federated,
                other_org_local_id
            )
            .await?
            .is_none()
    );
    Ok(())
}

#[tokio::test]
async fn scoped_sandbox_page_filters_by_owner() -> TestResult {
    let fixture = scope_fixture().await?;
    let local_id = insert_local_sandbox(&fixture.db.pool).await?;
    let federated_id = insert_federated_sandbox(&fixture.db.pool, UPSTREAM_SUBJECT_ID).await?;
    let other_federated_id = insert_federated_sandbox(&fixture.db.pool, "456").await?;
    let other_org_local_id = insert_local_sandbox_in_other_org(&fixture.db.pool).await?;

    let local_page = fixture
        .controller
        .scoped_sandbox_page(
            &Db::from(fixture.db.pool.clone()),
            &local_scope(),
            None,
            10,
            None,
        )
        .await?;
    let federated_page = fixture
        .controller
        .scoped_sandbox_page(
            &Db::from(fixture.db.pool.clone()),
            &federated_scope(UPSTREAM_SUBJECT_ID),
            None,
            10,
            None,
        )
        .await?;

    let local_ids: Vec<SandboxId> = local_page.rows.iter().map(|sandbox| sandbox.id).collect();
    let federated_ids: Vec<SandboxId> = federated_page
        .rows
        .iter()
        .map(|sandbox| sandbox.id)
        .collect();
    assert!(local_ids.contains(&local_id));
    assert!(!local_ids.contains(&federated_id));
    // Own federated rows plus the key org's legacy rows, merged newest-first.
    assert!(federated_ids.contains(&federated_id));
    assert!(federated_ids.contains(&local_id));
    assert!(!federated_ids.contains(&other_federated_id));
    assert!(!federated_ids.contains(&other_org_local_id));
    let keys: Vec<_> = federated_page
        .rows
        .iter()
        .map(|sandbox| (sandbox.created_at, sandbox.id))
        .collect();
    assert!(keys.windows(2).all(|pair| pair[0] > pair[1]));

    // The cursor applies to both arms: the newest visible row is the federated
    // one, and the page after it still reaches the legacy row.
    let first = fixture
        .controller
        .scoped_sandbox_page(
            &Db::from(fixture.db.pool.clone()),
            &federated_scope(UPSTREAM_SUBJECT_ID),
            None,
            1,
            None,
        )
        .await?;
    assert_eq!(first.rows[0].id, federated_id);
    assert!(first.has_more);
    let cursor = SandboxPageCursor {
        created_at: first.rows[0].created_at,
        id: first.rows[0].id,
    };
    let rest: Vec<SandboxId> = fixture
        .controller
        .scoped_sandbox_page(
            &Db::from(fixture.db.pool.clone()),
            &federated_scope(UPSTREAM_SUBJECT_ID),
            Some(cursor),
            10,
            None,
        )
        .await?
        .rows
        .iter()
        .map(|sandbox| sandbox.id)
        .collect();
    assert!(rest.contains(&local_id));
    assert!(!rest.contains(&federated_id));
    Ok(())
}

/// `bytes` of metadata or, with `in_env`, of env.
fn listed_bytes(bytes: usize, in_env: bool) -> Listed {
    let mut listed = Listed::default();
    if in_env {
        listed.env.insert("LEGACY".to_owned(), "e".repeat(bytes));
    } else {
        listed.metadata.insert(
            "legacy".to_owned(),
            pplx_space_sandbox_store::SandboxMetadataValue::String("m".repeat(bytes)),
        );
    }
    listed
}

/// `count` sandbox ids, smallest first, for rows listed newest first at
/// these offsets. The tests insert the rows oldest first, so `created_at`
/// orders them newest first while their ids run the other way: the newest
/// row has the smallest id, as when creates whose operations published
/// their ids earlier insert their rows later. Only a cursor on
/// `(created_at, id)`, not on the id alone, walks such rows in order.
fn discordant_ids(count: usize) -> Vec<SandboxId> {
    let mut ids: Vec<SandboxId> = (0..count).map(|_| SandboxId::new()).collect();
    ids.sort_unstable_by_key(|id| id.as_uuid());
    ids
}

/// Follows an ECW list of `limit`-row pages from the first page to the last,
/// as the route does: the cursor is the last row of a page that has more.
/// Returns each page's sandbox IDs, and checks that a page of more than one
/// row stays within the byte budget.
async fn walk_scoped_pages(
    fixture: &ScopeFixture,
    scope: &SandboxAccessScope,
    limit: u32,
) -> TestResult<Vec<Vec<SandboxId>>> {
    let mut pages = Vec::new();
    let mut cursor = None;
    loop {
        let page = fixture
            .controller
            .scoped_sandbox_page(
                &Db::from(fixture.db.pool.clone()),
                scope,
                cursor,
                limit,
                None,
            )
            .await?;
        let row_bytes = page
            .rows
            .iter()
            .map(|sandbox| {
                serde_json::to_vec(&sandbox.metadata).unwrap().len()
                    + serde_json::to_vec(&sandbox.env).unwrap().len()
            })
            .sum::<usize>();
        if page.rows.len() > 1 {
            assert!(
                row_bytes <= usize::try_from(fixture.controller.list_page_max_bytes)?,
                "{row_bytes}"
            );
        }
        pages.push(page.rows.iter().map(|sandbox| sandbox.id).collect());
        assert!(pages.len() <= 16, "the cursor stopped advancing");
        if !page.has_more {
            return Ok(pages);
        }
        let last = page.rows.last().expect("a page with more is not empty");
        cursor = Some(SandboxPageCursor {
            created_at: last.created_at,
            id: last.id,
        });
    }
}

#[tokio::test]
async fn scoped_sandbox_page_bounds_the_bytes_it_returns() -> TestResult {
    // An eighth of the budget, as 1 MiB is of the production one.
    const UNIT: usize = TEST_SANDBOX_LIST_PAGE_BYTES as usize / 8;
    let mut fixture = scope_fixture().await?;
    fixture.controller.list_page_max_bytes = TEST_SANDBOX_LIST_PAGE_BYTES;
    // Newest first: one row over the whole budget, twelve one-unit rows, then
    // three small ones, alternating between a legacy local row and the
    // federated subject's own row so the federated walk crosses both arms.
    // The federated rows carry their bytes in env, which the page holds too.
    let sizes: Vec<usize> = std::iter::once(9 * UNIT)
        .chain(std::iter::repeat_n(UNIT, 12))
        .chain(std::iter::repeat_n(16, 3))
        .collect();
    let ids = discordant_ids(sizes.len());
    let mut all = Vec::new();
    let mut local = Vec::new();
    for (offset, size) in sizes.into_iter().enumerate().rev() {
        let owner = if offset % 2 == 0 {
            local_owner()
        } else {
            federated_owner(&fixture.db.pool, UPSTREAM_SUBJECT_ID).await?
        };
        let sandbox_id = insert_owned_sandbox_as(
            &fixture.db.pool,
            ids[offset],
            owner,
            &listed_bytes(size, offset % 2 == 1),
        )
        .await?;
        if offset % 2 == 0 {
            local.insert(0, sandbox_id);
        }
        all.insert(0, sandbox_id);
    }

    // The oversized row comes back alone; one-unit rows fit seven to a page.
    let federated =
        walk_scoped_pages(&fixture, &federated_scope(UPSTREAM_SUBJECT_ID), 1000).await?;
    assert_eq!(
        federated.iter().map(Vec::len).collect::<Vec<_>>(),
        vec![1, 7, 8]
    );
    assert_eq!(federated.concat(), all);
    // The local rows are the oversized one, six one-unit rows and one small.
    let local_pages = walk_scoped_pages(&fixture, &local_scope(), 1000).await?;
    assert_eq!(
        local_pages.iter().map(Vec::len).collect::<Vec<_>>(),
        vec![1, 7]
    );
    assert_eq!(local_pages.concat(), local);
    Ok(())
}

/// ECW reads a `deleted` tombstone as not found, so tombstones take no place
/// on a list page: with tombstones between the live rows, every page but the
/// last is full of live rows, and following the cursor visits each live row
/// once, in order. The federated walk crosses both arms of its statement.
#[tokio::test]
async fn scoped_sandbox_pages_leave_out_tombstones() -> TestResult {
    let fixture = scope_fixture().await?;
    let node_id = pplx_space_accounts::NodeId::new();
    pplx_space_node_registration_store::direct::registry::register_node(
        &fixture.db.pool,
        node_id,
        &pplx_space_node_registration_store::direct::registry::RegistryNodeWrite {
            address: Some("10.0.0.1"),
            role: pplx_space_node_model::NodeRole::Worker,
            managed_by: pplx_space_node_model::NodeManagedBy::Space,
            state: Some("registered"),
            stamp_heartbeat: false,
        },
    )
    .await?;
    // Newest first, alternating between a legacy local row and the federated
    // subject's own row.
    let lifecycles = [
        "started",
        "deleted",
        "deleted",
        "suspended",
        "started",
        "deleted",
        "deleted",
        "deleted",
        "started",
        "paused",
        "deleted",
        "started",
    ];
    let ids = discordant_ids(lifecycles.len());
    let mut live = Vec::new();
    let mut local_live = Vec::new();
    for (offset, lifecycle) in lifecycles.into_iter().enumerate().rev() {
        let local = offset % 2 == 0;
        let owner = if local {
            local_owner()
        } else {
            federated_owner(&fixture.db.pool, UPSTREAM_SUBJECT_ID).await?
        };
        let listed = Listed {
            on_node: Some((node_id, lifecycle)),
            ..Listed::default()
        };
        let sandbox_id =
            insert_owned_sandbox_as(&fixture.db.pool, ids[offset], owner, &listed).await?;
        if !pplx_space_sandbox_model::is_tombstone(lifecycle) {
            live.insert(0, sandbox_id);
            if local {
                local_live.insert(0, sandbox_id);
            }
        }
    }

    for (scope, expected) in [
        (federated_scope(UPSTREAM_SUBJECT_ID), live),
        (local_scope(), local_live),
    ] {
        let pages = walk_scoped_pages(&fixture, &scope, 2).await?;
        let (last, full) = pages.split_last().expect("the walk reads a page");
        assert!(full.iter().all(|page| page.len() == 2), "{pages:?}");
        assert!(!last.is_empty() && last.len() <= 2, "{pages:?}");
        assert_eq!(pages.concat(), expected, "{scope:?}");
    }
    Ok(())
}
