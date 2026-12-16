use axum::Router;
use axum::body::Body;
use axum::http::{Method, Request};
use pplx_space_accounts::NodeId;
use pplx_space_accounts_store::sessions::create_session;
use pplx_space_accounts_store::users::{
    FederatedUser, NewUser, UserProfilePatch, create_user, update_user_profile,
    upsert_federated_user,
};
use pplx_space_accounts_store::{NewSession, UserRole};
use pplx_space_db_test_fixtures::{TestDb, TestDbResult, insert_pool_slot_receipt, pg_test_db};
use pplx_space_node_test_fixtures::insert_ready_worker_node;
use pplx_space_public_api::PublicSandboxId;
use serde_json::{Value, json};
use sqlx::PgPool;
use tower::ServiceExt;
use uuid::Uuid;

use super::*;
use pplx_space_accounts::{OrgId, UserId};
use pplx_space_accounts_store::{NewOrganization, organizations, users};
use pplx_space_node_model::SubstrateKind;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use time::OffsetDateTime;

/// An org and one of its users, for seeded sandboxes to belong to.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Owner {
    pub(crate) org_id: OrgId,
    pub(crate) user_id: UserId,
}

pub(crate) async fn seed_org(pool: &PgPool) -> TestDbResult<OrgId> {
    let id = Uuid::now_v7();
    let org = organizations::create_organization(
        pool,
        NewOrganization {
            id: OrgId::from_uuid(id),
            name: format!("Org {id}"),
            slug: format!("org-{}", id.simple()),
            parent_id: None,
            theme_primary: None,
            theme_secondary: None,
            logo_url: None,
        },
    )
    .await?;
    Ok(org.id)
}

pub(crate) async fn seed_user(pool: &PgPool, org_id: OrgId) -> TestDbResult<Owner> {
    let user_id = UserId::new();
    users::create_user(
        pool,
        NewUser {
            id: user_id,
            email: format!("{user_id}@example.invalid"),
            password_hash: "synthetic-password-hash".to_owned(),
            display_name: "Sandbox list tests".to_owned(),
            org_id,
            role: UserRole::Member,
        },
    )
    .await?;
    Ok(Owner { org_id, user_id })
}

pub(crate) async fn seed_owner(pool: &PgPool) -> TestDbResult<Owner> {
    let org_id = seed_org(pool).await?;
    seed_user(pool, org_id).await
}

/// A sandbox row to seed; unset fields take the column defaults.
#[derive(Debug, Clone, Default)]
pub(crate) struct SeedSandbox {
    pub(crate) id: Option<SandboxId>,
    pub(crate) name: Option<&'static str>,
    pub(crate) lifecycle: Option<&'static str>,
    pub(crate) template: Option<&'static str>,
    pub(crate) active_node_id: Option<NodeId>,
    pub(crate) created_at: Option<OffsetDateTime>,
    /// Kubernetes unless set.
    pub(crate) managed_by: Option<SubstrateKind>,
}

pub(crate) async fn seed_sandbox(
    pool: &PgPool,
    owner: Owner,
    seed: SeedSandbox,
) -> TestDbResult<SandboxId> {
    let id = seed.id.unwrap_or_default();
    sqlx::query(sql!(
        "INSERT INTO sandboxes (
             id, name, user_id, org_id, managed_by, lifecycle, placement,
             network_policy_generation, template_id, active_node_id, created_at
         )
         VALUES ($1, $2, $3, $4, $5, COALESCE($6, 'started'), 'placed', 1, $7, $8,
                 COALESCE($9, NOW()))"
    ))
    .bind(id)
    .bind(seed.name)
    .bind(owner.user_id)
    .bind(owner.org_id)
    .bind(seed.managed_by.unwrap_or(SubstrateKind::Kubernetes))
    .bind(seed.lifecycle)
    .bind(seed.template)
    .bind(seed.active_node_id)
    .bind(seed.created_at)
    .execute(pool)
    .await?;
    Ok(id)
}

/// What a node reports for a sandbox, which need not have a sandbox row.
#[derive(Debug, Clone, Default)]
pub(crate) struct SeedObservation {
    pub(crate) status: Option<&'static str>,
    pub(crate) template: Option<&'static str>,
    pub(crate) pool_template: Option<&'static str>,
    pub(crate) image_hash: Option<&'static str>,
    pub(crate) spaced_version: Option<&'static str>,
}

pub(crate) async fn seed_observation(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
    seed: SeedObservation,
) -> TestDbResult<()> {
    sqlx::query(sql!(
        "INSERT INTO sandbox_observed_states (
             sandbox_id, node_id, status, template, pool_template, image_hash, spaced_version
         )
         VALUES ($1, $2, $3, $4, $5, $6, $7)"
    ))
    .bind(sandbox_id)
    .bind(node_id)
    .bind(seed.status)
    .bind(seed.template)
    .bind(seed.pool_template)
    .bind(seed.image_hash)
    .bind(seed.spaced_version)
    .execute(pool)
    .await?;
    Ok(())
}

const SEED_ORG: Uuid = pplx_space_db_test_fixtures::SEED_ORG_ID;

// ---------------------------------------------------------------------------
// Route tests: the real admin router, session auth included, against a
// migrated database.

struct Harness {
    _db: TestDb,
    pool: PgPool,
    app: Router,
    admin_token: String,
    member_token: String,
}

async fn insert_session_user(pool: &PgPool, role: UserRole) -> TestDbResult<String> {
    let user_id = UserId::new();
    create_user(
        pool,
        NewUser {
            id: user_id,
            email: format!("{user_id}@example.invalid"),
            password_hash: "synthetic-password-hash".to_owned(),
            display_name: "sandbox list tests".to_owned(),
            org_id: OrgId::from_uuid(SEED_ORG),
            role,
        },
    )
    .await?;
    let (token, token_hash) = crate::auth::generate_session_token();
    create_session(
        pool,
        NewSession {
            id: Uuid::now_v7(),
            user_id,
            token_hash: &token_hash,
            ttl_seconds: 60 * 60,
        },
    )
    .await?;
    Ok(token)
}

/// `None` in the parent of the child process that pins the environment
/// `AppState::from_pool` reads; only the child, which runs the test, needs
/// a database.
async fn harness() -> TestDbResult<Option<Harness>> {
    // `AppState::from_pool` picks its substrate from the environment; keep it
    // Direct so construction never reaches a cluster.
    if !pplx_space_test_env::enter_test_process(&[(
        "SPACE_K8S_CONTROL_PLANE",
        Some(std::ffi::OsStr::new("false")),
    )]) {
        return Ok(None);
    }
    let db = pg_test_db().await?;
    let pool = db.pool.clone();
    let admin_token = insert_session_user(&pool, UserRole::OrganizationAdmin).await?;
    let member_token = insert_session_user(&pool, UserRole::Member).await?;
    let state = crate::routes::test_app_state_from_pool(pool.clone()).await?;
    let app = crate::routes::admin::shared_host_router(state.clone()).with_state(state);
    Ok(Some(Harness {
        _db: db,
        pool,
        app,
        admin_token,
        member_token,
    }))
}

impl Harness {
    async fn request(
        &self,
        token: &str,
        method: Method,
        path: &str,
        body: Option<Value>,
    ) -> (StatusCode, Value) {
        let request = Request::builder()
            .method(method)
            .uri(format!("/admin/api/v1{path}"))
            .header("authorization", format!("Bearer {token}"))
            .header("content-type", "application/json")
            .header("idempotency-key", Uuid::now_v7().to_string())
            .body(body.map_or_else(Body::empty, |body| Body::from(body.to_string())))
            .expect("request");
        let response = self.app.clone().oneshot(request).await.expect("response");
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let value = serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()));
        (status, value)
    }

    async fn get(&self, path: &str) -> (StatusCode, Value) {
        self.request(&self.admin_token, Method::GET, path, None)
            .await
    }
}

fn ids(rows: &Value) -> Vec<String> {
    rows.as_array()
        .expect("sandbox array")
        .iter()
        .map(|row| row["id"].as_str().expect("id").to_string())
        .collect()
}

/// Which part of the list [`the_list_pages_by_cursor_and_keeps_the_unpaged_array`]
/// reads: a scope it walks by cursor, or the filters.
#[derive(Clone, Copy, Debug)]
enum ListView {
    OrgScoped,
    Unscoped,
    Filtered,
}

/// Without `cursor` the list is the bare array it always was. With one, it
/// is a page with `next_cursor`, and following the cursors returns every row
/// once. The node-reported rows with no sandbox row belong to no org: they
/// come on the first page of the unfiltered list only, never under `org_id`
/// or another filter.
#[rstest::rstest]
#[tokio::test]
async fn the_list_pages_by_cursor_and_keeps_the_unpaged_array(
    #[values(ListView::OrgScoped, ListView::Unscoped, ListView::Filtered)] view: ListView,
) -> TestDbResult<()> {
    let Some(harness) = harness().await? else {
        return Ok(());
    };
    let owner = seed_owner(&harness.pool).await?;
    let mut seeded = Vec::new();
    for _ in 0..5 {
        seeded.push(seed_sandbox(&harness.pool, owner, SeedSandbox::default()).await?);
    }
    seeded.reverse();
    let seeded = seeded.iter().map(ToString::to_string).collect::<Vec<_>>();
    let node_id = NodeId::new();
    insert_ready_worker_node(&harness.pool, node_id).await?;
    let node_only = SandboxId::new().to_string();
    seed_observation(
        &harness.pool,
        node_only.parse().expect("sandbox id"),
        node_id,
        SeedObservation {
            status: Some("started"),
            pool_template: Some("py"),
            spaced_version: Some("1.0.0"),
            ..SeedObservation::default()
        },
    )
    .await?;
    let with_node_only = |rows: &[String]| {
        let mut rows = rows.to_vec();
        rows.push(node_only.clone());
        rows
    };
    let org = owner.org_id.as_uuid();

    let (scope, first_page, walk) = match view {
        ListView::OrgScoped => (
            format!("org_id={org}&"),
            seeded[..2].to_vec(),
            seeded.clone(),
        ),
        ListView::Unscoped => (String::new(), with_node_only(&seeded[..2]), {
            let mut walk = with_node_only(&seeded[..2]);
            walk.extend_from_slice(&seeded[2..]);
            walk
        }),
        ListView::Filtered => {
            let (status, filtered) = harness.get("/sandboxes?lifecycle=started&cursor=").await;
            assert_eq!(status, StatusCode::OK, "{filtered}");
            assert_eq!(ids(&filtered["sandboxes"]), seeded);
            assert_eq!(filtered["next_cursor"], Value::Null);

            // The node filters reach the list, and they, `prefix` and `search`
            // leave out the node-reported row as every filter does, even its
            // own ID's prefix or suffix.
            let node_only_label = node_only
                .replace('-', "")
                .chars()
                .skip(24)
                .collect::<String>();
            for (label, query, expected) in [
                ("node_id", format!("node_id={node_id}"), Vec::new()),
                ("prefix", format!("prefix={node_only}"), Vec::new()),
                ("search", format!("search={node_only_label}"), Vec::new()),
                ("assigned", "assigned=true".to_string(), Vec::new()),
                ("unassigned", "assigned=false".to_string(), seeded.clone()),
            ] {
                let (status, unpaged) = harness.get(&format!("/sandboxes?{query}")).await;
                assert_eq!(status, StatusCode::OK, "{label}: unpaged list status");
                assert_eq!(ids(&unpaged), expected, "{label}: unpaged list");
                let (status, paged) = harness.get(&format!("/sandboxes?{query}&cursor=")).await;
                assert_eq!(status, StatusCode::OK, "{label}: page status");
                assert_eq!(ids(&paged["sandboxes"]), expected, "{label}: page");
            }
            harness.pool.close().await;
            return Ok(());
        }
    };
    let label = format!("{view:?}");
    let (status, unpaged) = harness.get(&format!("/sandboxes?{scope}limit=2")).await;
    assert_eq!(status, StatusCode::OK, "{label}: unpaged list status");
    assert_eq!(ids(&unpaged), first_page, "{label}");

    let mut walked = Vec::new();
    let mut cursor = String::new();
    let mut pages = 0;
    loop {
        let (status, page) = harness
            .get(&format!("/sandboxes?{scope}limit=2&cursor={cursor}"))
            .await;
        assert_eq!(status, StatusCode::OK, "{label}: page status");
        let rows = ids(&page["sandboxes"]);
        if pages == 0 {
            assert_eq!(
                rows, first_page,
                "{label}: the first page is the unpaged list"
            );
        }
        walked.extend(rows);
        pages += 1;
        match page.get("next_cursor") {
            Some(Value::String(next)) => cursor = next.clone(),
            // `null`, never absent, on the last page.
            Some(Value::Null) => break,
            _ => panic!("{label}: unexpected next_cursor"),
        }
    }
    assert_eq!(pages, 3, "{label}");
    assert_eq!(walked, walk, "{label}");
    harness.pool.close().await;
    Ok(())
}

/// Every malformed parameter, typed ones included, answers 400 with the
/// admin JSON `error`; with `cursor`, so does an unknown parameter.
#[tokio::test]
async fn malformed_list_parameters_answer_400() -> TestDbResult<()> {
    let Some(harness) = harness().await? else {
        return Ok(());
    };
    // A well-formed cursor from around 5000 BC, before Postgres's range.
    let out_of_range_cursor = format!(
        "cursor={}",
        URL_SAFE_NO_PAD.encode(format!(
            "{CURSOR_VERSION}:-220000000000000000000:{}",
            SandboxId::new()
        ))
    );
    for (case, (query, needle)) in [
        ("limit=many", "limit"),
        ("org_id=not-a-uuid", "org_id"),
        ("node_id=not-a-uuid", "node_id"),
        ("user_id=not-a-uuid", "user_id"),
        ("assigned=maybe", "assigned"),
        (
            "cursor=&lifecycel=started",
            "unknown query parameter \"lifecycel\"",
        ),
        ("cursor=&node=x", "unknown query parameter \"node\""),
        ("prefix=a%00b", "NUL"),
        ("search=a%00b", "NUL"),
        // `search` takes an ID's hex digits only, and points a name at
        // `prefix`.
        ("search=0a1", "4 to 32 hex digits"),
        ("cursor=&search=%200a1%20", "4 to 32 hex digits"),
        ("search=worker-1", "use prefix"),
        ("cursor=&search=Alpha", "use prefix"),
        ("cursor=&search=sbx_0a1b2c3g", "use prefix"),
        ("cursor=bm90LWEtY3Vyc29y", "invalid cursor"),
        ("cursor=%%%", "invalid"),
        (&out_of_range_cursor, "invalid cursor"),
        ("lifecycle=started,napping", "unknown lifecycle"),
        // An empty parameter is unset, but an empty item in a list is not.
        ("lifecycle=started,", "unknown lifecycle"),
        ("template=..", "invalid template"),
        (
            "node_id=00000000-0000-7000-8000-000000000001&assigned=false",
            "assigned=false",
        ),
        ("created_after=yesterday", "created_after"),
        // Valid RFC 3339, but before the earliest timestamp Postgres stores.
        ("created_after=-005000-01-01T00:00:00Z", "outside"),
        ("created_before=-005000-01-01T00:00:00Z", "outside"),
        (
            "created_after=2026-01-02T00:00:00Z&created_before=2026-01-01T00:00:00Z",
            "earlier",
        ),
        // Inverted inside one microsecond, which rounding `created_before`
        // up would otherwise hide.
        (
            "created_after=2026-01-01T00:00:00.0000006Z&created_before=2026-01-01T00:00:00.0000003Z",
            "earlier",
        ),
    ]
    .into_iter()
    .enumerate()
    {
        // Labelled by position and needle: a query can carry an ID.
        let (status, body) = harness.get(&format!("/sandboxes?{query}")).await;
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "case {case} ({needle}): status"
        );
        let message = body["error"].as_str().unwrap_or_default();
        assert!(
            message.contains(needle),
            "case {case} ({needle}): error message"
        );
    }
    for query in ["org_id=not-a-uuid", "template=py"] {
        let (status, body) = harness
            .get(&format!("/sandboxes/spaced-versions?{query}"))
            .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{query}: {body}");
        assert!(body["error"].is_string(), "{query}: {body}");
    }
    // Without `cursor`, an unknown parameter is ignored, as before paging.
    let (status, body) = harness.get("/sandboxes?lifecycel=started").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(body.is_array(), "{body}");
    harness.pool.close().await;
    Ok(())
}

/// An unknown lifecycle answers 400 naming the item as the caller sent it,
/// spaces and case included; a stored lifecycle is accepted in any case.
#[tokio::test]
async fn the_lifecycle_filter_refuses_an_unknown_value_by_name() -> TestDbResult<()> {
    let Some(harness) = harness().await? else {
        return Ok(());
    };
    for (query, item) in [
        ("lifecycle=started,napping", "napping"),
        ("lifecycle=%20Started%20,%20NAPPING%20", " NAPPING "),
        (
            "cursor=&lifecycle=deleted,cleanup-required",
            "cleanup-required",
        ),
        ("lifecycle=started,", ""),
    ] {
        let (status, body) = harness.get(&format!("/sandboxes?{query}")).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{query}: {body}");
        assert_eq!(
            body,
            json!({"error": format!("unknown lifecycle {item:?}")}),
            "{query}"
        );
    }
    let owner = seed_owner(&harness.pool).await?;
    let mut matching = Vec::new();
    for lifecycle in ["started", "stopped", "deleted", "suspended"] {
        let id = seed_sandbox(
            &harness.pool,
            owner,
            SeedSandbox {
                lifecycle: Some(lifecycle),
                ..SeedSandbox::default()
            },
        )
        .await?;
        if matches!(lifecycle, "started" | "deleted") {
            matching.push(id.to_string());
        }
    }
    matching.reverse();
    for query in [
        "lifecycle=%20STARTED%20,Deleted",
        "cursor=&lifecycle=%20STARTED%20,Deleted",
    ] {
        let (status, body) = harness.get(&format!("/sandboxes?{query}")).await;
        assert_eq!(status, StatusCode::OK, "{query}: {body}");
        let listed = if query.starts_with("cursor=") {
            ids(&body["sandboxes"])
        } else {
            ids(&body)
        };
        assert_eq!(listed, matching, "{query}");
    }
    harness.pool.close().await;
    Ok(())
}

/// An empty filter parameter is unset, paged or not: the unpaged list ignored
/// these names before they were filters.
#[rstest::rstest]
#[tokio::test]
async fn an_empty_filter_parameter_is_unset(
    #[values(
        "lifecycle",
        "template",
        "node_id",
        "assigned",
        "user_id",
        "created_after",
        "created_before",
        "prefix",
        "search"
    )]
    name: &str,
) -> TestDbResult<()> {
    let Some(harness) = harness().await? else {
        return Ok(());
    };
    let owner = seed_owner(&harness.pool).await?;
    // One on a node and two on none, so `assigned=` read as either value
    // lists other rows than unset.
    for active_node_id in [Some(NodeId::new()), None, None] {
        seed_sandbox(
            &harness.pool,
            owner,
            SeedSandbox {
                active_node_id,
                ..SeedSandbox::default()
            },
        )
        .await?;
    }
    let org = owner.org_id.as_uuid();
    // A body's `age` counts whole seconds on the wall clock, so two requests'
    // bodies can differ by a tick; the IDs and the cursor are the list.
    let listed = |body: &Value, paging: &str| {
        if paging.is_empty() {
            (ids(body), Value::Null)
        } else {
            (ids(&body["sandboxes"]), body["next_cursor"].clone())
        }
    };
    for paging in ["", "&cursor="] {
        let (status, unset) = harness
            .get(&format!("/sandboxes?org_id={org}{paging}"))
            .await;
        assert_eq!(status, StatusCode::OK, "{name}{paging}: without it");
        let (status, empty) = harness
            .get(&format!("/sandboxes?org_id={org}&{name}={paging}"))
            .await;
        assert_eq!(status, StatusCode::OK, "{name}{paging}: empty");
        assert_eq!(
            listed(&empty, paging),
            listed(&unset, paging),
            "{name}{paging}: empty is unset"
        );
    }
    harness.pool.close().await;
    Ok(())
}

/// The list, paged or not, and the sandbox read name each sandbox's owner by
/// the email the user has when it is read, from the same statement; a
/// node-reported row has no owner and no email, and a federated owner's
/// placeholder email is not shown.
#[tokio::test]
async fn the_list_and_the_sandbox_name_the_owner_by_email() -> TestDbResult<()> {
    let Some(harness) = harness().await? else {
        return Ok(());
    };
    let owner = seed_owner(&harness.pool).await?;
    let sandbox_id = seed_sandbox(&harness.pool, owner, SeedSandbox::default()).await?;
    let renamed = format!("renamed-{}@example.invalid", owner.user_id);
    update_user_profile(
        &harness.pool,
        owner.user_id,
        UserProfilePatch {
            email: Some(renamed.clone()),
            password_hash: None,
            display_name: None,
        },
    )
    .await?
    .ok_or("the owner has no users row")?;
    // A federated owner's user row holds a generated placeholder email.
    let federated = Owner {
        org_id: owner.org_id,
        user_id: UserId::new(),
    };
    let created = upsert_federated_user(
        &harness.pool,
        FederatedUser {
            proposed_id: federated.user_id,
            proposed_email: &format!("federated-{}@space.invalid", federated.user_id),
            display_name: "Federated owner",
            org_id: federated.org_id,
            upstream_issuer: "https://issuer.example.test",
            upstream_subject_id: &federated.user_id.to_string(),
        },
    )
    .await?;
    (created.id == federated.user_id)
        .then_some(())
        .ok_or("the upstream subject already had a user")?;
    let federated_sandbox = seed_sandbox(&harness.pool, federated, SeedSandbox::default()).await?;
    let node_id = NodeId::new();
    insert_ready_worker_node(&harness.pool, node_id).await?;
    let node_only = SandboxId::new();
    seed_observation(
        &harness.pool,
        node_only,
        node_id,
        SeedObservation::default(),
    )
    .await?;
    let email_of = |rows: &Value, id: String| {
        rows.as_array()
            .expect("sandbox array")
            .iter()
            .find(|row| row["id"] == json!(id))
            .map(|row| row["user_email"].clone())
    };

    let (status, unpaged) = harness.get("/sandboxes").await;
    assert_eq!(status, StatusCode::OK, "unpaged list: status");
    assert_eq!(
        email_of(&unpaged, sandbox_id.to_string()),
        Some(json!(renamed))
    );
    assert_eq!(email_of(&unpaged, node_only.to_string()), Some(Value::Null));
    assert_eq!(
        email_of(&unpaged, federated_sandbox.to_string()),
        Some(Value::Null)
    );
    let (status, page) = harness.get("/sandboxes?cursor=").await;
    assert_eq!(status, StatusCode::OK, "first page: status");
    assert_eq!(
        email_of(&page["sandboxes"], sandbox_id.to_string()),
        Some(json!(renamed))
    );
    let (status, sandbox) = harness
        .get(&format!("/sandboxes/{}", PublicSandboxId::from(sandbox_id)))
        .await;
    assert_eq!(status, StatusCode::OK, "{sandbox}");
    assert_eq!(sandbox["user_email"], json!(renamed));
    let (status, sandbox) = harness
        .get(&format!(
            "/sandboxes/{}",
            PublicSandboxId::from(federated_sandbox)
        ))
        .await;
    assert_eq!(status, StatusCode::OK, "{sandbox}");
    assert_eq!(sandbox["user_email"], Value::Null);
    harness.pool.close().await;
    Ok(())
}

/// The sandbox read of a sandbox its node reports with no row reports a
/// Kubernetes warm-pool slot as the list does: `pool_slot`, with its pool.
#[tokio::test]
async fn the_sandbox_read_names_a_kubernetes_pool_slot() -> TestDbResult<()> {
    let Some(harness) = harness().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    insert_ready_worker_node(&harness.pool, node_id).await?;
    let (slot, observed_local) = (SandboxId::new(), SandboxId::new());
    for sandbox_id in [slot, observed_local] {
        seed_observation(
            &harness.pool,
            sandbox_id,
            node_id,
            SeedObservation {
                status: Some("started"),
                ..SeedObservation::default()
            },
        )
        .await?;
    }
    insert_pool_slot_receipt(&harness.pool, slot, "ready").await?;
    // The receipt's pool is the one config the fixture names after the slot.
    let fixture_template = format!("pool-receipt-{}", slot.as_uuid().simple());
    let configs: Vec<Uuid> = pplx_space_cluster_pool::WarmPoolStore::new(
        pplx_space_postgres_pool::Db::from(harness.pool.clone()),
    )
    .list_configs_with_counts()
    .await?
    .into_iter()
    .filter(|config| config.template_name == fixture_template)
    .map(|config| config.id)
    .collect();
    let [pool_id] = configs[..] else {
        return Err(format!("{} pools serve the receipt's template", configs.len()).into());
    };

    let (status, body) = harness
        .get(&format!("/sandboxes/{}", PublicSandboxId::from(slot)))
        .await;
    assert_eq!(status, StatusCode::OK, "pool slot detail: status");
    assert_eq!(body["resource_type"], json!("pool_slot"));
    assert_eq!(body["pool_id"], json!(pool_id));
    let (status, body) = harness
        .get(&format!(
            "/sandboxes/{}",
            PublicSandboxId::from(observed_local)
        ))
        .await;
    assert_eq!(status, StatusCode::OK, "observed local detail: status");
    assert_eq!(body["resource_type"], json!("observed_local"));
    assert_eq!(body["pool_id"], Value::Null);
    harness.pool.close().await;
    Ok(())
}

/// Postgres keeps microseconds, so a `created_before` inside a microsecond
/// still includes a row created at its start.
#[tokio::test]
async fn created_before_keeps_a_row_inside_its_microsecond() -> TestDbResult<()> {
    let Some(harness) = harness().await? else {
        return Ok(());
    };
    let owner = seed_owner(&harness.pool).await?;
    let created_at = OffsetDateTime::from_unix_timestamp(1_790_000_000).expect("timestamp");
    let sandbox_id = seed_sandbox(
        &harness.pool,
        owner,
        SeedSandbox {
            created_at: Some(created_at),
            ..SeedSandbox::default()
        },
    )
    .await?;
    let org = owner.org_id.as_uuid();
    for (before, expected) in [
        (
            "2026-09-21T14:13:20.000000500Z",
            vec![sandbox_id.to_string()],
        ),
        ("2026-09-21T14:13:20.000001Z", vec![sandbox_id.to_string()]),
        ("2026-09-21T14:13:20Z", vec![]),
    ] {
        let (status, body) = harness
            .get(&format!("/sandboxes?org_id={org}&created_before={before}"))
            .await;
        assert_eq!(status, StatusCode::OK, "{before}: {body}");
        assert_eq!(ids(&body), expected, "{before}");
    }
    harness.pool.close().await;
    Ok(())
}

#[tokio::test]
async fn the_list_and_the_count_require_a_managing_org_admin() -> TestDbResult<()> {
    let Some(harness) = harness().await? else {
        return Ok(());
    };
    for path in [
        "/sandboxes",
        "/sandboxes?cursor=",
        "/sandboxes/spaced-versions",
    ] {
        let (status, body) = harness
            .request(&harness.member_token, Method::GET, path, None)
            .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{path}: {body}");
    }
    harness.pool.close().await;
    Ok(())
}

/// The count is its own route, not a sandbox ID, and answers the
/// controller's buckets for one org on request. Their contents are pinned
/// against the list in `list_page::admin::tests`.
#[tokio::test]
async fn the_spaced_version_count_is_served() -> TestDbResult<()> {
    let Some(harness) = harness().await? else {
        return Ok(());
    };
    let owner = seed_owner(&harness.pool).await?;
    let node_id = NodeId::new();
    insert_ready_worker_node(&harness.pool, node_id).await?;
    let sandbox_id = seed_sandbox(
        &harness.pool,
        owner,
        SeedSandbox {
            template: Some("py"),
            ..SeedSandbox::default()
        },
    )
    .await?;
    seed_observation(
        &harness.pool,
        sandbox_id,
        node_id,
        SeedObservation {
            status: Some("started"),
            spaced_version: Some("1.4.0"),
            ..SeedObservation::default()
        },
    )
    .await?;
    let (status, body) = harness
        .get(&format!(
            "/sandboxes/spaced-versions?org_id={}",
            owner.org_id.as_uuid()
        ))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body,
        json!({"counts": [
            {
                "template": "py",
                "spaced_version": "1.4.0",
                "status": "started",
                "resource_type": "sandbox",
                "count": 1
            }
        ]})
    );
    let (status, body) = harness.get("/sandboxes/spaced-versions?template=py").await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    harness.pool.close().await;
    Ok(())
}

/// The ID forms the admin sandbox routes take, each rendering one sandbox.
#[derive(Clone, Copy, Debug)]
enum IdForm {
    Public,
    Dashed,
    DashedUpper,
    Undashed,
    UndashedUpper,
    PodGeneration,
    Pod,
}

impl IdForm {
    fn render(self, sandbox_id: SandboxId) -> String {
        let undashed = sandbox_id.as_uuid().simple().to_string();
        match self {
            Self::Public => PublicSandboxId::from(sandbox_id).to_string(),
            Self::Dashed => sandbox_id.to_string(),
            Self::DashedUpper => sandbox_id.to_string().to_uppercase(),
            Self::Undashed => undashed,
            Self::UndashedUpper => undashed.to_uppercase(),
            Self::PodGeneration => format!("space-sbx-{undashed}-g1"),
            Self::Pod => format!("space-sbx-{undashed}"),
        }
    }
}

/// Every admin sandbox route and the debug route resolve each ID form to the
/// same sandbox.
#[rstest::rstest]
#[tokio::test]
async fn every_admin_sandbox_route_takes_every_id_form(
    #[values(
        IdForm::Public,
        IdForm::Dashed,
        IdForm::DashedUpper,
        IdForm::Undashed,
        IdForm::UndashedUpper,
        IdForm::PodGeneration,
        IdForm::Pod
    )]
    form: IdForm,
) -> TestDbResult<()> {
    let Some(harness) = harness().await? else {
        return Ok(());
    };
    let owner = seed_owner(&harness.pool).await?;
    let sandbox_id = seed_sandbox(&harness.pool, owner, SeedSandbox::default()).await?;
    let public_id = PublicSandboxId::from(sandbox_id).to_string();
    let case = format!("{form:?}");
    let form = form.render(sandbox_id);
    let (status, body) = harness.get(&format!("/sandboxes/{form}")).await;
    assert_eq!(status, StatusCode::OK, "GET form {case}");
    assert_eq!(body["id"], sandbox_id.to_string(), "GET form {case}");

    let (status, _) = harness.get(&format!("/debug/sandbox/{form}")).await;
    assert_eq!(status, StatusCode::OK, "debug form {case}");

    let (status, body) = harness
        .request(
            &harness.admin_token,
            Method::POST,
            &format!("/sandboxes/{form}:force-stop"),
            None,
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "force-stop form {case}");
    assert_eq!(body["sandbox_id"], public_id, "force-stop form {case}");

    let (status, body) = harness
        .request(
            &harness.admin_token,
            Method::PATCH,
            &format!("/sandboxes/{form}"),
            Some(json!({"metadata": {"listed": "yes"}})),
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "PATCH form {case}");
    assert_eq!(body["sandbox_id"], public_id, "PATCH form {case}");

    let (status, _) = harness
        .request(
            &harness.admin_token,
            Method::POST,
            &format!("/sandboxes/{form}/commands"),
            Some(json!({"command": ["true"]})),
        )
        .await;
    assert_ne!(status, StatusCode::BAD_REQUEST, "commands form {case}");
    assert_ne!(status, StatusCode::NOT_FOUND, "commands form {case}");
    harness.pool.close().await;
    Ok(())
}

/// Every admin sandbox route and the debug route refuse an unknown ID form
/// with 400.
#[tokio::test]
async fn every_admin_sandbox_route_refuses_an_unknown_id_form() -> TestDbResult<()> {
    let Some(harness) = harness().await? else {
        return Ok(());
    };
    let owner = seed_owner(&harness.pool).await?;
    let sandbox_id = seed_sandbox(&harness.pool, owner, SeedSandbox::default()).await?;
    let unknown = format!("{{{sandbox_id}}}");
    for (method, path, body) in [
        (Method::GET, format!("/sandboxes/{unknown}"), None),
        (Method::GET, format!("/debug/sandbox/{unknown}"), None),
        (
            Method::POST,
            format!("/sandboxes/{unknown}:force-stop"),
            None,
        ),
        (
            Method::PATCH,
            format!("/sandboxes/{unknown}"),
            Some(json!({"metadata": {}})),
        ),
        (
            Method::POST,
            format!("/sandboxes/{unknown}/commands"),
            Some(json!({"command": ["true"]})),
        ),
    ] {
        let (status, response) = harness
            .request(&harness.admin_token, method.clone(), &path, body)
            .await;
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "{method} {path}: {response}"
        );
    }
    harness.pool.close().await;
    Ok(())
}
