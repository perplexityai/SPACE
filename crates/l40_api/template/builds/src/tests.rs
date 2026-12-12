use pplx_space_accounts::OrgId;
use uuid::Uuid;

use std::collections::VecDeque;

use super::*;
use build_proto::recipe::{
    Origin,
    origin::{FromTemplate, Kind},
};
use pplx_space_db_test_fixtures::{TestDb, TestDbResult, pg_test_db};
use pplx_space_net_common::NetworkPolicyV1;
use pplx_space_sql_locator::sql;
use pplx_space_substrate_direct::DirectSubstrate;
use pplx_space_template_model::{TemplateDesiredState, TemplateId, TemplateVisibility};
use pplx_space_template_release_store::test_support::insert_release;
use pplx_space_template_store::templates::NewTemplate;
use rstest::{fixture, rstest};
use sqlx::PgPool;

/// Register `name` through the template store's insert as an org-specific
/// template of `owner_org`, with no description and the default (deny-all)
/// network policy. A template of that name already registered fails the call.
async fn insert_org_specific_template(
    pool: &PgPool,
    name: &str,
    owner_org: Uuid,
) -> TestDbResult<()> {
    pplx_space_template_store::templates::insert_if_absent(
        pool,
        NewTemplate {
            id: TemplateId::new(),
            name,
            description: None,
            org_id: Some(OrgId::from_uuid(owner_org)),
            visibility: TemplateVisibility::OrgSpecific,
            network_policy: &NetworkPolicyV1::default(),
            desired_state: TemplateDesiredState::Present,
        },
    )
    .await?
    .ok_or_else(|| format!("template {name} is already registered"))?;
    Ok(())
}

/// Create `tag` of `template`, pointing at `release_id`.
async fn insert_tag(
    pool: &PgPool,
    template: &str,
    release_id: Uuid,
    tag: &str,
) -> TestDbResult<()> {
    let tag = pplx_space_template_model::TemplateTag::parse(tag)?;
    if !pplx_space_template_store::release_tags::insert_if_absent(pool, release_id, template, &tag)
        .await?
    {
        return Err(format!("{template} already has tag {tag}").into());
    }
    Ok(())
}

/// The Kubernetes Node UID [`register_k8s_builder`] registers `node_id` under.
fn k8s_builder_uid(node_id: NodeId) -> String {
    format!("{node_id}-uid")
}

/// Register `node_id` as a ready Kubernetes builder at `address`, as the
/// node sync does: Node `builder-{node_id}`, UID [`k8s_builder_uid`].
async fn register_k8s_builder(pool: &PgPool, node_id: NodeId, address: &str) -> TestDbResult<()> {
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

struct BaseReleaseFixture {
    db: TestDb,
    owner: Uuid,
    hash_a: String,
    hash_b: String,
    release_b: Uuid,
}

#[fixture]
async fn base_release_fixture() -> TestDbResult<BaseReleaseFixture> {
    let db = pg_test_db().await?;
    let owner = Uuid::parse_str("00000000-0000-0000-0000-000000000003")?;
    let hash_a = format!("sha256:{}", "a".repeat(64));
    let hash_b = format!("sha256:{}", "b".repeat(64));
    insert_org_specific_template(&db.pool, "private-base", owner).await?;
    let release_a = insert_release(&db.pool, "private-base", &hash_a).await?;
    let release_b = insert_release(&db.pool, "private-base", &hash_b).await?;
    insert_tag(&db.pool, "private-base", release_a, "stable").await?;
    Ok(BaseReleaseFixture {
        db,
        owner,
        hash_a,
        hash_b,
        release_b,
    })
}

fn base_submission(base: String, org_id: OrgId) -> TemplateBuildSubmission {
    TemplateBuildSubmission {
        environment: None,
        target: TemplateBuildTarget::Organization(TemplateName::parse("child").unwrap()),
        client_build_id: None,
        recipe: build_proto::Recipe {
            origin: Some(Origin {
                kind: Some(Kind::FromTemplate(FromTemplate { base })),
            }),
            ..Default::default()
        },
        force: false,
        publish_tags: vec![],
        client: ClientContext::default(),
        org_id,
    }
}

#[test]
fn explicit_build_pair_uses_fail_closed_wire_arm_and_preserves_grants() {
    let environment: EnvironmentReference = format!("sha256:{}", "1".repeat(64)).parse().unwrap();
    for selected in [None, Some(environment)] {
        let org = OrgId::new();
        let mut submission = base_submission("seed@latest".to_string(), org);
        submission.environment = selected;
        let grant = SystemPublicationGrantId::new();
        let request = submission.into_start_build_request(Some(PublicationGrant::System(grant)));
        assert_eq!(request.system_publication_grant_id, Some(grant.to_string()));
        assert_eq!(request.org_id, Some(org.to_string()));
        match selected {
            Some(reference) => {
                assert!(
                    request.recipe.is_none(),
                    "legacy daemons cannot accept a selected build"
                );
                let input = request
                    .environment
                    .expect("explicit pair has a wire binding");
                assert_eq!(input.reference, reference.to_string());
                assert!(input.recipe.is_some());
            }
            None => {
                assert!(request.recipe.is_some());
                assert!(request.environment.is_none());
            }
        }
    }
}

#[rstest]
#[case::canonical(false)]
#[case::legacy_unprefixed(true)]
#[tokio::test]
async fn build_admission_accepts_owner_digest(
    #[future] base_release_fixture: TestDbResult<BaseReleaseFixture>,
    #[case] unprefixed: bool,
) -> TestDbResult<()> {
    let BaseReleaseFixture {
        db, owner, hash_a, ..
    } = base_release_fixture.await?;
    if unprefixed {
        // A release an older registration recorded without the `sha256:`
        // prefix.
        pplx_space_template_test_fixtures::other_release::release_hash_spelled_bare(
            &db.pool,
            "private-base",
            &hash_a,
        )
        .await?;
    }
    let pinned = format!("private-base@{hash_a}");
    let mut submission = base_submission(pinned.clone(), OrgId::from_uuid(owner));

    submission.authorize_base(&db.pool.clone().into()).await?;

    let Some(Kind::FromTemplate(base)) = submission.recipe.origin.and_then(|origin| origin.kind)
    else {
        panic!("template origin")
    };
    assert_eq!(base.base, pinned);
    Ok(())
}

#[rstest]
#[tokio::test]
async fn build_admission_reports_database_contention_as_retryable(
    #[future] base_release_fixture: TestDbResult<BaseReleaseFixture>,
) -> TestDbResult<()> {
    let BaseReleaseFixture { db, owner, .. } = base_release_fixture.await?;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .after_connect(|connection, _| {
            Box::pin(async move {
                sqlx::query(sql!("SET lock_timeout = '100ms'"))
                    .execute(connection)
                    .await?;
                Ok(())
            })
        })
        .connect_with((*db.pool.connect_options()).clone())
        .await?;
    let mut lock = db.pool.begin().await?;
    sqlx::query(sql!(
        "LOCK TABLE template_releases IN ACCESS EXCLUSIVE MODE"
    ))
    .execute(&mut *lock)
    .await?;
    let mut submission = base_submission("private-base:stable".into(), OrgId::from_uuid(owner));

    let error = submission
        .authorize_base(&pool.clone().into())
        .await
        .unwrap_err();
    lock.rollback().await?;
    pool.close().await;

    assert_eq!(error.status(), axum::http::StatusCode::SERVICE_UNAVAILABLE);
    assert!(error.is_lock_contention());
    Ok(())
}

#[rstest]
#[tokio::test]
async fn build_admission_authorizes_and_pins_the_base_release(
    #[future] base_release_fixture: TestDbResult<BaseReleaseFixture>,
) -> TestDbResult<()> {
    let BaseReleaseFixture {
        db,
        owner,
        hash_a,
        hash_b,
        release_b,
    } = base_release_fixture.await?;
    let stranger = pplx_space_db_test_fixtures::SEED_ORG_ID;

    for base in [
        "private-base:stable".into(),
        format!("private-base@{hash_a}"),
        "missing:stable".into(),
        "private-base:missing".into(),
    ] {
        let error = base_submission(base, OrgId::from_uuid(stranger))
            .authorize_base(&db.pool.clone().into())
            .await
            .unwrap_err();
        assert_eq!(error.status(), axum::http::StatusCode::NOT_FOUND);
        assert_eq!(error.to_string(), "base template not found");
    }
    let mut accepted = base_submission("private-base:stable".into(), OrgId::from_uuid(owner));
    accepted.authorize_base(&db.pool.clone().into()).await?;
    if !pplx_space_template_store::release_tags::retarget(
        &db.pool,
        release_b,
        "private-base",
        &pplx_space_template_model::TemplateTag::parse("stable")?,
    )
    .await?
    {
        return Err("the stable tag exists".into());
    }
    let request = accepted.into_start_build_request(None);
    let Some(recipe) = request.recipe else {
        panic!("inline recipe")
    };
    let Some(Kind::FromTemplate(base)) = recipe.origin.and_then(|origin| origin.kind) else {
        panic!("template origin")
    };
    assert_eq!(base.base, format!("private-base@{hash_a}"));
    assert_eq!(request.org_id, Some(owner.to_string()));

    pplx_space_template_store::templates::update_visibility(
        &db.pool,
        "private-base",
        pplx_space_template_model::TemplateVisibility::Generic,
        None,
    )
    .await?;
    let visibility = pplx_space_template_store::templates::access(&db.pool, "private-base")
        .await?
        .ok_or("the base template exists")?
        .visibility;
    if visibility != "generic" {
        return Err(format!("the base template stayed {visibility}").into());
    }
    let mut shared = base_submission("private-base:stable".into(), OrgId::from_uuid(stranger));
    shared.authorize_base(&db.pool.clone().into()).await?;
    let Some(Kind::FromTemplate(base)) = shared.recipe.origin.and_then(|origin| origin.kind) else {
        panic!("template origin")
    };
    assert_eq!(base.base, format!("private-base@{hash_b}"));
    Ok(())
}

/// The base grant is recorded before `StartBuild` is dispatched. The builder
/// pulls the base as soon as it accepts the job, and ClusterApi only lets a
/// builder node resolve an org-specific base that a fresh grant names, so a
/// grant written after the response would race the pull.
#[rstest]
#[tokio::test]
async fn build_submission_grants_the_base_before_dispatch(
    #[future] base_release_fixture: TestDbResult<BaseReleaseFixture>,
) -> TestDbResult<()> {
    let BaseReleaseFixture { db, owner, .. } = base_release_fixture.await?;
    let substrate = DirectSubstrate::new(db.pool.clone());
    let controller = TemplateController::new(substrate, db.pool.clone());
    let submission = base_submission("private-base:stable".into(), OrgId::from_uuid(owner));

    // No builder is registered, so dispatch fails; the grant must already
    // be durable by then.
    controller
        .submit_template_build(submission)
        .await
        .expect_err("no builder node is registered");

    let grant = pplx_space_template_store::test_support::base_grants(&db.pool)
        .await?
        .into_iter()
        .find(|grant| grant.template_id == "child" && grant.base_template_name == "private-base")
        .map(|grant| grant.org_id);
    assert_eq!(grant, Some(owner));

    // A resubmission adds a fresh, unpinned grant of its own and leaves the
    // earlier submission's grant alone; grants past the longest validity are
    // swept on the way.
    let store = TemplateBuildJobsStore::new(db.pool.clone());
    let child = TemplateName::parse("child").unwrap();
    let base = TemplateName::parse("private-base").unwrap();
    // The database clock, read before the writes: the grants' ages are
    // database times.
    let clock: time::OffsetDateTime = sqlx::query_scalar(sql!("SELECT clock_timestamp()"))
        .fetch_one(&db.pool)
        .await?;
    let stale_grant = Uuid::now_v7();
    pplx_space_template_store::build_base_grants::insert(
        &db.pool,
        stale_grant,
        &TemplateName::parse("stale-child").unwrap(),
        &base,
        OrgId::from_uuid(owner),
    )
    .await?;
    // Backdated: only time passing ages a grant.
    pplx_space_template_test_fixtures::aged::stale_base_grant_and_template_grants_aged(
        &db.pool,
        stale_grant,
        "child",
    )
    .await?;
    let second = store
        .record_base_grant(OrgId::from_uuid(owner), &child, &base)
        .await?;
    let recent = clock - time::Duration::minutes(1);
    let grants: Vec<(Uuid, bool, Option<Uuid>)> =
        pplx_space_template_store::test_support::base_grants(&db.pool)
            .await?
            .into_iter()
            .filter(|grant| grant.template_id == "child")
            .map(|grant| (grant.id, grant.granted_at > recent, grant.builder_node_id))
            .collect();
    assert_eq!(grants.len(), 2, "each submission keeps its own grant");
    assert!(!grants[0].1, "the earlier submission's grant keeps its age");
    assert_eq!(grants[1], (second.as_uuid(), true, None));
    let stale = pplx_space_template_store::test_support::base_grants(&db.pool)
        .await?
        .iter()
        .filter(|grant| grant.template_id == "stale-child")
        .count();
    assert_eq!(stale, 0, "grants past the longest validity are swept");
    Ok(())
}

/// Once the `StartBuild` response names the accepting builder, that
/// submission's grant, and only that one, is pinned to it, so the job keeps
/// its base authorization however long it waits in that builder's queue. A
/// response without builder identity leaves the grant unpinned, a second
/// accepted build of the same target on another builder keeps its own pin
/// without disturbing the first, and a build from scratch pins nothing.
#[rstest]
#[tokio::test]
async fn accepted_build_pins_only_its_own_base_grant(
    #[future] template_controller_fixture: TestDbResult<TemplateControllerFixture>,
) -> TestDbResult<()> {
    use pplx_space_template_store::build_jobs_store::BuildBaseGrantId;

    let fixture = template_controller_fixture.await?;
    let pool = &fixture._db.pool;
    insert_org_specific_template(pool, "private-base", TEST_ORG.as_uuid()).await?;
    let other_builder = NodeId::new();
    register_k8s_builder(pool, other_builder, "10.0.0.2").await?;
    let child = TemplateName::parse("code-runtime").unwrap();
    let base = TemplateName::parse("private-base").unwrap();
    async fn pinned_builder(
        pool: &sqlx::PgPool,
        grant: BuildBaseGrantId,
    ) -> TestDbResult<Option<Uuid>> {
        Ok(pplx_space_template_store::test_support::base_grants(pool)
            .await?
            .into_iter()
            .find(|row| row.id == grant.as_uuid())
            .ok_or("no such base grant")?
            .builder_node_id)
    }

    let first = fixture
        .store
        .record_base_grant(TEST_ORG, &child, &base)
        .await?;
    let (_, without_identity) = accepted_build(None);
    fixture
        .controller
        .record_template_build_response(
            TEST_ORG,
            child.clone(),
            None,
            without_identity,
            Some(first),
            None,
        )
        .await
        .unwrap();
    assert_eq!(pinned_builder(pool, first).await?, None);

    let (_, on_builder) = accepted_build(Some(fixture.builder_node_id));
    fixture
        .controller
        .record_template_build_response(
            TEST_ORG,
            child.clone(),
            None,
            on_builder,
            Some(first),
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        pinned_builder(pool, first).await?,
        Some(fixture.builder_node_id.as_uuid())
    );

    // A second build of the same target accepted elsewhere pins its own
    // grant and leaves the first build's pin in place.
    let second = fixture
        .store
        .record_base_grant(TEST_ORG, &child, &base)
        .await?;
    assert_eq!(pinned_builder(pool, second).await?, None);
    let (_, on_other_builder) = accepted_build(Some(other_builder));
    fixture
        .controller
        .record_template_build_response(
            TEST_ORG,
            child.clone(),
            None,
            on_other_builder,
            Some(second),
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        pinned_builder(pool, second).await?,
        Some(other_builder.as_uuid())
    );
    assert_eq!(
        pinned_builder(pool, first).await?,
        Some(fixture.builder_node_id.as_uuid())
    );

    // A build from scratch carries no grant and touches none.
    let (_, from_scratch) = accepted_build(Some(other_builder));
    fixture
        .controller
        .record_template_build_response(TEST_ORG, child.clone(), None, from_scratch, None, None)
        .await
        .unwrap();
    assert_eq!(
        pinned_builder(pool, first).await?,
        Some(fixture.builder_node_id.as_uuid())
    );
    assert_eq!(
        pinned_builder(pool, second).await?,
        Some(other_builder.as_uuid())
    );
    Ok(())
}

struct TemplateControllerFixture {
    controller: TemplateController<DirectSubstrate>,
    store: TemplateBuildJobsStore,
    builder_node_id: NodeId,
    _db: TestDb,
}

#[fixture]
async fn template_controller_fixture() -> TestDbResult<TemplateControllerFixture> {
    let db = pg_test_db().await?;
    let builder_node_id = NodeId::new();
    register_k8s_builder(&db.pool, builder_node_id, "10.0.0.1").await?;
    let store = TemplateBuildJobsStore::new(db.pool.clone());
    // Direct is only a placeholder: the tests using this fixture never reach the substrate.
    let substrate = DirectSubstrate::new(db.pool.clone());
    let controller = TemplateController::new(substrate, db.pool.clone());
    Ok(TemplateControllerFixture {
        controller,
        store,
        builder_node_id,
        _db: db,
    })
}

fn accepted_build(builder_node_id: Option<NodeId>) -> (BuildRunId, BuildTemplateResponse) {
    let job_id = BuildRunId::new();
    (
        job_id,
        BuildTemplateResponse {
            environment: None,
            job_id: job_id.to_string(),
            builder_node_id: builder_node_id.map_or_else(String::new, |id| id.to_string()),
        },
    )
}

#[tokio::test(start_paused = true)]
async fn template_build_submission_retries_a_draining_builder() {
    let request = StartBuildRequest {
        template_id: "code-runtime".to_string(),
        ..Default::default()
    };
    let (_, accepted) = accepted_build(Some(NodeId::new()));
    let mut responses = VecDeque::from([
        Err(TemplateBuildAttemptError::Rpc(tonic::Status::unavailable(
            format!(
                "build-manager StartBuild: {}",
                pplx_space_build_mgr_client::BUILD_MANAGER_DRAINING_MESSAGE
            ),
        ))),
        Ok(accepted.clone()),
    ]);
    let mut attempted_requests = Vec::new();

    let actual = start_template_build_with_retry(request.clone(), |attempted_request| {
        attempted_requests.push(attempted_request);
        std::future::ready(responses.pop_front().unwrap())
    })
    .await
    .expect("a fresh builder should accept the build");

    assert_eq!(actual, accepted);
    assert_eq!(attempted_requests, vec![request.clone(), request]);
}

#[tokio::test]
async fn template_build_submission_does_not_retry_other_unavailable_errors() {
    let request = StartBuildRequest {
        template_id: "code-runtime".to_string(),
        ..Default::default()
    };
    let mut attempts = 0;

    let error = start_template_build_with_retry(request, |_| {
        attempts += 1;
        std::future::ready(Err(TemplateBuildAttemptError::Rpc(
            tonic::Status::unavailable("builder connection closed"),
        )))
    })
    .await
    .expect_err("an ambiguous unavailable response must not be retried");

    assert_eq!(attempts, 1);
    assert!(
        error.may_have_been_accepted(),
        "a builder that closed the connection may have taken the build"
    );
    assert_eq!(
        error.into_controller_error().status(),
        axum::http::StatusCode::SERVICE_UNAVAILABLE
    );
}

/// Only a failure that proves nothing was taken lets a caller retry under
/// the same identity; anything that can follow an accepted build cannot.
#[test]
fn a_failed_attempt_may_have_been_accepted_unless_it_proves_otherwise() {
    let refused = {
        let mut status = tonic::Status::unavailable("tcp connect error");
        status.set_source(std::sync::Arc::new(std::io::Error::from(
            std::io::ErrorKind::ConnectionRefused,
        )));
        status
    };
    let draining = tonic::Status::unavailable(format!(
        "build-manager StartBuild: {}",
        pplx_space_build_mgr_client::BUILD_MANAGER_DRAINING_MESSAGE
    ));
    let cases = [
        (
            TemplateBuildAttemptError::Route(ControllerError::service_unavailable(
                "no builder node is registered",
            )),
            false,
        ),
        (
            TemplateBuildAttemptError::Credential(
                pplx_space_bearer_token::BearerTokenError::EmptyEnv {
                    env_var: "SYNTHETIC_TOKEN",
                },
            ),
            false,
        ),
        (TemplateBuildAttemptError::Rpc(refused), false),
        (TemplateBuildAttemptError::Rpc(draining), false),
        (
            TemplateBuildAttemptError::Rpc(tonic::Status::unavailable("connection closed")),
            true,
        ),
        // What the interceptor answers for a token it cannot read: on the
        // call itself it cannot be told from the wire's.
        (
            TemplateBuildAttemptError::Rpc(tonic::Status::unavailable(
                "failed to attach node-api bearer token: token file missing",
            )),
            true,
        ),
        (
            TemplateBuildAttemptError::Rpc(tonic::Status::deadline_exceeded("timeout")),
            true,
        ),
        (
            TemplateBuildAttemptError::Rpc(tonic::Status::cancelled("timeout expired")),
            true,
        ),
        (
            TemplateBuildAttemptError::Rpc(tonic::Status::internal("lost answer")),
            true,
        ),
    ];
    for (error, expected) in cases {
        assert_eq!(error.may_have_been_accepted(), expected, "{error}");
    }
}

#[rstest]
#[tokio::test]
async fn accepted_build_without_builder_identity_records_unpinned_routing(
    #[future] template_controller_fixture: TestDbResult<TemplateControllerFixture>,
) -> TestDbResult<()> {
    let fixture = template_controller_fixture.await?;
    let template_name = TemplateName::parse("code-runtime").unwrap();
    let (job_id, response) = accepted_build(None);

    let actual = fixture
        .controller
        .record_template_build_response(TEST_ORG, template_name.clone(), None, response, None, None)
        .await
        .expect("an old Node API response should preserve the accepted build");
    let job = fixture
        .store
        .lookup_build(TEST_ORG, &template_name, &job_id.to_string())
        .await?;
    let builder_node = fixture.store.find_builder_node(job_id).await?;

    assert_eq!(actual.job_id, job_id.to_string());
    assert_eq!(job.map(|job| job.daemon_job_id), Some(job_id));
    assert_eq!(builder_node, None);
    Ok(())
}

#[rstest]
#[case::legacy(None)]
#[case::selected(Some(format!("sha256:{}", "1".repeat(64))))]
#[tokio::test]
async fn accepted_build_with_builder_identity_records_routing(
    #[future] template_controller_fixture: TestDbResult<TemplateControllerFixture>,
    #[case] environment: Option<String>,
) -> TestDbResult<()> {
    let fixture = template_controller_fixture.await?;
    let template_name = TemplateName::parse("code-runtime").unwrap();
    let (job_id, response) = accepted_build(Some(fixture.builder_node_id));
    let response = BuildTemplateResponse {
        environment: environment.clone(),
        ..response
    };

    let actual = fixture
        .controller
        .record_template_build_response(TEST_ORG, template_name.clone(), None, response, None, None)
        .await
        .unwrap();
    let job = fixture
        .store
        .lookup_build(TEST_ORG, &template_name, &job_id.to_string())
        .await?;
    let builder_node = fixture.store.find_builder_node(job_id).await?;

    assert_eq!(actual.job_id, job_id.to_string());
    assert_eq!(actual.environment, environment);
    assert_eq!(job.map(|job| job.daemon_job_id), Some(job_id));
    assert_eq!(builder_node, Some(fixture.builder_node_id));
    Ok(())
}

#[rstest]
#[tokio::test]
async fn accepted_e2b_build_records_client_build_mapping(
    #[future] template_controller_fixture: TestDbResult<TemplateControllerFixture>,
) -> TestDbResult<()> {
    let fixture = template_controller_fixture.await?;
    let template_name = TemplateName::parse("code-runtime").unwrap();
    let client_build_id = BuildRunId::new().to_string();
    let (job_id, response) = accepted_build(Some(fixture.builder_node_id));

    fixture
        .controller
        .record_template_build_response(
            TEST_ORG,
            template_name.clone(),
            Some(&client_build_id),
            response,
            None,
            None,
        )
        .await?;
    let job = fixture
        .store
        .lookup_build(TEST_ORG, &template_name, &client_build_id)
        .await?;

    assert_eq!(job.map(|job| job.daemon_job_id), Some(job_id));
    Ok(())
}

#[rstest]
#[tokio::test]
async fn accepted_build_with_invalid_builder_identity_is_rejected(
    #[future] template_controller_fixture: TestDbResult<TemplateControllerFixture>,
) -> TestDbResult<()> {
    let fixture = template_controller_fixture.await?;
    let template_name = TemplateName::parse("code-runtime").unwrap();
    let (job_id, mut response) = accepted_build(None);
    response.builder_node_id = "not-a-node-id".to_string();

    let actual = fixture
        .controller
        .record_template_build_response(TEST_ORG, template_name.clone(), None, response, None, None)
        .await
        .unwrap_err();
    let job = fixture
        .store
        .lookup_build(TEST_ORG, &template_name, &job_id.to_string())
        .await?;

    assert!(actual.to_string().contains("invalid node ID"));
    assert_eq!(job, None);
    Ok(())
}

#[rstest]
#[case::organization(None)]
#[case::seed(Some(SystemTemplate::Seed))]
#[case::code_runtime(Some(SystemTemplate::CodeRuntime))]
fn template_build_submission_maps_to_builder_request(#[case] system: Option<SystemTemplate>) {
    let org_id = Uuid::parse_str("018f4a92-5c2a-7a10-bf19-5ec77e1d8f9f").unwrap();
    let request = TemplateBuildSubmission {
        environment: None,
        target: system.map_or_else(
            || TemplateBuildTarget::Organization(TemplateName::parse("custom").unwrap()),
            TemplateBuildTarget::System,
        ),
        client_build_id: Some("client-build-id".to_string()),
        recipe: build_proto::Recipe::default(),
        force: true,
        publish_tags: vec!["latest".to_string(), "v1".to_string()],
        client: ClientContext {
            source_path: "/workspace".to_string(),
            cli_version: "0.1.2".to_string(),
            hostname: "api-0".to_string(),
        },
        org_id: OrgId::from_uuid(org_id),
    }
    .into_start_build_request(None);

    assert_eq!(
        request.template_id,
        system.map_or("custom", SystemTemplate::as_str)
    );
    assert_eq!(request.org_id, system.is_none().then(|| org_id.to_string()));
    assert!(request.recipe.is_some());
    let options = request.options.unwrap();
    assert!(options.force);
    assert_eq!(options.publish_tags, vec!["latest", "v1"]);
    let client = request.client.unwrap();
    assert_eq!(client.source_path, "/workspace");
    assert_eq!(client.cli_version, "0.1.2");
    assert_eq!(client.hostname, "api-0");
}

#[test]
fn template_build_status_timeout_is_transient_rpc() {
    assert_eq!(
        template_build_status_transient_reason(&ControllerError::new(
            axum::http::StatusCode::GATEWAY_TIMEOUT,
            "deadline exceeded",
        )),
        Some(TemplateBuildStatusTransientReason::Rpc)
    );
}

#[test]
fn template_build_status_transport_error_is_transient_transport() {
    assert_eq!(
        template_build_status_transient_reason(&ControllerError::new(
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            "h2 protocol error: broken pipe",
        )),
        Some(TemplateBuildStatusTransientReason::Transport)
    );
}

/// A contended poll is transient, and reported as contention rather than as
/// the builder's RPC failing.
///
/// The distinction is not cosmetic here: the message a contention 503 carries
/// matches none of the transport fragments, so without its own arm it lands on
/// the `Rpc` catch-all and the log blames the builder node-api for this
/// service's own lock race — hiding an outcome the `lock_timeout` rollout
/// watches.
#[test]
fn template_build_status_contention_is_transient_contention() {
    assert_eq!(
        template_build_status_transient_reason(&ControllerError::lock_contention()),
        Some(TemplateBuildStatusTransientReason::Contention)
    );
    assert_eq!(
        TemplateBuildStatusTransientReason::Contention.as_str(),
        "lock_contention"
    );
}

#[test]
fn template_build_status_not_found_is_not_transient() {
    assert_eq!(
        template_build_status_transient_reason(&ControllerError::new(
            axum::http::StatusCode::NOT_FOUND,
            "build job not found",
        )),
        None
    );
}

/// Every build records its publication grant before dispatch and withdraws
/// it when dispatch fails, so a submission that never reached a builder
/// authorizes no publication. Recording sweeps stale grants, which is how
/// this test observes that it happened.
#[tokio::test]
async fn system_build_withdraws_its_publication_grant_when_dispatch_fails() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let substrate = DirectSubstrate::new(db.pool.clone());
    let controller = TemplateController::new(substrate, db.pool.clone());
    let insert_stale_grant = || async {
        let grant = SystemPublicationGrantId::new();
        pplx_space_template_store::publication_grants::insert_system(
            &db.pool,
            grant,
            &TemplateName::parse("seed").unwrap(),
        )
        .await?;
        // Backdated past the longest validity: only time passing ages a grant.
        pplx_space_template_test_fixtures::aged::system_publication_grant_granted_eight_days_ago(
            &db.pool,
            grant.as_uuid(),
        )
        .await?;
        TestDbResult::Ok(())
    };
    let grants = || async {
        TestDbResult::Ok(
            pplx_space_template_store::test_support::system_publication_grants(&db.pool)
                .await?
                .len(),
        )
    };
    let submission = |target| TemplateBuildSubmission {
        environment: None,
        target,
        client_build_id: None,
        recipe: build_proto::Recipe::default(),
        force: false,
        publish_tags: vec![],
        client: ClientContext::default(),
        org_id: TEST_ORG,
    };

    let tenant_grants = || async {
        TestDbResult::Ok(
            pplx_space_template_store::test_support::tenant_publication_grants(&db.pool)
                .await?
                .len(),
        )
    };
    insert_stale_grant().await?;
    // `TEST_ORG` is the database's seeded org.
    let tenant_grant = TenantPublicationGrantId::new();
    pplx_space_template_store::publication_grants::insert_tenant(
        &db.pool,
        tenant_grant,
        &TemplateName::parse("tenant-output").unwrap(),
        TEST_ORG,
    )
    .await?;
    pplx_space_template_test_fixtures::aged::tenant_publication_grant_granted_eight_days_ago(
        &db.pool,
        tenant_grant.as_uuid(),
    )
    .await?;
    controller
        .submit_template_build(submission(TemplateBuildTarget::Organization(
            TemplateName::parse("tenant-output").unwrap(),
        )))
        .await
        .expect_err("no builder node is registered");
    assert_eq!(
        grants().await?,
        1,
        "an organization build records no system grant"
    );
    assert_eq!(
        tenant_grants().await?,
        0,
        "the organization build swept the stale grant and withdrew its own"
    );

    controller
        .submit_template_build(submission(TemplateBuildTarget::System(
            SystemTemplate::Seed,
        )))
        .await
        .expect_err("no builder node is registered");
    assert_eq!(
        grants().await?,
        0,
        "the system build swept the stale grant and withdrew its own"
    );
    Ok(())
}

#[derive(Clone, Copy)]
enum AcceptanceFailure {
    Pin,
    DeletedBuilder,
    MissingBuilder,
    InvalidBuilder,
    InvalidJob,
}

#[rstest]
#[case::pin_failure(AcceptanceFailure::Pin)]
#[case::deleted_builder(AcceptanceFailure::DeletedBuilder)]
#[case::missing_builder(AcceptanceFailure::MissingBuilder)]
#[case::invalid_builder(AcceptanceFailure::InvalidBuilder)]
#[case::invalid_job(AcceptanceFailure::InvalidJob)]
#[tokio::test]
async fn failed_acceptance_revokes_only_its_publication_grant(
    #[future] template_controller_fixture: TestDbResult<TemplateControllerFixture>,
    #[case] failure: AcceptanceFailure,
    #[values(false, true)] system: bool,
) -> TestDbResult<()> {
    let fixture = template_controller_fixture.await?;
    let pool = &fixture._db.pool;
    let name = TemplateName::parse(if system { "seed" } else { "tenant-build" })?;
    if !system {
        insert_org_specific_template(pool, name.as_str(), TEST_ORG.as_uuid()).await?;
    }
    let record_grant = || async {
        if system {
            fixture
                .store
                .record_system_publication_grant(&name)
                .await
                .map(PublicationGrant::System)
        } else {
            fixture
                .store
                .record_tenant_publication_grant(TEST_ORG, &name)
                .await
                .map(PublicationGrant::Tenant)
        }
    };
    let grant = record_grant().await?;
    let other = record_grant().await?;
    insert_org_specific_template(pool, "base", TEST_ORG.as_uuid()).await?;
    let base = fixture
        .store
        .record_base_grant(TEST_ORG, &name, &TemplateName::parse("base")?)
        .await?;
    let (job_id, mut response) = accepted_build(Some(fixture.builder_node_id));
    match failure {
        AcceptanceFailure::Pin => {
            sqlx::query(sql!(
                "CREATE FUNCTION reject_publication_pin() RETURNS trigger LANGUAGE plpgsql AS $$
                 BEGIN RAISE EXCEPTION 'synthetic grant pin failure'; END $$"
            ))
            .execute(pool)
            .await?;
            let trigger = if system {
                sql!(
                    "CREATE TRIGGER reject_publication_pin BEFORE UPDATE
                      ON template_build_base_grants
                      FOR EACH ROW EXECUTE FUNCTION reject_publication_pin()"
                )
            } else {
                sql!(
                    "CREATE TRIGGER reject_publication_pin BEFORE UPDATE
                      ON template_tenant_publication_grants
                      FOR EACH ROW EXECUTE FUNCTION reject_publication_pin()"
                )
            };
            sqlx::query(trigger).execute(pool).await?;
        }
        AcceptanceFailure::DeletedBuilder => {
            // The builder has no drain or sandboxes: an orphan.
            let mut tx = pool.begin().await?;
            if !pplx_space_node_registration_store::orphaned_nodes::delete_if_orphan(
                &mut *tx,
                fixture.builder_node_id,
                Some(&k8s_builder_uid(fixture.builder_node_id)),
            )
            .await?
            {
                return Err("the builder node was not deleted".into());
            }
            tx.commit().await?;
        }
        AcceptanceFailure::MissingBuilder => response.builder_node_id.clear(),
        AcceptanceFailure::InvalidBuilder => response.builder_node_id = "not-a-node-id".into(),
        AcceptanceFailure::InvalidJob => response.job_id = "not-a-job-id".into(),
    }

    let result = fixture
        .controller
        .record_template_build_response(
            TEST_ORG,
            name.clone(),
            None,
            response,
            Some(base),
            Some(grant),
        )
        .await;

    // Legacy system responses may omit builder identity; tenant grants require it.
    let accepted = system && matches!(failure, AcceptanceFailure::MissingBuilder);
    assert_eq!(result.is_ok(), accepted);
    let job = fixture
        .store
        .lookup_build(TEST_ORG, &name, &job_id.to_string())
        .await?;
    assert_eq!(job.map(|job| job.daemon_job_id), accepted.then_some(job_id));
    let mut remaining: Vec<Uuid> = if system {
        pplx_space_template_store::test_support::system_publication_grants(pool)
            .await?
            .into_iter()
            .filter(|row| row.template_name == name.as_str())
            .map(|row| row.id)
            .collect()
    } else {
        pplx_space_template_store::test_support::tenant_publication_grants(pool)
            .await?
            .into_iter()
            .filter(|row| row.template_name == name.as_str())
            .map(|row| row.id)
            .collect()
    };
    let grant_id = |grant| match grant {
        PublicationGrant::System(id) => id.as_uuid(),
        PublicationGrant::Tenant(id) => id.as_uuid(),
    };
    let mut expected = vec![grant_id(other)];
    if accepted {
        expected.push(grant_id(grant));
    }
    remaining.sort();
    expected.sort();
    assert_eq!(remaining, expected);
    Ok(())
}

#[derive(Clone, Copy)]
enum DefaultEnvSubmissionKind {
    Organization,
    E2b,
    System,
}

#[rstest]
#[case::org_binds_default(DefaultEnvSubmissionKind::Organization, true, None)]
#[case::e2b_binds_default(DefaultEnvSubmissionKind::E2b, true, None)]
#[case::system_binds_default(DefaultEnvSubmissionKind::System, true, None)]
#[case::explicit_overrides_default(
    DefaultEnvSubmissionKind::System,
    true,
    Some(format!("sha256:{}", "2".repeat(64)))
)]
#[case::no_default_stays_unbound(DefaultEnvSubmissionKind::Organization, false, None)]
#[tokio::test]
async fn submit_template_build_resolves_cluster_default_environment(
    #[future] template_controller_fixture: TestDbResult<TemplateControllerFixture>,
    #[case] kind: DefaultEnvSubmissionKind,
    #[case] set_cluster_default: bool,
    #[case] explicit: Option<String>,
) -> TestDbResult<()> {
    use pplx_space_runtime_environment_policy_store::{
        PolicyChange, PolicyChangeReason, set_default,
    };

    let fixture = template_controller_fixture.await?;
    let pool = &fixture._db.pool;
    let default_env: EnvironmentReference = format!("sha256:{}", "1".repeat(64)).parse()?;
    if set_cluster_default {
        let mut tx = pool.begin().await?;
        set_default(
            &mut *tx,
            default_env,
            &PolicyChange {
                actor: None,
                reason: PolicyChangeReason::new("test default")?,
            },
        )
        .await?;
        tx.commit().await?;
    }
    let explicit_env = explicit
        .as_deref()
        .map(str::parse::<EnvironmentReference>)
        .transpose()?;
    let expected_env = explicit_env.or(set_cluster_default.then_some(default_env));

    let (target, client_build_id) = match kind {
        DefaultEnvSubmissionKind::Organization => {
            let name = TemplateName::parse("org-app")?;
            insert_org_specific_template(pool, name.as_str(), TEST_ORG.as_uuid()).await?;
            (TemplateBuildTarget::Organization(name), None)
        }
        DefaultEnvSubmissionKind::E2b => {
            let name = TemplateName::parse("e2b-app")?;
            insert_org_specific_template(pool, name.as_str(), TEST_ORG.as_uuid()).await?;
            (
                TemplateBuildTarget::Organization(name),
                Some(BuildRunId::new().to_string()),
            )
        }
        DefaultEnvSubmissionKind::System => {
            (TemplateBuildTarget::System(SystemTemplate::Seed), None)
        }
    };
    let template_name = target.template_name();
    let submission = TemplateBuildSubmission {
        environment: explicit_env,
        target,
        client_build_id: client_build_id.clone(),
        recipe: build_proto::Recipe::default(),
        force: false,
        publish_tags: vec![],
        client: ClientContext::default(),
        org_id: TEST_ORG,
    };

    let mut dispatched = None;
    let (job_id, base_response) = accepted_build(Some(fixture.builder_node_id));
    let actual = fixture
        .controller
        .submit_template_build_with(submission, |request| {
            let echoed_env = request
                .environment
                .as_ref()
                .map(|input| input.reference.clone());
            dispatched = Some(request);
            let response = BuildTemplateResponse {
                environment: echoed_env,
                ..base_response
            };
            std::future::ready(Ok(response))
        })
        .await?;

    let request = dispatched.expect("builder should receive the request");
    match expected_env {
        Some(reference) => {
            assert!(
                request.recipe.is_none(),
                "bound build must use the fail-closed wire arm"
            );
            let input = request.environment.expect("environment wire binding");
            assert_eq!(input.reference, reference.to_string());
            assert!(input.recipe.is_some());
            assert_eq!(
                actual.environment.as_deref(),
                Some(reference.to_string().as_str())
            );
        }
        None => {
            assert!(request.recipe.is_some());
            assert!(request.environment.is_none());
            assert_eq!(actual.environment, None);
        }
    }
    assert_eq!(actual.job_id, job_id.to_string());
    let lookup_key = client_build_id.unwrap_or_else(|| job_id.to_string());
    let recorded = fixture
        .store
        .lookup_build(TEST_ORG, &template_name, &lookup_key)
        .await?;
    assert_eq!(recorded.map(|job| job.daemon_job_id), Some(job_id));
    Ok(())
}

#[rstest]
#[tokio::test]
async fn submit_template_build_fails_closed_on_policy_error_and_unacknowledged_default(
    #[future] template_controller_fixture: TestDbResult<TemplateControllerFixture>,
) -> TestDbResult<()> {
    use pplx_space_runtime_environment_policy_store::{
        PolicyChange, PolicyChangeReason, set_default,
    };

    let fixture = template_controller_fixture.await?;
    let pool = &fixture._db.pool;
    let default_env: EnvironmentReference = format!("sha256:{}", "3".repeat(64)).parse()?;
    let mut tx = pool.begin().await?;
    set_default(
        &mut *tx,
        default_env,
        &PolicyChange {
            actor: None,
            reason: PolicyChangeReason::new("test default")?,
        },
    )
    .await?;
    tx.commit().await?;

    let make_submission = || TemplateBuildSubmission {
        environment: None,
        target: TemplateBuildTarget::System(SystemTemplate::Seed),
        client_build_id: None,
        recipe: build_proto::Recipe::default(),
        force: false,
        publish_tags: vec![],
        client: ClientContext::default(),
        org_id: TEST_ORG,
    };

    // An older builder that rejects `recipe: None` fails closed and withdraws the grant.
    let rejected = fixture
        .controller
        .submit_template_build_with(make_submission(), |request| {
            assert!(request.recipe.is_none() && request.environment.is_some());
            std::future::ready(Err(TemplateBuildAttemptError::Rpc(
                tonic::Status::invalid_argument("recipe is required"),
            )))
        })
        .await
        .expect_err("legacy builder rejection must surface an error");
    assert!(matches!(
        rejected,
        TemplateBuildSubmitError::MaybeAccepted { job_id: None, .. }
    ));
    assert!(
        pplx_space_template_store::test_support::system_publication_grants(pool)
            .await?
            .is_empty(),
        "rejected build must withdraw its publication grant"
    );

    // A builder that accepts without echoing the resolved default fails closed.
    let (job_id, unacknowledged) = accepted_build(Some(fixture.builder_node_id));
    let mismatch = fixture
        .controller
        .submit_template_build_with(make_submission(), |_| {
            std::future::ready(Ok(unacknowledged))
        })
        .await
        .expect_err("omitted environment acknowledgement must fail closed");
    assert!(matches!(
        mismatch,
        TemplateBuildSubmitError::MaybeAccepted { job_id: Some(id), .. } if id == job_id
    ));

    // A missing policy row fails closed before creating grants or calling the builder.
    sqlx::query(sql!("DELETE FROM runtime_environment_policy"))
        .execute(pool)
        .await?;
    let mut dispatched = false;
    let policy_err = fixture
        .controller
        .submit_template_build_with(make_submission(), |_| {
            dispatched = true;
            std::future::ready(Ok(accepted_build(Some(fixture.builder_node_id)).1))
        })
        .await
        .expect_err("missing policy row must fail closed");
    assert!(!dispatched, "policy failure must abort before dispatch");
    assert!(matches!(
        policy_err,
        TemplateBuildSubmitError::NotAccepted(error)
            if error.status() == axum::http::StatusCode::INTERNAL_SERVER_ERROR
    ));
    Ok(())
}

#[rstest]
#[tokio::test]
async fn submit_template_build_handles_pinned_guest_kernel_recipes_by_default_capability(
    #[future] template_controller_fixture: TestDbResult<TemplateControllerFixture>,
) -> TestDbResult<()> {
    use pplx_space_cpu_arch::Arch;
    use pplx_space_execution_catalog::catalog::CompiledEnvironment;
    use pplx_space_runtime_environment_policy_store::{
        PolicyChange, PolicyChangeReason, set_default,
    };

    let fixture = template_controller_fixture.await?;
    let pool = &fixture._db.pool;
    let catalog = CompiledEnvironment::for_architecture(Arch::X86_64)?;
    let e0 = catalog
        .iter()
        .find(|entry| entry.name() == "e0")
        .unwrap()
        .definition()
        .reference();
    let e1 = catalog
        .iter()
        .find(|entry| entry.name() == "fc-1.17.0-linux-6.1.155")
        .unwrap()
        .definition()
        .reference();

    let pinned_recipe = || {
        build_proto::Recipe {
        origin: Some(build_proto::recipe::Origin {
            kind: Some(build_proto::recipe::origin::Kind::PinnedFromScratch(
                build_proto::recipe::origin::PinnedFromScratch {
                    source: None,
                    guest_kernel: Some(build_proto::recipe::origin::GuestKernel {
                        version: "vmlinux-6.1.155-bpf-modsig".to_string(),
                        digest: "sha256:15ea4431a450eedbfcb4b4d3d85dd8e941b829a0606db6cd0e0167530421f933"
                            .to_string(),
                    }),
                },
            )),
        }),
        ..Default::default()
    }
    };
    let change = PolicyChange {
        actor: None,
        reason: PolicyChangeReason::new("test pinned default")?,
    };

    // Cluster default = E0 (disallows pinned custom kernels): unbound submission
    // stays unbound so the custom kernel pin is neither rejected nor dropped.
    let mut tx = pool.begin().await?;
    set_default(&mut *tx, e0, &change).await?;
    tx.commit().await?;
    let mut seen_e0_default: Option<StartBuildRequest> = None;
    let (_, response) = accepted_build(Some(fixture.builder_node_id));
    fixture
        .controller
        .submit_template_build_with(
            TemplateBuildSubmission {
                environment: None,
                target: TemplateBuildTarget::System(SystemTemplate::Seed),
                client_build_id: None,
                recipe: pinned_recipe(),
                force: false,
                publish_tags: vec![],
                client: ClientContext::default(),
                org_id: TEST_ORG,
            },
            |request| {
                seen_e0_default = Some(request);
                std::future::ready(Ok(response))
            },
        )
        .await?;
    let req = seen_e0_default.expect("request dispatched");
    assert!(req.environment.is_none());
    assert!(req.recipe.as_ref().is_some_and(recipe_pins_guest_kernel));

    // Cluster default = E1 (allows pinned custom kernels): unbound submission
    // binds to E1 while preserving the custom kernel pin.
    let mut tx = pool.begin().await?;
    set_default(&mut *tx, e1, &change).await?;
    tx.commit().await?;
    let mut seen_e1_default: Option<StartBuildRequest> = None;
    let (_, mut response) = accepted_build(Some(fixture.builder_node_id));
    response.environment = Some(e1.to_string());
    let recorded = fixture
        .controller
        .submit_template_build_with(
            TemplateBuildSubmission {
                environment: None,
                target: TemplateBuildTarget::System(SystemTemplate::Seed),
                client_build_id: None,
                recipe: pinned_recipe(),
                force: false,
                publish_tags: vec![],
                client: ClientContext::default(),
                org_id: TEST_ORG,
            },
            |request| {
                seen_e1_default = Some(request);
                std::future::ready(Ok(response))
            },
        )
        .await?;
    assert_eq!(
        recorded.environment.as_deref(),
        Some(e1.to_string().as_str())
    );
    let req = seen_e1_default.expect("request dispatched");
    assert!(req.recipe.is_none());
    let bound = req.environment.expect("bound to E1");
    assert_eq!(bound.reference, e1.to_string());
    assert!(bound.recipe.as_ref().is_some_and(recipe_pins_guest_kernel));

    // Explicit Some(E0) is preserved verbatim regardless of recipe pin.
    let mut seen_explicit: Option<StartBuildRequest> = None;
    let (_, mut response) = accepted_build(Some(fixture.builder_node_id));
    response.environment = Some(e0.to_string());
    fixture
        .controller
        .submit_template_build_with(
            TemplateBuildSubmission {
                environment: Some(e0),
                target: TemplateBuildTarget::System(SystemTemplate::Seed),
                client_build_id: None,
                recipe: pinned_recipe(),
                force: false,
                publish_tags: vec![],
                client: ClientContext::default(),
                org_id: TEST_ORG,
            },
            |request| {
                seen_explicit = Some(request);
                std::future::ready(Ok(response))
            },
        )
        .await?;
    let req = seen_explicit.expect("request dispatched");
    assert_eq!(
        req.environment.as_ref().map(|e| e.reference.as_str()),
        Some(e0.to_string().as_str())
    );
    Ok(())
}

#[rstest]
#[tokio::test]
async fn submit_template_build_derived_from_custom_kernel_base_respects_default_capability(
    #[future] template_controller_fixture: TestDbResult<TemplateControllerFixture>,
) -> TestDbResult<()> {
    use pplx_space_content_digest::Digest;
    use pplx_space_cpu_arch::Arch;
    use pplx_space_execution_catalog::catalog::CompiledEnvironment;
    use pplx_space_execution_spec::ExecutionMetadata;
    use pplx_space_runtime_environment_policy_store::{
        PolicyChange, PolicyChangeReason, set_default,
    };

    let fixture = template_controller_fixture.await?;
    let pool = &fixture._db.pool;
    let catalog = CompiledEnvironment::for_architecture(Arch::X86_64)?;
    let e0_entry = catalog.iter().find(|entry| entry.name() == "e0").unwrap();
    let e1_entry = catalog
        .iter()
        .find(|entry| entry.name() == "fc-1.17.0-linux-6.1.155")
        .unwrap();
    let e0 = e0_entry.definition().reference();
    let e1 = e1_entry.definition().reference();

    // Seed a custom-kernel base release (like bundled `seed` with BPF kernel)
    // and a stock E0 base release.
    let stock_e0 = e0_entry.definition().execution_requirements()?;
    let mut custom_kernel = stock_e0.components()[0].clone();
    custom_kernel.version = Some("vmlinux-6.1.155-bpf-modsig".parse()?);
    custom_kernel.digest = Some(Digest::sha256([0x42; 32]));
    custom_kernel.format = None;
    let custom_seed_exec = ExecutionMetadata::new(
        stock_e0.runtime().clone(),
        stock_e0.guest(),
        stock_e0.state_format().cloned(),
        vec![custom_kernel],
    )?;

    insert_org_specific_template(pool, "custom-seed", TEST_ORG.as_uuid()).await?;
    let custom_hash = format!("sha256:{}", "c".repeat(64));
    let custom_release_id = insert_release(pool, "custom-seed", &custom_hash).await?;
    insert_tag(pool, "custom-seed", custom_release_id, "latest").await?;
    sqlx::query(sql!(
        "UPDATE template_releases SET execution_metadata = $2 WHERE id = $1"
    ))
    .bind(custom_release_id)
    .bind(serde_json::to_value(&custom_seed_exec)?)
    .execute(pool)
    .await?;

    insert_org_specific_template(pool, "stock-seed", TEST_ORG.as_uuid()).await?;
    let stock_hash = format!("sha256:{}", "d".repeat(64));
    let stock_release_id = insert_release(pool, "stock-seed", &stock_hash).await?;
    insert_tag(pool, "stock-seed", stock_release_id, "latest").await?;
    sqlx::query(sql!(
        "UPDATE template_releases SET execution_metadata = $2 WHERE id = $1"
    ))
    .bind(stock_release_id)
    .bind(serde_json::to_value(&stock_e0)?)
    .execute(pool)
    .await?;

    insert_org_specific_template(pool, "missing-meta-seed", TEST_ORG.as_uuid()).await?;
    let missing_hash = format!("sha256:{}", "e".repeat(64));
    let missing_release_id = insert_release(pool, "missing-meta-seed", &missing_hash).await?;
    insert_tag(pool, "missing-meta-seed", missing_release_id, "latest").await?;

    let derived_recipe = |base: &str| build_proto::Recipe {
        origin: Some(build_proto::recipe::Origin {
            kind: Some(build_proto::recipe::origin::Kind::FromTemplate(
                build_proto::recipe::origin::FromTemplate {
                    base: base.to_string(),
                },
            )),
        }),
        ..Default::default()
    };
    let change = PolicyChange {
        actor: None,
        reason: PolicyChangeReason::new("test derived default")?,
    };

    // Cluster default = E0: derived build from custom-kernel base stays unbound,
    // while derived build from stock E0 base binds to E0.
    let mut tx = pool.begin().await?;
    set_default(&mut *tx, e0, &change).await?;
    tx.commit().await?;

    let mut seen_custom_on_e0: Option<StartBuildRequest> = None;
    let (_, response) = accepted_build(Some(fixture.builder_node_id));
    fixture
        .controller
        .submit_template_build_with(
            TemplateBuildSubmission {
                environment: None,
                target: TemplateBuildTarget::System(SystemTemplate::CodeRuntime),
                client_build_id: None,
                recipe: derived_recipe("custom-seed:latest"),
                force: false,
                publish_tags: vec![],
                client: ClientContext::default(),
                org_id: TEST_ORG,
            },
            |request| {
                seen_custom_on_e0 = Some(request);
                std::future::ready(Ok(response))
            },
        )
        .await?;
    let req = seen_custom_on_e0.expect("custom-base request dispatched");
    assert!(req.environment.is_none());
    assert!(req.recipe.is_some());

    let mut seen_stock_on_e0: Option<StartBuildRequest> = None;
    let (_, mut response) = accepted_build(Some(fixture.builder_node_id));
    response.environment = Some(e0.to_string());
    fixture
        .controller
        .submit_template_build_with(
            TemplateBuildSubmission {
                environment: None,
                target: TemplateBuildTarget::System(SystemTemplate::CodeRuntime),
                client_build_id: None,
                recipe: derived_recipe("stock-seed:latest"),
                force: false,
                publish_tags: vec![],
                client: ClientContext::default(),
                org_id: TEST_ORG,
            },
            |request| {
                seen_stock_on_e0 = Some(request);
                std::future::ready(Ok(response))
            },
        )
        .await?;
    let req = seen_stock_on_e0.expect("stock-base request dispatched");
    assert_eq!(
        req.environment.as_ref().map(|e| e.reference.as_str()),
        Some(e0.to_string().as_str())
    );

    let mut seen_missing_meta_on_e0: Option<StartBuildRequest> = None;
    let (_, response) = accepted_build(Some(fixture.builder_node_id));
    fixture
        .controller
        .submit_template_build_with(
            TemplateBuildSubmission {
                environment: None,
                target: TemplateBuildTarget::System(SystemTemplate::CodeRuntime),
                client_build_id: None,
                recipe: derived_recipe("missing-meta-seed:latest"),
                force: false,
                publish_tags: vec![],
                client: ClientContext::default(),
                org_id: TEST_ORG,
            },
            |request| {
                seen_missing_meta_on_e0 = Some(request);
                std::future::ready(Ok(response))
            },
        )
        .await?;
    let req = seen_missing_meta_on_e0.expect("missing-meta-base request dispatched");
    assert!(req.environment.is_none());
    assert!(req.recipe.is_some());

    // Cluster default = E1: derived build from custom-kernel base binds to E1.
    let mut tx = pool.begin().await?;
    set_default(&mut *tx, e1, &change).await?;
    tx.commit().await?;

    let mut seen_custom_on_e1: Option<StartBuildRequest> = None;
    let (_, mut response) = accepted_build(Some(fixture.builder_node_id));
    response.environment = Some(e1.to_string());
    fixture
        .controller
        .submit_template_build_with(
            TemplateBuildSubmission {
                environment: None,
                target: TemplateBuildTarget::System(SystemTemplate::CodeRuntime),
                client_build_id: None,
                recipe: derived_recipe("custom-seed:latest"),
                force: false,
                publish_tags: vec![],
                client: ClientContext::default(),
                org_id: TEST_ORG,
            },
            |request| {
                seen_custom_on_e1 = Some(request);
                std::future::ready(Ok(response))
            },
        )
        .await?;
    let req = seen_custom_on_e1.expect("custom-base on E1 dispatched");
    assert_eq!(
        req.environment.as_ref().map(|e| e.reference.as_str()),
        Some(e1.to_string().as_str())
    );
    Ok(())
}
