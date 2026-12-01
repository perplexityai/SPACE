use pplx_space_accounts::{NodeId, OrgId};

use std::convert::Infallible;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

use axum::{
    Router,
    body::{Body, Bytes, to_bytes},
    http::{HeaderMap, Request, header},
    routing::post,
};
use http_body_util::StreamBody;
use hyper::body::Frame;
use pplx_space_db_test_fixtures::TestDb;
use pplx_space_node_api_client::proto::BuildTemplateResponse;
use prost::Message;
use rstest::{fixture, rstest};
use tokio::sync::mpsc;
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use tower::ServiceExt;

use super::*;
use crate::routes::admin::test_fixtures::seed_org;
use crate::{routes::session_auth, user_role::UserRole};

#[test]
fn native_build_config_preserves_reporting_and_default_behavior() {
    use build_proto::recipe::balloon::{FreePageHinting, FreePageReporting, Inflate, Mode};
    for (policy, expected, expected_interval) in [
        (
            serde_json::json!({"mode": "report", "stats_polling_interval_s": 0}),
            Mode::FreePageReporting(FreePageReporting {}),
            0,
        ),
        (
            serde_json::json!({"mode": "hint", "stats_polling_interval_s": 17}),
            Mode::FreePageHinting(FreePageHinting {}),
            17,
        ),
        (
            serde_json::json!({
                "mode": "inflate", "amount_mib": 512,
                "deflate_on_oom": false, "stats_polling_interval_s": 1
            }),
            Mode::Inflate(Inflate {
                amount_mib: 512,
                deflate_on_oom: false,
            }),
            1,
        ),
        (
            serde_json::json!({
                "mode": "inflate", "amount_mib": 1024,
                "deflate_on_oom": true, "stats_polling_interval_s": 65535
            }),
            Mode::Inflate(Inflate {
                amount_mib: 1024,
                deflate_on_oom: true,
            }),
            65535,
        ),
    ] {
        let config = serde_json::from_value::<TemplateBuildConfig>(serde_json::json!({
            "memory_bytes": 17179869184_u64, "balloon": policy
        }))
        .unwrap();
        let wire = template_build_config_proto(config);
        assert_eq!(wire.memory_bytes, Some(17179869184));
        let balloon = wire
            .balloon
            .expect("explicit balloon policy reaches the builder");
        assert_eq!(balloon.mode, Some(expected));
        assert_eq!(balloon.stats_polling_interval_s, expected_interval);
    }
    let defaults = serde_json::from_value::<TemplateBuildConfig>(serde_json::json!({})).unwrap();
    assert!(template_build_config_proto(defaults).balloon.is_none());
}

struct NativeBuildFixture {
    db: TestDb,
    app: Router,
    org_id: OrgId,
    /// The Direct builder every build dispatches to.
    node_id: NodeId,
    /// A builder no build reaches: a tenant grant covers it only while the
    /// grant is pinned to no builder.
    bystander: NodeId,
    job_id: Uuid,
    builds: mpsc::Receiver<build_proto::StartBuildRequest>,
    /// When set, the builder takes each build, then answers `INTERNAL`, as
    /// a builder whose answer was lost after it enqueued the job.
    builder_fails_after_taking: Arc<AtomicBool>,
    /// How many builds have reached the builder, counted before it hands
    /// each to `builds`.
    builder_arrivals: Arc<AtomicUsize>,
    builder_endpoint: String,
    shutdown: CancellationToken,
    tasks: TaskTracker,
}

impl Drop for NativeBuildFixture {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}

#[fixture]
async fn native_build_fixture() -> TestResult<NativeBuildFixture> {
    let db = pg_test_db().await?;
    let org_id = seed_org(&db.pool, "Build Owner", "build-owner").await?;
    pplx_space_accounts_store::clusters::set_cluster_managing_org(&db.pool, org_id)
        .await?
        .ok_or("no cluster row")?;

    let node_id = NodeId::new();
    let job_id = Uuid::now_v7();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    seed_node(
        &db.pool,
        node_id,
        "127.0.0.1",
        pplx_space_node_model::NodeRole::Builder,
        pplx_space_node_model::SubstrateKind::Space,
        "registered",
    )
    .await?;
    seed_direct_registration(
        &db.pool,
        node_id,
        Some("native-build-test"),
        &listener.local_addr()?.to_string(),
    )
    .await?;
    let builder_endpoint = listener.local_addr()?.to_string();
    publish_ready_status(&db.pool, node_id).await?;
    // Registered with no route or status, so no dispatch picks it.
    let bystander = NodeId::new();
    seed_node(
        &db.pool,
        bystander,
        "127.0.0.2",
        pplx_space_node_model::NodeRole::Builder,
        pplx_space_node_model::SubstrateKind::Space,
        "registered",
    )
    .await?;

    // Only the builder RPC is simulated; HTTP auth, routing and job persistence are real.
    let (sender, builds) = mpsc::channel(1);
    let grant_pool = db.pool.clone();
    let builder_fails_after_taking = Arc::new(AtomicBool::new(false));
    let fails = builder_fails_after_taking.clone();
    let builder_arrivals = Arc::new(AtomicUsize::new(0));
    let arrivals = builder_arrivals.clone();
    let builder = Router::new().route(
        "/space.node.api.v1.BuilderApi/BuildTemplate",
        post(move |body: Bytes| {
            let sender = sender.clone();
            let grant_pool = grant_pool.clone();
            let fails = fails.clone();
            let arrivals = arrivals.clone();
            async move {
                assert_eq!(body[0], 0, "the build RPC must be uncompressed");
                let request = build_proto::StartBuildRequest::decode(&body[5..]).unwrap();
                // A fast builder can publish before returning StartBuild. Observe
                // the actual grant here, while dispatch is still in progress.
                if request.org_id.is_none() {
                    let grant = request
                        .system_publication_grant_id
                        .as_deref()
                        .expect("system build carries its pre-dispatch grant")
                        .parse::<Uuid>()
                        .unwrap();
                    let covers =
                        pplx_space_template_store::publication_grants::system_grant_covers(
                            &grant_pool,
                            &TemplateName::parse(request.template_id.as_str()).unwrap(),
                            pplx_space_accounts::SystemPublicationGrantId::from_uuid(grant),
                        )
                        .await
                        .unwrap();
                    assert!(covers, "the grant names {}", request.template_id);
                    assert!(request.tenant_publication_grant_id.is_none());
                } else {
                    assert!(request.system_publication_grant_id.is_none());
                    let grant = request
                        .tenant_publication_grant_id
                        .as_deref()
                        .expect("organization build carries its pre-dispatch grant")
                        .parse::<Uuid>()
                        .unwrap();
                    let covers = |builder: NodeId| {
                        let grant_pool = grant_pool.clone();
                        let template = TemplateName::parse(request.template_id.as_str()).unwrap();
                        let org_id = request
                            .org_id
                            .as_deref()
                            .map(|org_id| OrgId::from_uuid(org_id.parse().unwrap()))
                            .unwrap();
                        async move {
                            pplx_space_template_store::publication_grants::tenant_grant_covers(
                                &grant_pool,
                                &pplx_space_template_store::publication_grants::TenantPublication {
                                    grant: pplx_space_accounts::TenantPublicationGrantId::from_uuid(
                                        grant,
                                    ),
                                    template: &template,
                                    org_id,
                                    caller_nodes: &[builder],
                                },
                            )
                            .await
                            .unwrap()
                        }
                    };
                    assert!(
                        covers(node_id).await,
                        "the grant names the build's target and owner"
                    );
                    // Unpinned, it covers any builder; pinned, only its own.
                    assert!(
                        covers(bystander).await,
                        "the accepting builder is not known yet"
                    );
                }
                let environment = request
                    .environment
                    .as_ref()
                    .map(|input| input.reference.clone());
                arrivals.fetch_add(1, Ordering::SeqCst);
                sender.send(request).await.unwrap();
                if fails.load(Ordering::SeqCst) {
                    let mut trailers = HeaderMap::new();
                    trailers.insert("grpc-status", "13".parse().unwrap());
                    trailers.insert("grpc-message", "synthetic lost answer".parse().unwrap());
                    return (
                        [(header::CONTENT_TYPE, "application/grpc")],
                        Body::new(StreamBody::new(tokio_stream::iter([Ok::<_, Infallible>(
                            Frame::trailers(trailers),
                        )]))),
                    );
                }
                let response = BuildTemplateResponse {
                    environment,
                    job_id: job_id.to_string(),
                    builder_node_id: node_id.to_string(),
                }
                .encode_to_vec();
                let mut frame = vec![0];
                frame.extend_from_slice(&(u32::try_from(response.len()).unwrap()).to_be_bytes());
                frame.extend_from_slice(&response);
                let mut trailers = HeaderMap::new();
                trailers.insert("grpc-status", "0".parse().unwrap());
                (
                    [(header::CONTENT_TYPE, "application/grpc")],
                    Body::new(StreamBody::new(tokio_stream::iter([
                        Ok::<_, Infallible>(Frame::data(Bytes::from(frame))),
                        Ok(Frame::trailers(trailers)),
                    ]))),
                )
            }
        }),
    );
    let shutdown = CancellationToken::new();
    let tasks = TaskTracker::new();
    let server_shutdown = shutdown.clone();
    tasks.spawn(async move {
        axum::serve(listener, builder)
            .with_graceful_shutdown(server_shutdown.cancelled_owned())
            .await
            .unwrap();
    });
    let mut state = AppState::from_pools_with_lifecycle(
        db.pool.clone(),
        pplx_space_postgres_pool::CredentialsPool::shared(db.pool.clone()),
        pplx_space_service_lifecycle::DrainSignal::new(),
        shutdown.clone(),
        tasks.clone(),
        None,
        None,
    )
    .await?;
    // A closed builder port refuses each dial at once, so a short retry
    // policy reaches the same refusal as the default one, without its ten
    // seconds of retries.
    state.template_controller = crate::controllers::template::TemplateController::new(
        crate::controllers::substrate::Substrate::from_direct(
            crate::controllers::substrate::direct::DirectSubstrate::new(db.pool.clone())
                .with_builder_connect_retry_policy(pplx_space_common_grpc::GrpcRetryPolicy {
                    max_retries: 1,
                    initial_delay: std::time::Duration::from_millis(10),
                    max_elapsed: std::time::Duration::from_millis(200),
                    ..pplx_space_common_grpc::DEFAULT_TCP_GRPC_CONNECT_RETRY_POLICY
                }),
        ),
        db.pool.clone(),
    );
    let app = session_auth::router(state.clone())
        .merge(crate::routes::admin::shared_host_router(state.clone()))
        .with_state(state);
    Ok(NativeBuildFixture {
        db,
        app,
        org_id,
        node_id,
        bystander,
        job_id,
        builds,
        builder_fails_after_taking,
        builder_arrivals,
        builder_endpoint,
        shutdown,
        tasks,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TemplateOwnership {
    Missing,
    Unknown,
    Caller,
    OtherOrg,
}

#[rstest]
#[case::managing_org_admin(
    UserRole::OrganizationAdmin,
    true,
    false,
    TemplateOwnership::Missing,
    StatusCode::ACCEPTED
)]
#[case::managing_org_member(
    UserRole::Member,
    true,
    false,
    TemplateOwnership::Missing,
    StatusCode::FORBIDDEN
)]
#[case::other_org_admin(
    UserRole::OrganizationAdmin,
    false,
    false,
    TemplateOwnership::Missing,
    StatusCode::FORBIDDEN
)]
#[case::expired_session(
    UserRole::OrganizationAdmin,
    true,
    true,
    TemplateOwnership::Missing,
    StatusCode::UNAUTHORIZED
)]
#[case::owned_template(
    UserRole::OrganizationAdmin,
    true,
    false,
    TemplateOwnership::Caller,
    StatusCode::ACCEPTED
)]
#[case::unowned_template(
    UserRole::OrganizationAdmin,
    true,
    false,
    TemplateOwnership::Unknown,
    StatusCode::ACCEPTED
)]
#[case::foreign_template(
    UserRole::OrganizationAdmin,
    true,
    false,
    TemplateOwnership::OtherOrg,
    StatusCode::CONFLICT
)]
#[tokio::test]
async fn native_build_session_ownership(
    #[future] native_build_fixture: TestResult<NativeBuildFixture>,
    #[values(None, Some(SystemTemplate::Seed), Some(SystemTemplate::CodeRuntime))] system: Option<
        SystemTemplate,
    >,
    #[case] role: UserRole,
    #[case] managing_org: bool,
    #[case] expired: bool,
    #[case] template_ownership: TemplateOwnership,
    #[case] expected_status: StatusCode,
) -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let mut fixture = native_build_fixture.await?;
    let template = system.map_or("native-session-build", SystemTemplate::as_str);
    let seed_hash = format!("sha256:{}", "a".repeat(64));
    if system == Some(SystemTemplate::CodeRuntime) {
        let seed = TemplateName::parse("seed")?;
        insert_template(&fixture.db.pool, &seed).await?;
        register_release(&fixture.db.pool, &seed, &seed_hash, None).await?;
    }
    let user_org = if managing_org {
        fixture.org_id
    } else {
        OrgId::from_uuid(pplx_space_db_test_fixtures::SEED_ORG_ID)
    };
    let template_owner = match template_ownership {
        TemplateOwnership::Missing => None,
        TemplateOwnership::Unknown => Some(None),
        TemplateOwnership::Caller => Some(Some(user_org)),
        TemplateOwnership::OtherOrg => Some(Some(OrgId::from_uuid(
            pplx_space_db_test_fixtures::SEED_ORG_ID,
        ))),
    };
    if let Some(owner) = template_owner {
        insert_template_owned_by(&fixture.db.pool, &TemplateName::parse(template)?, owner).await?;
    }
    let password = Uuid::now_v7().to_string();
    let password_hash = tokio::task::spawn_blocking({
        let password = password.clone();
        move || crate::auth::hash_password(&password)
    })
    .await??;
    let user = pplx_space_accounts_store::users::create_user(
        &fixture.db.pool,
        pplx_space_accounts_store::NewUser {
            id: pplx_space_accounts::UserId::new(),
            email: "native-builder@example.com".to_owned(),
            password_hash,
            display_name: "Native Builder".to_owned(),
            org_id: user_org,
            role,
        },
    )
    .await?;
    let login = fixture
        .app
        .clone()
        .oneshot(
            Request::post("/auth/v1/sessions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::json!({
                        "email": "native-builder@example.com", "password": password
                    })
                    .to_string(),
                ))?,
        )
        .await?;
    assert_eq!(login.status(), StatusCode::OK);
    let login: serde_json::Value =
        serde_json::from_slice(&to_bytes(login.into_body(), usize::MAX).await?)?;
    let mut token = login["token"]
        .as_str()
        .expect("login returns a session token")
        .to_owned();
    if expired {
        // A session of the user's that ran out a second ago.
        let (expired_token, token_hash) = crate::auth::generate_session_token();
        pplx_space_accounts_store::sessions::create_session(
            &fixture.db.pool,
            pplx_space_accounts_store::NewSession {
                id: Uuid::now_v7(),
                user_id: user.id,
                token_hash: &token_hash,
                ttl_seconds: -1,
            },
        )
        .await?;
        token = expired_token;
    }

    if let Some(template) = system
        && expected_status == StatusCode::ACCEPTED
    {
        let response = fixture
            .app
            .clone()
            .oneshot(
                Request::post(format!("/admin/api/v1/templates/{template}/builds"))
                    .header(header::AUTHORIZATION, format!("Bearer {token}"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        scratch_template_build_request_json(KERNEL_VERSION, KERNEL_DIGEST)
                            .to_string(),
                    ))?,
            )
            .await?;

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert!(
            fixture.builds.try_recv().is_err(),
            "reserved names must not reach the builder through ordinary builds"
        );
    }

    let response = fixture
        .app
        .clone()
        .oneshot(
            Request::post(match system {
                Some(template) => format!("/admin/api/v1/system-templates/{template}/builds"),
                None => "/admin/api/v1/templates/native-session-build/builds".to_string(),
            })
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(match system {
                Some(SystemTemplate::Seed) => "{}".to_string(),
                Some(SystemTemplate::CodeRuntime) => {
                    serde_json::json!({"base": format!("seed@{seed_hash}")}).to_string()
                }
                None => {
                    scratch_template_build_request_json(KERNEL_VERSION, KERNEL_DIGEST).to_string()
                }
            }))?,
        )
        .await?;

    let status = response.status();
    let body = to_bytes(response.into_body(), usize::MAX).await?;
    let build = fixture.builds.try_recv().ok();
    if expected_status != StatusCode::ACCEPTED {
        assert!(
            build.is_none(),
            "rejected builds must not reach the builder"
        );
    }
    assert_eq!(
        status,
        expected_status,
        "{}",
        String::from_utf8_lossy(&body)
    );
    let template_name = TemplateName::parse(template)?;
    // Every job row of the template, with or without a job id: no store
    // read lists them all.
    let jobs: Vec<(Option<OrgId>, String)> = sqlx::query_as(sql!(
        "SELECT org_id, build_id FROM template_build_jobs WHERE template_id = $1"
    ))
    .bind(template)
    .fetch_all(&fixture.db.pool)
    .await?;
    if expected_status == StatusCode::ACCEPTED {
        let request = build.expect("accepted build must reach the builder");
        let request_tenant_grant = request
            .tenant_publication_grant_id
            .as_deref()
            .map(str::parse::<Uuid>)
            .transpose()?;
        assert_eq!(
            request.org_id,
            system.is_none().then(|| user_org.to_string())
        );
        if let Some(template) = system {
            let grant = request
                .system_publication_grant_id
                .as_deref()
                .expect("system build grant")
                .parse::<Uuid>()?;
            let retained = pplx_space_template_store::publication_grants::system_grant_covers(
                &fixture.db.pool,
                &TemplateName::parse(template.as_str())?,
                pplx_space_accounts::SystemPublicationGrantId::from_uuid(grant),
            )
            .await?;
            assert!(
                retained,
                "successful dispatch retains its publication grant"
            );
            assert_eq!(request.template_id, template.as_str());
            assert!(request.options.as_ref().unwrap().publish_tags.is_empty());
            let Some(recipe) = request.recipe else {
                panic!("inline embedded recipe")
            };
            let origin = recipe.origin.and_then(|origin| origin.kind);
            match template {
                SystemTemplate::Seed => assert!(matches!(
                    origin,
                    Some(build_proto::recipe::origin::Kind::PinnedFromScratch(_))
                )),
                SystemTemplate::CodeRuntime => {
                    let Some(build_proto::recipe::origin::Kind::FromTemplate(base)) = origin else {
                        panic!("code-runtime must build from seed")
                    };
                    assert_eq!(base.base, format!("seed@{seed_hash}"));
                }
            }
        }
        if system.is_none() {
            let grant = request_tenant_grant.expect("organization build grant");
            let covers = |builder: NodeId| {
                let pool = &fixture.db.pool;
                let template = &template_name;
                async move {
                    pplx_space_template_store::publication_grants::tenant_grant_covers(
                        pool,
                        &pplx_space_template_store::publication_grants::TenantPublication {
                            grant: pplx_space_accounts::TenantPublicationGrantId::from_uuid(grant),
                            template,
                            org_id: user_org,
                            caller_nodes: &[builder],
                        },
                    )
                    .await
                }
            };
            assert!(
                covers(fixture.node_id).await?,
                "the grant still covers the builder that accepted the build"
            );
            // Unpinned, the grant would cover the bystander builder too.
            assert!(
                !covers(fixture.bystander).await?,
                "an accepted build's publication grant is pinned to its builder"
            );
        }
        assert_eq!(jobs, vec![(Some(user_org), fixture.job_id.to_string())]);
        let response: serde_json::Value = serde_json::from_slice(&body)?;
        assert_eq!(response["job_id"], fixture.job_id.to_string());
    } else {
        assert!(jobs.is_empty(), "rejected builds must not create job rows");
    }
    fixture.shutdown.cancel();
    fixture.tasks.close();
    fixture.tasks.wait().await;
    fixture.db.pool.close().await;
    Ok(())
}

/// A replayed system build with the same `Idempotency-Key` and body returns
/// the original job without reaching the builder again; the same key with a
/// different body is refused. The key is committed before dispatch, so neither
/// a failed record write nor a client that disconnects mid-dispatch lets a
/// replay start a second job.
#[rstest]
#[tokio::test]
async fn a_system_build_replay_with_its_idempotency_key_starts_one_job(
    #[future] native_build_fixture: TestResult<NativeBuildFixture>,
    #[values(false, true)] explicit_pair: bool,
) -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let mut fixture = native_build_fixture.await?;
    let token = build_admin_token(&fixture).await?;
    let reference = "sha256:6e97c03b2523af6cc7b8e67bcde3fd89cf756c1958b10c24472aeadd68a32e0a";
    let build = |key: &'static str, mut body: serde_json::Value| {
        if explicit_pair && body.get("environment").is_none() {
            body["environment"] = serde_json::json!(reference);
        }
        post_system_build(fixture.app.clone(), token.clone(), key, body)
    };

    let mut body = serde_json::json!({ "publish_tags": ["candidate"] });
    if explicit_pair {
        body["environment"] = serde_json::json!(reference);
    }
    let (status, first) = build(KEY, body.clone()).await?;
    assert_eq!(status, StatusCode::ACCEPTED, "{first}");
    let submitted = fixture
        .builds
        .try_recv()
        .expect("the first build dispatches");
    if explicit_pair {
        assert!(submitted.recipe.is_none());
        let selected = submitted.environment.expect("pair forwarded to builder");
        assert_eq!(selected.reference, reference);
        let origin = selected.recipe.unwrap().origin.unwrap().kind.unwrap();
        assert!(matches!(
            origin,
            build_proto::recipe::origin::Kind::FromScratch(_)
        ));
    } else {
        assert!(submitted.environment.is_none());
        assert!(submitted.recipe.is_some());
    }
    assert_eq!(first["job_id"], fixture.job_id.to_string());

    let (status, replay) = build(KEY, body.clone()).await?;
    assert_eq!(status, StatusCode::ACCEPTED, "{replay}");
    assert_eq!(replay, first);
    assert!(
        fixture.builds.try_recv().is_err(),
        "a replay must not start a second build"
    );
    if explicit_pair {
        body["environment"] = serde_json::json!(format!("sha256:{}", "2".repeat(64)));
        let (status, conflict) = build(KEY, body).await?;
        assert_eq!(status, StatusCode::CONFLICT, "{conflict}");
        assert!(
            fixture.builds.try_recv().is_err(),
            "changing only the pair must not dispatch"
        );
    }

    let (status, conflict) = build(KEY, serde_json::json!({ "force": true })).await?;
    assert_eq!(status, StatusCode::CONFLICT, "{conflict}");
    assert!(
        fixture.builds.try_recv().is_err(),
        "a refused replay must not reach the builder"
    );

    // The build is accepted, but recording its job fails.
    sqlx::query(sql!(
        "CREATE FUNCTION fail_reservation_completion() RETURNS trigger
         LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'synthetic record write failure'; END $$"
    ))
    .execute(&fixture.db.pool)
    .await?;
    sqlx::query(sql!(
        "CREATE TRIGGER fail_reservation_completion
         BEFORE UPDATE ON public_idempotency_records FOR EACH ROW
         WHEN (NEW.idempotency_key = 'synthetic-build-key-2')
         EXECUTE FUNCTION fail_reservation_completion()"
    ))
    .execute(&fixture.db.pool)
    .await?;
    let (status, accepted) = build(UNRECORDED, serde_json::json!({})).await?;
    assert_eq!(status, StatusCode::ACCEPTED, "{accepted}");
    assert!(fixture.builds.try_recv().is_ok(), "the build dispatches");
    let (status, in_progress) = build(UNRECORDED, serde_json::json!({})).await?;
    assert_eq!(status, StatusCode::CONFLICT, "{in_progress}");
    assert_eq!(in_progress["retryable"], true, "{in_progress}");
    sqlx::query(sql!(
        "ALTER TABLE public_idempotency_records DISABLE TRIGGER fail_reservation_completion"
    ))
    .execute(&fixture.db.pool)
    .await?;
    sqlx::query(sql!(
        "UPDATE public_idempotency_records SET created_at = created_at - INTERVAL '1 hour'
         WHERE idempotency_key = 'synthetic-build-key-2'"
    ))
    .execute(&fixture.db.pool)
    .await?;
    let (status, unknown) = build(UNRECORDED, serde_json::json!({})).await?;
    assert_eq!(status, StatusCode::CONFLICT, "{unknown}");
    assert_eq!(unknown["retryable"], false, "{unknown}");
    assert_eq!(unknown["details"][0]["key"], "reserved_at", "{unknown}");
    assert!(
        fixture.builds.try_recv().is_err(),
        "a replay of an unrecorded build must not start another"
    );

    // The client disconnects while the builder is still answering. The
    // builder's channel holds one undelivered build, so its next send waits
    // until this test takes it.
    let (status, held) = build(HELD, serde_json::json!({ "force": true })).await?;
    assert_eq!(status, StatusCode::ACCEPTED, "{held}");
    let arrived = fixture.builder_arrivals.load(Ordering::SeqCst);
    let request = tokio::spawn(build(DISCONNECTED, serde_json::json!({})));
    tokio::time::timeout(Duration::from_secs(30), async {
        while fixture.builder_arrivals.load(Ordering::SeqCst) == arrived {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await?;
    request.abort();
    assert!(request.await.unwrap_err().is_cancelled());
    fixture.builds.recv().await.expect("the held build");
    tokio::time::timeout(Duration::from_secs(30), fixture.builds.recv())
        .await?
        .expect("the disconnected request's dispatch reaches the builder");
    let replay = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let (status, body) = build(DISCONNECTED, serde_json::json!({})).await?;
            if status != StatusCode::CONFLICT {
                return TestResult::Ok((status, body));
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await??;
    assert_eq!(replay.0, StatusCode::ACCEPTED, "{}", replay.1);
    assert_eq!(replay.1["job_id"], fixture.job_id.to_string());
    assert!(
        fixture.builds.try_recv().is_err(),
        "the replay must not start a second build"
    );
    Ok(())
}

const KEY: &str = "synthetic-build-key-1";
const UNRECORDED: &str = "synthetic-build-key-2";
const HELD: &str = "synthetic-build-key-3";
const DISCONNECTED: &str = "synthetic-build-key-4";

/// How a system build's dispatch fails.
#[derive(Clone, Copy, Debug)]
enum DispatchFailure {
    /// The builder takes the build, then its answer is lost.
    LostAnswer,
    /// The builder accepts, and recording its job fails.
    UnrecordedJob,
    /// The builder's bearer token cannot be read.
    NoCredential,
    /// The builder refuses the connection.
    Refused,
}

/// A build whose dispatch fails keeps its key while the builder may have
/// taken it, so no replay starts a second job, and frees it when the builder
/// certainly did not.
#[rstest]
#[tokio::test]
async fn a_failed_system_build_frees_its_key_only_if_the_builder_did_not_take_it(
    #[future] native_build_fixture: TestResult<NativeBuildFixture>,
    #[values(
        DispatchFailure::LostAnswer,
        DispatchFailure::UnrecordedJob,
        DispatchFailure::NoCredential,
        DispatchFailure::Refused
    )]
    failure: DispatchFailure,
) -> TestResult {
    if !crate::test_support::enter_sim_worker_process_with_owned_token_files() {
        return Ok(());
    }
    let mut fixture = native_build_fixture.await?;
    let token = build_admin_token(&fixture).await?;
    let build = |key: &'static str| {
        post_system_build(
            fixture.app.clone(),
            token.clone(),
            key,
            serde_json::json!({}),
        )
    };

    match failure {
        DispatchFailure::LostAnswer => {
            // The builder takes the build, then its answer is an error.
            fixture
                .builder_fails_after_taking
                .store(true, Ordering::SeqCst);
            let (status, body) = build("synthetic-lost-answer").await?;
            assert!(status.is_server_error(), "{status} {body}");
            assert!(
                fixture.builds.try_recv().is_ok(),
                "the build reached the builder"
            );
            // Nothing will complete the record, so the replay says the outcome is
            // unknown at once rather than asking for a retry.
            let (status, replay) = build("synthetic-lost-answer").await?;
            assert_eq!(status, StatusCode::CONFLICT, "{replay}");
            assert_eq!(replay["retryable"], false, "{replay}");
            assert!(
                fixture.builds.try_recv().is_err(),
                "a replay of a build the builder may have taken must not start another"
            );
            fixture
                .builder_fails_after_taking
                .store(false, Ordering::SeqCst);
        }
        DispatchFailure::UnrecordedJob => {
            // The builder accepts, and recording its job fails: the replay names the job.
            sqlx::query(sql!(
                "CREATE FUNCTION fail_build_job_record() RETURNS trigger
                 LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'synthetic job record failure'; END $$"
            ))
            .execute(&fixture.db.pool)
            .await?;
            sqlx::query(sql!(
                "CREATE TRIGGER fail_build_job_record BEFORE INSERT ON template_build_jobs
                 FOR EACH ROW EXECUTE FUNCTION fail_build_job_record()"
            ))
            .execute(&fixture.db.pool)
            .await?;
            let (status, body) = build("synthetic-unrecorded-job").await?;
            assert!(status.is_server_error(), "{status} {body}");
            assert!(
                fixture.builds.try_recv().is_ok(),
                "the build reached the builder"
            );
            sqlx::query(sql!(
                "DROP TRIGGER fail_build_job_record ON template_build_jobs"
            ))
            .execute(&fixture.db.pool)
            .await?;
            let (status, replay) = build("synthetic-unrecorded-job").await?;
            assert_eq!(status, StatusCode::CONFLICT, "{replay}");
            assert_eq!(replay["retryable"], false, "{replay}");
            assert!(
                replay["details"]
                    .as_array()
                    .expect("details")
                    .iter()
                    .any(|detail| detail["key"] == "job_id"
                        && detail["value"] == fixture.job_id.to_string()),
                "{replay}"
            );
            assert!(
                fixture.builds.try_recv().is_err(),
                "a replay of an unrecorded job must not start another"
            );
        }
        DispatchFailure::NoCredential => {
            // The builder's bearer token cannot be read, so the call is not made:
            // the key is freed, and once the token is back the same key builds.
            let token_path = std::path::PathBuf::from(
                std::env::var_os(pplx_space_bearer_token::SpaceBearerToken::NodeApi.path_env())
                    .expect("the test owns the node-api token file"),
            );
            let moved = token_path.with_extension("moved");
            std::fs::rename(&token_path, &moved)?;
            let (status, body) = build("synthetic-no-credential").await?;
            assert!(status.is_server_error(), "{status} {body}");
            assert!(
                fixture.builds.try_recv().is_err(),
                "nothing reached the builder"
            );
            std::fs::rename(&moved, &token_path)?;
            let (status, started) = build("synthetic-no-credential").await?;
            assert_eq!(status, StatusCode::ACCEPTED, "{started}");
            assert!(
                fixture.builds.try_recv().is_ok(),
                "the freed key starts its build"
            );
        }
        DispatchFailure::Refused => {
            // The builder refuses the connection, so nothing was sent: the key is
            // freed, and once the builder is back the same key starts the build.
            let closed = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
            let closed_endpoint = closed.local_addr()?.to_string();
            drop(closed);
            let point_builder_at = |endpoint: String| {
                let pool = fixture.db.pool.clone();
                let node_id = fixture.node_id;
                async move {
                    pplx_space_direct_store::nodes::update_live(
                        &pool,
                        node_id,
                        &pplx_space_direct_store::nodes::NodeDirectUpdate {
                            name: None,
                            node_api_endpoint: Some(&endpoint),
                            metadata: None,
                        },
                    )
                    .await?
                    .ok_or("the builder's registration is gone")?;
                    TestResult::Ok(())
                }
            };
            point_builder_at(closed_endpoint).await?;
            let (status, body) = build("synthetic-refused").await?;
            assert!(status.is_server_error(), "{status} {body}");
            point_builder_at(fixture.builder_endpoint.clone()).await?;
            let (status, started) = build("synthetic-refused").await?;
            assert_eq!(status, StatusCode::ACCEPTED, "{started}");
            assert!(
                fixture.builds.try_recv().is_ok(),
                "the freed key starts its build"
            );
        }
    }
    Ok(())
}

/// A session token for a new administrator of the fixture's managing org.
async fn build_admin_token(fixture: &NativeBuildFixture) -> TestResult<String> {
    let password = Uuid::now_v7().to_string();
    let password_hash = tokio::task::spawn_blocking({
        let password = password.clone();
        move || crate::auth::hash_password(&password)
    })
    .await??;
    let email = format!("replay-builder-{}@example.com", Uuid::now_v7());
    pplx_space_accounts_store::users::create_user(
        &fixture.db.pool,
        pplx_space_accounts_store::NewUser {
            id: pplx_space_accounts::UserId::new(),
            email: email.clone(),
            password_hash,
            display_name: "Replay Builder".to_owned(),
            org_id: fixture.org_id,
            role: UserRole::OrganizationAdmin,
        },
    )
    .await?;
    let login = fixture
        .app
        .clone()
        .oneshot(
            Request::post("/auth/v1/sessions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::json!({ "email": email, "password": password }).to_string(),
                ))?,
        )
        .await?;
    assert_eq!(login.status(), StatusCode::OK);
    let login: serde_json::Value =
        serde_json::from_slice(&to_bytes(login.into_body(), usize::MAX).await?)?;
    Ok(login["token"]
        .as_str()
        .expect("login returns a session token")
        .to_string())
}

/// `POST /admin/api/v1/system-templates/seed/builds` with `key`.
async fn post_system_build(
    app: Router,
    token: String,
    key: &'static str,
    body: serde_json::Value,
) -> TestResult<(StatusCode, serde_json::Value)> {
    let response = app
        .oneshot(
            Request::post("/admin/api/v1/system-templates/seed/builds")
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .header("idempotency-key", key)
                .body(Body::from(body.to_string()))?,
        )
        .await?;
    let status = response.status();
    let body: serde_json::Value =
        serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await?)?;
    Ok((status, body))
}
