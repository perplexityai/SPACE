use super::*;
use pplx_space_accounts::NodeId;
use pplx_space_internal_api_server::ClusterApiService;
use pplx_space_net_common::NetworkPolicyV1;
use pplx_space_node_api_client::proto::cluster_api_server::ClusterApiServer;
use pplx_space_node_model::{NodeRole, SubstrateKind};
use pplx_space_node_registration_store::direct::registry::{RegistryNodeWrite, register_node};
use pplx_space_rpc_auth::build::BuildAuthenticatedCaller;
use pplx_space_sql_locator::sql;
use pplx_space_template_model::{TemplateDesiredState, TemplateId, TemplateVisibility};
use pplx_space_template_release_store::lookup::releases_unowned_or_owned_by;
use pplx_space_template_release_store::release_subject;
use pplx_space_template_store::publication_grants::{insert_tenant, pin_tenant_to_builder};
use pplx_space_template_store::release_tags::current_release_locked;
use pplx_space_template_store::templates::{NewTemplate, insert_if_absent};
use pplx_space_test_env::TestResult;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use tokio_stream::wrappers::TcpListenerStream;
use tokio_util::sync::CancellationToken;
use tonic::{Request, transport::Server};
use uuid::Uuid;

#[rstest::rstest]
#[case::owner("LOCK TABLE templates IN ACCESS EXCLUSIVE MODE")]
#[case::tags("LOCK TABLE template_release_tags IN ACCESS EXCLUSIVE MODE")]
#[case::grant("LOCK TABLE template_tenant_publication_grants IN ACCESS EXCLUSIVE MODE")]
fn builder_completes_same_publication_after_database_lock_releases(
    #[case] lock: &'static str,
) -> TestResult {
    if !pplx_space_test_env::enter_test_process(&[(
        "SPACE_INTERNAL_RPC_INSECURE_DEV",
        Some(std::ffi::OsStr::new("true")),
    )]) {
        return Ok(());
    }
    block_on(async move {
        let db = pplx_space_db_test_fixtures::pg_test_db().await?;
        let owner = OrgId::from_uuid(pplx_space_db_test_fixtures::SEED_ORG_ID);
        let template = TemplateName::parse("retry-output")?;
        let builder = NodeId::from_uuid(Uuid::now_v7());
        let grant = TenantPublicationGrantId::new();
        register_node(
            &db.pool,
            builder,
            &RegistryNodeWrite {
                address: Some("127.0.0.1"),
                role: NodeRole::Builder,
                managed_by: SubstrateKind::Space,
                state: Some("ready"),
                stamp_heartbeat: false,
            },
        )
        .await?;
        insert_if_absent(
            &db.pool,
            NewTemplate {
                id: TemplateId::new(),
                name: template.as_str(),
                description: None,
                org_id: Some(owner),
                visibility: TemplateVisibility::OrgSpecific,
                network_policy: &NetworkPolicyV1::deny_all(),
                desired_state: TemplateDesiredState::Present,
            },
        )
        .await?
        .expect("the template is new");
        insert_tenant(&db.pool, grant, &template, owner).await?;
        pin_tenant_to_builder(&db.pool, grant, builder).await?;
        let service_pool = sqlx::postgres::PgPoolOptions::new()
            .connect_with(
                (*db.pool.connect_options())
                    .clone()
                    .options([("lock_timeout", "100ms")]),
            )
            .await?;
        let mut blocker = db.pool.begin().await?;
        sqlx::query(sqlx::AssertSqlSafe(sql!(lock)))
            .execute(&mut *blocker)
            .await?;
        let attempts = Arc::new(AtomicUsize::new(0));
        let observed = Arc::clone(&attempts);
        let retry = Arc::new(tokio::sync::Notify::new());
        let second_attempt = Arc::clone(&retry);
        let service = ClusterApiServer::with_interceptor(
            ClusterApiService::new(service_pool),
            move |mut request: Request<()>| {
                if observed.fetch_add(1, Ordering::SeqCst) == 1 {
                    second_attempt.notify_one();
                }
                request
                    .extensions_mut()
                    .insert(BuildAuthenticatedCaller::trusted_by_configuration());
                Ok(request)
            },
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = format!("http://{}", listener.local_addr()?);
        let shutdown = CancellationToken::new();
        let _cleanup = shutdown.clone().drop_guard();
        let server = tokio::spawn(
            Server::builder()
                .add_service(service)
                .serve_with_incoming_shutdown(
                    TcpListenerStream::new(listener),
                    shutdown.clone().cancelled_owned(),
                ),
        );
        let mut client =
            pplx_space_node_api_client::cluster::connect(endpoint, "test-token").await?;
        let request = RegisterRequest::Release(Box::new(release_registration_request(
            &template,
            sample_hash(),
            &["latest".into()],
            vec![],
            TemplatePublication::Tenant {
                org: TemplateOrg::new(owner),
                grant: Some(grant),
            },
            None,
        )));
        // Keep the real retry loop; eliminate backoff wall time, not RPC or SQL work.
        let schedule = RegisterRetrySchedule {
            backoff: [Duration::ZERO; 4].iter(),
        };
        let release_lock = async {
            retry.notified().await;
            blocker
                .rollback()
                .await
                .map_err(|error| tonic::Status::internal(error.to_string()))
        };

        tokio::time::timeout(Duration::from_secs(10), async {
            tokio::try_join!(
                register_with_retry_schedule(&mut client, &template, request, schedule),
                release_lock
            )
        })
        .await??;

        assert!(attempts.load(Ordering::SeqCst) >= 2);
        // The template is the owner's and present, so its owner's visible
        // releases are every release of it.
        let releases = releases_unowned_or_owned_by(&db.pool, &[owner])
            .await?
            .into_iter()
            .filter(|release| release.template_name == template.as_str())
            .count();
        // Grant ids are the table's primary key, so recording the same id
        // again succeeds only once the publication consumed the grant.
        let grant_consumed = insert_tenant(&db.pool, grant, &template, owner)
            .await
            .is_ok();
        assert_eq!((releases, grant_consumed), (1, true));
        let mut tx = db.pool.begin().await?;
        let latest_release = current_release_locked(&mut *tx, "retry-output", "latest")
            .await?
            .expect("the publication tags latest");
        tx.rollback().await?;
        let latest = release_subject(&db.pool, latest_release)
            .await?
            .expect("the tagged release exists")
            .hash;
        assert_eq!(latest, sample_hash().to_string());
        shutdown.cancel();
        server.await??;
        Ok(())
    })
}
