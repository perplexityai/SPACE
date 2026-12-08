use super::*;

use std::ffi::OsStr;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

use pplx_space_accounts::NodeId;
use pplx_space_credmgr::{
    auth::{ClientService, K8sIdentity},
    in_memory::InMemoryKeyWrapper,
    proto::credential_manager_server::CredentialManagerServer,
    service::CredentialManagerService,
    storage_vend_store::PgStorageVendStore,
    tcp_auth::TcpCallerIdentity,
};
use pplx_space_db_test_fixtures::{SEED_ORG_ID, pg_test_db};
use pplx_space_internal_api_server::ClusterApiService;
use pplx_space_net_common::NetworkPolicyV1;
use pplx_space_node_api_client::proto::cluster_api_server::ClusterApiServer;
use pplx_space_node_model::NodeRole;
use pplx_space_node_registration_store::{K8sNodeRegistration, register_k8s_node};
use pplx_space_rpc_auth::{NodeApiAuthenticatedCaller, build::BuildAuthenticatedCaller};
use pplx_space_template_model::{TemplateDesiredState, TemplateId, TemplateVisibility};
use pplx_space_template_release_store::lookup::{named_release, releases_unowned_or_owned_by};
use pplx_space_template_release_store::registration::{
    fill_execution_metadata, insert_release, insert_storage_location,
};
use pplx_space_template_release_store::{release_subject, storage_locations};
use pplx_space_template_store::build_base_grants;
use pplx_space_template_store::release_tags::current_release_locked;
use pplx_space_template_store::templates::{NewTemplate, insert_if_absent};
use pplx_space_test_env::{TestResult, enter_test_process};
use tokio_stream::wrappers::{TcpListenerStream, UnixListenerStream};
use tokio_util::sync::CancellationToken;
use tonic::{Request, Status, transport::Server};
use uuid::Uuid;

/// Exercise the builder, credential authority and node-scoped catalog together.
/// Authentication handshakes are replaced with admitted builder identities;
/// authorization, status metadata, publication and persistence use real services.
#[test]
fn node_scoped_builder_republishes_private_output_without_uploading() -> TestResult {
    let sockets = tempfile::tempdir()?;
    let credential_endpoint = format!("unix://{}", sockets.path().join("credmgr.sock").display());
    let object_store = std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))?;
    object_store.set_nonblocking(true)?;
    let object_endpoint = format!("http://{}", object_store.local_addr()?);
    if !enter_test_process(&[
        ("SPACE_INTERNAL_RPC_INSECURE_DEV", Some(OsStr::new("true"))),
        (
            "SPACE_CREDMGR_ENDPOINT",
            Some(OsStr::new(&credential_endpoint)),
        ),
        (
            "SPACE_OBJECT_STORE_BUCKET",
            Some(OsStr::new("publication-test")),
        ),
        ("SPACE_OBJECT_STORE_REGION", Some(OsStr::new("us-east-1"))),
        (
            "SPACE_OBJECT_STORE_ENDPOINT",
            Some(OsStr::new(&object_endpoint)),
        ),
        ("SPACE_OBJECT_STORE_STATIC_ACCESS_KEY_ID", None),
        ("SPACE_OBJECT_STORE_STATIC_SECRET_ACCESS_KEY", None),
        ("SPACE_OBJECT_STORE_STATIC_SESSION_TOKEN", None),
    ]) {
        assert!(
            matches!(object_store.accept(), Err(error) if error.kind() == std::io::ErrorKind::WouldBlock),
            "republication must make no object-store connections"
        );
        return Ok(());
    }
    block_on(private_republication())
}

async fn private_republication() -> TestResult {
    let db = pg_test_db().await?;
    let owner = OrgId::from_uuid(SEED_ORG_ID);
    let template = TemplateName::parse("private-output")?;
    let hash = sample_hash();
    let node_id = NodeId::from_uuid(Uuid::now_v7());
    let mut conn = db.pool.acquire().await?;
    register_k8s_node(
        &mut *conn,
        K8sNodeRegistration {
            node_id,
            name: "republication-builder",
            uid: "republication-builder-uid",
            role: NodeRole::Builder,
            address: Some("127.0.0.1"),
            state: "ready",
            manage_state: false,
            instance_id: None,
        },
        |_| {},
    )
    .await?;
    drop(conn);
    let mut output_release = None;
    for name in [template.as_str(), "private-base", "unrelated-private"] {
        insert_if_absent(
            &db.pool,
            NewTemplate {
                id: TemplateId::new(),
                name,
                description: None,
                org_id: Some(owner),
                visibility: TemplateVisibility::OrgSpecific,
                network_policy: &NetworkPolicyV1::deny_all(),
                desired_state: TemplateDesiredState::Present,
            },
        )
        .await?
        .expect("the template is new");
        let mut conn = db.pool.acquire().await?;
        let release = insert_release(&mut *conn, name, "fc", &hash.to_string(), Some(owner), None)
            .await?
            .expect("the release is new");
        drop(conn);
        if name == template.as_str() {
            output_release = Some(release.id);
        }
        insert_storage_location(
            &db.pool,
            release.id,
            Some(owner),
            &format!("s3://original-bucket/templates/{name}/{hash}?region=us-east-1"),
        )
        .await?
        .expect("the release exists");
    }
    let base_grant = Uuid::now_v7();
    build_base_grants::insert(
        &db.pool,
        base_grant,
        &template,
        &TemplateName::parse("private-base")?,
        owner,
    )
    .await?;
    build_base_grants::pin_to_builder(&db.pool, base_grant, node_id).await?;
    let output_release = output_release.expect("the output template has a release");

    let shutdown = CancellationToken::new();
    let _shutdown_on_drop = shutdown.clone().drop_guard();
    let mut servers = tokio::task::JoinSet::new();
    let listener = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).await?;
    let endpoint = format!("http://{}", listener.local_addr()?);
    let cluster_service = ClusterApiServer::with_interceptor(
        ClusterApiService::new(db.pool.clone()),
        |mut request: Request<()>| {
            request
                .extensions_mut()
                .insert(NodeApiAuthenticatedCaller::unprivileged_workload_for_test());
            request
                .extensions_mut()
                .insert(BuildAuthenticatedCaller::trusted_by_configuration());
            Ok(request)
        },
    );
    servers.spawn(
        Server::builder()
            .add_service(cluster_service)
            .serve_with_incoming_shutdown(
                TcpListenerStream::new(listener),
                shutdown.clone().cancelled_owned(),
            ),
    );

    let exchanges = Arc::new(AtomicUsize::new(0));
    let deny = Arc::new(AtomicBool::new(false));
    let observed_exchanges = Arc::clone(&exchanges);
    let deny_exchange = Arc::clone(&deny);
    let authority = CredentialManagerService::new(
        Arc::new(InMemoryKeyWrapper::new()),
        pplx_space_uds_peer_auth::PeerProcessCheckMode::Off,
    )
    .with_storage_vend_store(Arc::new(PgStorageVendStore::new(db.pool.clone().into())));
    let credential_service =
        CredentialManagerServer::with_interceptor(authority, move |mut request: Request<()>| {
            observed_exchanges.fetch_add(1, Ordering::SeqCst);
            if deny_exchange.load(Ordering::SeqCst) {
                return Err(Status::permission_denied("builder authorization revoked"));
            }
            // Use a temporary Unix socket for endpoint isolation while injecting
            // the projected-token identity the builder presents in Kubernetes.
            request
                .extensions_mut()
                .remove::<tonic::transport::server::UdsConnectInfo>();
            request
                .extensions_mut()
                .insert(TcpCallerIdentity::K8sJwt(K8sIdentity::for_test(
                    ClientService::BuildManager,
                )));
            Ok(request)
        });
    let credential_endpoint = std::env::var("SPACE_CREDMGR_ENDPOINT")?;
    let socket = credential_endpoint
        .strip_prefix("unix://")
        .expect("test Unix endpoint");
    let listener = tokio::net::UnixListener::bind(socket)?;
    servers.spawn(
        Server::builder()
            .add_service(credential_service)
            .serve_with_incoming_shutdown(
                UnixListenerStream::new(listener),
                shutdown.clone().cancelled_owned(),
            ),
    );

    let mut client = pplx_space_node_api_client::cluster::connect(endpoint, "test-token").await?;
    let lookup = |name: &str| FindTemplateReleaseByHashRequest {
        environment: None,
        generic_only: false,
        template_name: name.to_owned(),
        hash: hash.to_string(),
        caller_org_id: Some(owner.to_string()),
    };
    client
        .find_template_release_by_hash(lookup("private-base"))
        .await?;
    for name in [template.as_str(), "unrelated-private"] {
        assert_eq!(
            client
                .find_template_release_by_hash(lookup(name))
                .await
                .unwrap_err()
                .code(),
            Code::NotFound
        );
    }

    let artifacts = tempfile::tempdir()?;
    write_ready_compressed_rootfs(artifacts.path());
    let manifest_path = artifacts
        .path()
        .join(TemplateArtifact::Manifest.file_name());
    let mut manifest: serde_json::Value =
        serde_json::from_slice(&tokio::fs::read(&manifest_path).await?)?;
    manifest["schema_version"] = TEMPLATE_MANIFEST_SCHEMA_VERSION.into();
    manifest["execution"] = serde_json::to_value(execution_for(Arch::Aarch64))?;
    tokio::fs::write(manifest_path, serde_json::to_vec(&manifest)?).await?;
    write_metadata(artifacts.path(), Arch::Aarch64);

    // Both populated metadata and legacy NULL must survive a republish whose
    // local manifest differs from the already published artifacts. The
    // release is registered without metadata, and the legacy republish below
    // leaves it so, so the populated case fills it.
    for (tag, stored_execution) in [
        ("republished-legacy", None),
        (
            "republished",
            Some(serde_json::to_value(execution_for(Arch::X86_64))?),
        ),
    ] {
        if let Some(execution) = &stored_execution {
            let mut conn = db.pool.acquire().await?;
            if !fill_execution_metadata(&mut *conn, output_release, execution).await? {
                return Err("the output release already records execution metadata".into());
            }
        }
        let before = stored_release(&db.pool, owner).await?;
        publish_build_from_dir(
            &mut client,
            artifacts.path(),
            &template,
            hash,
            &[tag.to_owned()],
            TemplatePublication::Tenant {
                org: TemplateOrg::new(owner),
                grant: None,
            },
        )
        .await?;
        assert_eq!(stored_release(&db.pool, owner).await?, before);
        let tagged = client
            .find_template_release_by_hash(lookup(template.as_str()))
            .await;
        assert_eq!(
            tagged.unwrap_err().code(),
            Code::NotFound,
            "publishing must not grant read access"
        );
        // `(template_name, tag)` is unique, so the tag naming a release of
        // the hash is the count of one.
        let mut tx = db.pool.begin().await?;
        let tagged_release = current_release_locked(&mut *tx, "private-output", tag).await?;
        tx.rollback().await?;
        let named = match tagged_release {
            Some(release_id) => {
                named_release(
                    &db.pool,
                    release_id,
                    "private-output",
                    Some(&hash.to_string()),
                )
                .await?
            }
            None => None,
        };
        assert!(
            named.is_some(),
            "the new tag must name the existing release"
        );
    }
    assert_eq!(
        exchanges.load(Ordering::SeqCst),
        2,
        "hidden output must reach the real authority"
    );
    assert_eq!(
        client
            .find_template_release_by_hash(lookup("unrelated-private"))
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );

    let before = stored_release(&db.pool, owner).await?;
    deny.store(true, Ordering::SeqCst);
    let error = publish_build_from_dir(
        &mut client,
        artifacts.path(),
        &template,
        hash,
        &["denied".to_owned()],
        TemplatePublication::Tenant {
            org: TemplateOrg::new(owner),
            grant: None,
        },
    )
    .await
    .expect_err("unrelated permission denial must fail publication");
    assert!(
        matches!(error, PublishError::CredentialExchange(CredentialExchangeError::Exchange(status)) if status.code() == Code::PermissionDenied)
    );
    assert_eq!(stored_release(&db.pool, owner).await?, before);
    let mut tx = db.pool.begin().await?;
    let denied_tag = current_release_locked(&mut *tx, "private-output", "denied").await?;
    tx.rollback().await?;
    assert_eq!(denied_tag, None);

    drop(client);
    shutdown.cancel();
    while let Some(result) = servers.join_next().await {
        result??;
    }
    Ok(())
}

/// The one release of `private-output`, a present template `owner` owns:
/// its id, execution metadata and storage locations, by location.
async fn stored_release(
    pool: &sqlx::PgPool,
    owner: OrgId,
) -> TestResult<(Uuid, Option<serde_json::Value>, Vec<String>)> {
    let releases: Vec<_> = releases_unowned_or_owned_by(pool, &[owner])
        .await?
        .into_iter()
        .filter(|release| release.template_name == "private-output")
        .collect();
    let [release] = releases.as_slice() else {
        return Err(format!(
            "expected one private-output release, found {}",
            releases.len()
        )
        .into());
    };
    let subject = release_subject(pool, release.id)
        .await?
        .expect("the listed release exists");
    let mut locations = storage_locations(pool, release.id).await?;
    locations.sort();
    Ok((release.id, subject.execution_metadata, locations))
}
