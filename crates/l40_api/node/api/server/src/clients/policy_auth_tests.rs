use pplx_space_sandbox_model::SandboxId;

use super::*;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use crate::{
    proto::{
        worker_api_client::WorkerApiClient, worker_api_internal_client::WorkerApiInternalClient,
        worker_api_internal_server::WorkerApiInternalServer, worker_api_server::WorkerApiServer,
    },
    worker::WorkerApiService,
};
use axum::{Router, body::Body, routing::any};
use pplx_space_common_grpc::trace_grpc_client_transport as wrap_grpc_client_channel;
use pplx_space_net_common::{NetworkPolicyV1, proto::PolicyAuthority};
use pplx_space_rpc_auth::{NodeApiAuthConfig, NodeApiAuthLayer, NodeRole};
use pplx_space_sbx_mgr_client::proto as sbx;
use pplx_space_template_mgr_client::proto as tmpl;

use tonic::{Code, Request};
use tower::Layer;

pub(super) const PROJECTED_TOKEN: &str = "e30.e30.signature";
pub(super) const STATIC_TOKEN: &str = "shared-token";

pub(super) fn auth_layer(
    role: NodeRole,
    k8s: bool,
    username: &'static str,
    reviews: Arc<AtomicUsize>,
) -> NodeApiAuthLayer {
    let vars = [
        ("KUBERNETES_SERVICE_HOST", "unused.invalid"),
        (
            "SPACE_K8S_TOKEN_AUTH_ENABLED",
            if k8s { "true" } else { "false" },
        ),
        ("SPACE_K8S_TOKEN_AUTH_NAMESPACE", "space"),
        ("SPACE_K8S_TOKEN_AUTH_STATIC_FALLBACK_ENABLED", "true"),
        (
            "SPACE_NODE_API_AUTH_ALLOWED_SERVICE_ACCOUNTS",
            "space-api,workers,observer,space-data-plane,policy-only",
        ),
        (
            "SPACE_NODE_API_INTERNAL_AUTH_ALLOWED_SERVICE_ACCOUNTS",
            "space-api,workers,observer,space-data-plane,policy-only",
        ),
        (
            "SPACE_NODE_API_AUTH_TRUSTED_WAIT_READY_SERVICE_ACCOUNTS",
            "space-api",
        ),
        (
            "SPACE_NODE_API_AUTH_TRUSTED_POLICY_SERVICE_ACCOUNTS",
            "space-api,policy-only",
        ),
        (
            "SPACE_NODE_API_AUTH_TEMPLATE_TRANSFER_SERVICE_ACCOUNTS",
            "space-api,workers,space-data-plane",
        ),
        (
            "SPACE_NODE_API_AUTH_GUEST_BRIDGE_SERVICE_ACCOUNTS",
            "space-data-plane",
        ),
    ];
    let config = {
        let mut env = pplx_space_test_env::TestEnv::default();
        for (name, value) in vars {
            env.set(name, value);
        }
        NodeApiAuthConfig::from_environment(
            &env,
            role,
            STATIC_TOKEN.into(),
            Some(STATIC_TOKEN.into()),
        )
        .expect("valid test auth configuration")
    };
    // Only the apiserver is substituted: the layer still parses the bearer,
    // performs TokenReview, classifies the principal, and attaches its authority.
    let service = tower::service_fn(move |request: http::Request<kube::client::Body>| {
        let reviews = reviews.clone();
        async move {
            let bytes = axum::body::to_bytes(Body::new(request.into_body()), 8192)
                .await
                .expect("read TokenReview request");
            let review: serde_json::Value =
                serde_json::from_slice(&bytes).expect("TokenReview request JSON");
            assert_eq!(
                review
                    .pointer("/spec/token")
                    .and_then(serde_json::Value::as_str),
                Some(PROJECTED_TOKEN)
            );
            reviews.fetch_add(1, Ordering::SeqCst);
            let response = serde_json::json!({
                "apiVersion": "authentication.k8s.io/v1", "kind": "TokenReview",
                "status": { "authenticated": true, "audiences": review.pointer("/spec/audiences").expect("requested audiences"),
                    "user": { "username": format!("system:serviceaccount:space:{username}") } }
            });
            Ok::<_, std::convert::Infallible>(http::Response::new(kube::client::Body::from(
                serde_json::to_vec(&response).expect("TokenReview response JSON"),
            )))
        }
    });
    NodeApiAuthLayer::with_k8s_client_for_test(
        config,
        kube::client::ClientBuilder::new(service, "space").build(),
    )
}

pub(super) fn bearer<T>(body: T, token: &str) -> Request<T> {
    let mut request = Request::new(body);
    request
        .extensions_mut()
        .insert(tonic::transport::server::TcpConnectInfo {
            local_addr: None,
            remote_addr: Some(([127, 0, 0, 1], 1234).into()),
        });
    request.metadata_mut().insert(
        "authorization",
        format!("Bearer {token}")
            .parse()
            .expect("valid test bearer"),
    );
    request
}

#[derive(Clone, Copy, Debug)]
enum Rpc {
    Create,
    Adopt,
    Network,
    Lifecycle,
    DurableCopy,
}

#[tokio::test]
async fn policy_rpc_authentication_reaches_handlers() {
    let forwarded_scope = Arc::new(std::sync::Mutex::new(None));
    let (clients, calls, shutdown, mut servers) =
        backend_with_scope(Some(forwarded_scope.clone())).await;
    for (k8s, username, token, trusted) in [
        (true, "space-api", PROJECTED_TOKEN, true),
        (true, "workers", PROJECTED_TOKEN, false),
        (true, "space-api", STATIC_TOKEN, false),
        (false, "space-api", STATIC_TOKEN, true),
    ] {
        for rpc in [
            Rpc::Create,
            Rpc::Adopt,
            Rpc::Network,
            Rpc::Lifecycle,
            Rpc::DurableCopy,
        ] {
            let reviews = Arc::new(AtomicUsize::new(0));
            let auth = auth_layer(NodeRole::Worker, k8s, username, reviews.clone());
            let routes = tonic::service::Routes::new(WorkerApiServer::new(WorkerApiService::new(
                clients.clone(),
            )))
            .add_service(WorkerApiInternalServer::new(WorkerApiService::new(
                clients.clone(),
            )));
            let service = auth.layer(routes);
            for (network, lifecycle, generation) in [
                (false, false, 0),
                (false, false, 1_000_000),
                (true, false, 0),
                (true, false, 1_000_000),
                (false, true, 0),
                (false, true, 1_000_000),
            ] {
                // A durable copy carries none of these policy fields, so it
                // runs once per authentication mode.
                if matches!(rpc, Rpc::DurableCopy) && (network || lifecycle || generation != 0) {
                    continue;
                }
                let network_policy = network.then(|| (&NetworkPolicyV1::allow_all()).into());
                let auto_lifecycle = lifecycle.then(sbx::AutoLifecyclePolicy::default);
                let authority = PolicyAuthority::Cluster as i32;
                let before = calls.load(Ordering::SeqCst);
                let result = match rpc {
                    Rpc::Create => WorkerApiClient::new(service.clone())
                        .create_sandbox(bearer(
                            sbx::CreateRequest {
                                network_policy,
                                auto_lifecycle,
                                network_policy_generation: generation,
                                network_policy_authority: authority,
                                auto_lifecycle_authority: authority,
                                ..Default::default()
                            },
                            token,
                        ))
                        .await
                        .map(|_| ()),
                    Rpc::Adopt => WorkerApiInternalClient::new(service.clone())
                        .adopt_pool_sandbox(bearer(
                            sbx::AdoptPoolSandboxRequest {
                                network_policy,
                                auto_lifecycle,
                                network_policy_generation: generation,
                                network_policy_authority: authority,
                                auto_lifecycle_authority: authority,
                                ..Default::default()
                            },
                            token,
                        ))
                        .await
                        .map(|_| ()),
                    Rpc::Network => WorkerApiClient::new(service.clone())
                        .set_sandbox_network_policy(bearer(
                            sbx::SetNetworkPolicyRequest {
                                sandbox_id: SandboxId::new().to_string(),
                                policy: network_policy,
                                inherit_template: !network,
                                policy_generation: generation,
                                authority,
                                ..Default::default()
                            },
                            token,
                        ))
                        .await
                        .map(|_| ()),
                    Rpc::Lifecycle => WorkerApiClient::new(service.clone())
                        .set_sandbox_auto_lifecycle_policy(bearer(
                            sbx::SetAutoLifecyclePolicyRequest {
                                sandbox_id: SandboxId::new().to_string(),
                                policy: auto_lifecycle,
                                authority,
                            },
                            token,
                        ))
                        .await
                        .map(|_| ()),
                    Rpc::DurableCopy => WorkerApiClient::new(service.clone())
                        .create_sandbox_snapshot(bearer(
                            sbx::CreateSnapshotRequest {
                                sandbox_id: SandboxId::new().to_string(),
                                source: Some(sbx::CreateSnapshotSource {
                                    source: Some(
                                        sbx::create_snapshot_source::Source::DurableArtifact(
                                            Default::default(),
                                        ),
                                    ),
                                }),
                                ..Default::default()
                            },
                            token,
                        ))
                        .await
                        .map(|_| ()),
                };
                if matches!(rpc, Rpc::Create) && result.is_ok() {
                    use pplx_space_template_mgr_client::lookup_scope::TemplateLookupScope;
                    let expected = if trusted {
                        TemplateLookupScope::Cluster
                    } else {
                        TemplateLookupScope::Node("127.0.0.1".parse().unwrap())
                    };
                    assert_eq!(*forwarded_scope.lock().unwrap(), Some(expected.to_string()));
                }
                let requires_authority = match rpc {
                    Rpc::Network | Rpc::Lifecycle | Rpc::DurableCopy => true,
                    Rpc::Create | Rpc::Adopt => network || lifecycle || generation != 0,
                };
                let allowed = trusted || !requires_authority;
                assert_eq!(
                    result.map_err(|error| error.code()),
                    if allowed {
                        Ok(())
                    } else {
                        Err(Code::PermissionDenied)
                    },
                    "{rpc:?} k8s={k8s} {username} network={network} lifecycle={lifecycle} generation={generation}"
                );
                assert_eq!(
                    calls.load(Ordering::SeqCst) - before,
                    usize::from(allowed),
                    "{rpc:?} forwarded only if authorized"
                );
            }
            assert_eq!(
                reviews.load(Ordering::SeqCst),
                usize::from(k8s && token == PROJECTED_TOKEN)
            );
        }
    }
    shutdown.cancel();
    while let Some(result) = servers.join_next().await {
        result.unwrap();
    }
}

/// node-api asks whether Sandbox Manager accepts egress forward rules before
/// it forwards a create, adoption or policy update carrying them, in its
/// sandbox or template policy, on the socket its backend names. An inheriting
/// policy update carries its rules only in the expected template default; a
/// non-inheriting one doesn't use that default, so it isn't checked.
#[tokio::test]
async fn requests_carrying_forward_rules_need_sandbox_manager_to_accept_them() {
    let dir = tempfile::tempdir().unwrap();
    let health_socket = dir.path().join("sandbox-manager.sock");
    let (reporter, health_shutdown, health_server) =
        crate::run::tests::spawn_sandbox_manager_health(&health_socket, false, false).await;
    let (clients, calls, shutdown, mut servers) = backend().await;
    let clients = clients.with_sbx_health_socket(health_socket);
    let auth = auth_layer(
        NodeRole::Worker,
        false,
        "space-api",
        Arc::new(AtomicUsize::new(0)),
    );
    let service = auth.layer(
        tonic::service::Routes::new(WorkerApiServer::new(WorkerApiService::new(clients.clone())))
            .add_service(WorkerApiInternalServer::new(WorkerApiService::new(clients))),
    );
    let rules = || {
        Some(pplx_space_net_common::proto::NetworkPolicyV1 {
            egress_forward_rules: vec![pplx_space_net_common::proto::EgressForwardRuleV1::default()],
            ..Default::default()
        })
    };
    let authority = PolicyAuthority::Cluster as i32;
    let create = |network_policy, template_network_policy| sbx::CreateRequest {
        network_policy,
        network_policy_authority: authority,
        template_network_policy,
        template_network_policy_authority: authority,
        ..Default::default()
    };
    let adopt = |network_policy, template_network_policy| sbx::AdoptPoolSandboxRequest {
        network_policy,
        network_policy_authority: authority,
        template_network_policy,
        template_network_policy_authority: authority,
        ..Default::default()
    };
    for accepted in [false, true] {
        reporter
            .set_service_status(
                pplx_space_sbx_mgr_client::EGRESS_FORWARD_RULES_POLICIES_HEALTH_SERVICE,
                if accepted {
                    tonic_health::ServingStatus::Serving
                } else {
                    tonic_health::ServingStatus::NotServing
                },
            )
            .await;
        let before = calls.load(Ordering::SeqCst);
        let mut results = Vec::new();
        for request in [create(rules(), None), create(None, rules())] {
            results.push(
                WorkerApiClient::new(service.clone())
                    .create_sandbox(bearer(request, STATIC_TOKEN))
                    .await
                    .map(drop),
            );
        }
        for request in [adopt(rules(), None), adopt(None, rules())] {
            results.push(
                WorkerApiInternalClient::new(service.clone())
                    .adopt_pool_sandbox(bearer(request, STATIC_TOKEN))
                    .await
                    .map(drop),
            );
        }
        let inheriting = sbx::SetNetworkPolicyRequest {
            sandbox_id: SandboxId::new().to_string(),
            inherit_template: true,
            template_network_policy: rules(),
            template_network_policy_authority: authority,
            authority,
            ..Default::default()
        };
        let own = sbx::SetNetworkPolicyRequest {
            sandbox_id: SandboxId::new().to_string(),
            policy: rules(),
            authority,
            ..Default::default()
        };
        for request in [own, inheriting] {
            results.push(
                WorkerApiClient::new(service.clone())
                    .set_sandbox_network_policy(bearer(request, STATIC_TOKEN))
                    .await
                    .map(drop),
            );
        }
        let expected = if accepted {
            Ok(())
        } else {
            Err(Code::FailedPrecondition)
        };
        for (index, result) in results.into_iter().enumerate() {
            assert_eq!(
                result.map_err(|status| status.code()),
                expected,
                "request {index}, accepted={accepted}"
            );
        }
        // A non-inheriting update doesn't use the expected default, so rules
        // there aren't checked.
        let unused_hint = sbx::SetNetworkPolicyRequest {
            sandbox_id: SandboxId::new().to_string(),
            policy: Some(pplx_space_net_common::proto::NetworkPolicyV1::default()),
            template_network_policy: rules(),
            template_network_policy_authority: authority,
            authority,
            ..Default::default()
        };
        assert_eq!(
            WorkerApiClient::new(service.clone())
                .set_sandbox_network_policy(bearer(unused_hint, STATIC_TOKEN))
                .await
                .map(drop)
                .map_err(|status| status.code()),
            Ok(()),
            "unused hint, accepted={accepted}"
        );
        assert_eq!(
            calls.load(Ordering::SeqCst) - before,
            if accepted { 7 } else { 1 },
            "forwarded only once accepted"
        );
    }
    shutdown.cancel();
    while let Some(result) = servers.join_next().await {
        result.unwrap();
    }
    health_shutdown.cancel();
    health_server.await.unwrap();
}

/// A Sandbox Manager that doesn't answer whether it accepts egress forward
/// rules gets no request carrying them: node-api answers UNAVAILABLE and
/// forwards nothing.
#[tokio::test(start_paused = true)]
async fn requests_carrying_forward_rules_wait_for_an_unanswered_sandbox_manager() {
    let dir = tempfile::tempdir().unwrap();
    let (clients, calls, shutdown, mut servers) = backend().await;
    let clients = clients.with_sbx_health_socket(dir.path().join("absent.sock"));
    let auth = auth_layer(
        NodeRole::Worker,
        false,
        "space-api",
        Arc::new(AtomicUsize::new(0)),
    );
    let service = auth.layer(tonic::service::Routes::new(WorkerApiServer::new(
        WorkerApiService::new(clients),
    )));
    let status = WorkerApiClient::new(service)
        .set_sandbox_network_policy(bearer(
            sbx::SetNetworkPolicyRequest {
                sandbox_id: SandboxId::new().to_string(),
                policy: Some(pplx_space_net_common::proto::NetworkPolicyV1 {
                    egress_forward_rules: vec![
                        pplx_space_net_common::proto::EgressForwardRuleV1::default(),
                    ],
                    ..Default::default()
                }),
                authority: PolicyAuthority::Cluster as i32,
                ..Default::default()
            },
            STATIC_TOKEN,
        ))
        .await
        .expect_err("not forwarded");
    assert_eq!(status.code(), Code::Unavailable, "{status:?}");
    assert_eq!(calls.load(Ordering::SeqCst), 0, "forwarded nothing");
    shutdown.cancel();
    while let Some(result) = servers.join_next().await {
        result.unwrap();
    }
}

pub(super) async fn backend() -> (
    BackendClients,
    Arc<AtomicUsize>,
    tokio_util::sync::CancellationToken,
    tokio::task::JoinSet<()>,
) {
    backend_with_scope(None).await
}

async fn backend_with_scope(
    forwarded_scope: Option<Arc<std::sync::Mutex<Option<String>>>>,
) -> (
    BackendClients,
    Arc<AtomicUsize>,
    tokio_util::sync::CancellationToken,
    tokio::task::JoinSet<()>,
) {
    let calls = Arc::new(AtomicUsize::new(0));
    let recorded_calls = calls.clone();
    // Acknowledging backend: success and the count prove a real handler forwarded
    // the request; denial must leave it untouched. No manager/database is needed.
    let backend = Router::new().fallback(any(move |request: http::Request<Body>| {
        let calls = recorded_calls.clone();
        let scope = forwarded_scope.clone();
        async move {
            if request.uri().path().ends_with("/ExportTemplate") {
                assert_eq!(
                    request
                        .headers()
                        .get("x-space-template-transfer-authority")
                        .expect("authenticated transfer marker"),
                    "granted"
                );
            }
            if let Some(scope) = scope {
                *scope.lock().expect("scope recorder lock") = request
                    .headers()
                    .get("x-space-template-lookup-scope")
                    .map(|value| value.to_str().expect("ASCII scope header").to_owned());
            }
            calls.fetch_add(1, Ordering::SeqCst);
            let lookup_scope = request
                .headers()
                .get("x-space-template-lookup-scope")
                .cloned();
            let payload = if request.uri().path().ends_with("/GetTemplate") {
                assert!(
                    lookup_scope.is_some(),
                    "cache probes must carry authenticated scope"
                );
                use prost::Message;
                tmpl::GetTemplateResponse {
                    template: Some(tmpl::TemplateRef {
                        name: "example-template".into(),
                        content_hash: Some(format!("sha256:{}", "a".repeat(64))),
                        tag: None,
                        environment: None,
                    }),
                    state: "ready".into(),
                    ..Default::default()
                }
                .encode_to_vec()
            } else {
                Vec::new()
            };
            let mut frame = vec![0];
            frame.extend_from_slice(
                &u32::try_from(payload.len())
                    .expect("test payload fits gRPC frame")
                    .to_be_bytes(),
            );
            frame.extend(payload);
            let mut response = http::Response::builder()
                .header("content-type", "application/grpc")
                .header("grpc-status", "0");
            if let Some(scope) = lookup_scope {
                response = response.header("x-space-template-lookup-scope-received", scope);
            }
            response
                .body(Body::from(frame))
                .expect("valid gRPC acknowledgement")
        }
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind backend");
    let address = listener.local_addr().expect("backend address");
    let shutdown = tokio_util::sync::CancellationToken::new();
    let stopped = shutdown.clone();
    let mut servers = tokio::task::JoinSet::new();
    servers.spawn(async move {
        axum::serve(listener, backend)
            .with_graceful_shutdown(stopped.cancelled_owned())
            .await
            .expect("backend server");
    });
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{address}"))
        .expect("backend endpoint")
        .connect()
        .await
        .expect("connect backend");
    let clients = BackendClients {
        sbx: SandboxManagerGrpcClient::new(wrap_grpc_client_channel(channel.clone())),
        sbx_streams: SandboxManagerGrpcClient::new(wrap_grpc_client_channel(channel.clone())),
        node: NodeManagerGrpcClient::new(wrap_grpc_client_channel(channel.clone())),
        tmpl: TemplateManagerGrpcClient::new(wrap_grpc_client_channel(channel.clone())),
        build_mgr: pplx_space_build_mgr_client::client_with_token(channel, STATIC_TOKEN)
            .expect("backend bearer"),
        sbx_health_socket: pplx_space_sbx_mgr_client::SOCKET_PATH.into(),
        sbx_successor: None,
        write_handoff: Default::default(),
    };
    (clients, calls, shutdown, servers)
}
