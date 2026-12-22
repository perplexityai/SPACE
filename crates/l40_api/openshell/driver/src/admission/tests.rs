use std::sync::{Arc, Mutex};

use pplx_space_openshell_protocol::openshell::v1::open_shell_server::{OpenShell, OpenShellServer};
use pplx_space_openshell_protocol::openshell::v1::{
    RefreshSandboxTokenResponse, ReportPolicyStatusResponse, ReportSandboxConfigurationResponse,
};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Request, Response, Status};

use super::*;

#[derive(Debug, Default)]
struct Seen {
    refreshes: Vec<String>,
    fail_refresh: bool,
    config_reads: Vec<(String, String, Vec<String>, String)>,
    reports: Vec<(ReportSandboxConfigurationRequest, String)>,
    policy_reports: Vec<(ReportPolicyStatusRequest, String)>,
    /// Policy version the gateway serves; bumped by tests.
    version: u32,
}

#[derive(Debug, Clone)]
struct FakeGateway {
    admitted: bool,
    seen: Arc<Mutex<Seen>>,
}

impl FakeGateway {
    fn new(admitted: bool) -> (Self, Arc<Mutex<Seen>>) {
        let seen = Arc::new(Mutex::new(Seen {
            version: 1,
            ..Seen::default()
        }));
        (
            Self {
                admitted,
                seen: seen.clone(),
            },
            seen,
        )
    }
}

fn bearer<T>(request: &Request<T>) -> String {
    request
        .metadata()
        .get("authorization")
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_owned()
}

#[tonic::async_trait]
impl OpenShell for FakeGateway {
    async fn refresh_sandbox_token(
        &self,
        request: Request<RefreshSandboxTokenRequest>,
    ) -> Result<Response<RefreshSandboxTokenResponse>, Status> {
        let mut seen = self.seen.lock().unwrap();
        seen.refreshes.push(bearer(&request));
        if seen.fail_refresh {
            return Err(Status::unavailable("try later"));
        }
        Ok(Response::new(RefreshSandboxTokenResponse {
            token: format!("jwt-{}", seen.refreshes.len() + 1),
            expiration_time: Some((SystemTime::now() + Duration::from_secs(3600)).into()),
        }))
    }

    async fn get_sandbox_config(
        &self,
        request: Request<GetSandboxConfigRequest>,
    ) -> Result<Response<GetSandboxConfigResponse>, Status> {
        let auth = bearer(&request);
        let request = request.into_inner();
        let workspace = match request.workspace_scope.and_then(|scope| scope.selection) {
            Some(Selection::Workspace(workspace)) => workspace,
            _ => String::new(),
        };
        let mut seen = self.seen.lock().unwrap();
        seen.config_reads.push((
            request.name,
            workspace,
            request.supported_capabilities,
            auth,
        ));
        // The first registration is fenced against an empty instance; later
        // reads see the registered one.
        let configuration_instance_id = seen
            .reports
            .last()
            .and_then(|(report, _)| report.admission.as_ref())
            .map(|admission| admission.instance_id.clone())
            .unwrap_or_default();
        Ok(Response::new(GetSandboxConfigResponse {
            version: seen.version,
            policy: Some(Default::default()),
            policy_hash: format!("hash-{}", seen.version),
            config_revision: 7,
            provider_env_revision: 3,
            configuration_admitted: self.admitted,
            configuration_error: if self.admitted {
                String::new()
            } else {
                "policy rejected".into()
            },
            configuration_instance_id,
            ..GetSandboxConfigResponse::default()
        }))
    }

    async fn report_sandbox_configuration(
        &self,
        request: Request<ReportSandboxConfigurationRequest>,
    ) -> Result<Response<ReportSandboxConfigurationResponse>, Status> {
        let auth = bearer(&request);
        self.seen
            .lock()
            .unwrap()
            .reports
            .push((request.into_inner(), auth));
        Ok(Response::new(ReportSandboxConfigurationResponse {}))
    }

    async fn report_policy_status(
        &self,
        request: Request<ReportPolicyStatusRequest>,
    ) -> Result<Response<ReportPolicyStatusResponse>, Status> {
        let auth = bearer(&request);
        self.seen
            .lock()
            .unwrap()
            .policy_reports
            .push((request.into_inner(), auth));
        Ok(Response::new(ReportPolicyStatusResponse {}))
    }
}

async fn serve_gateway(gateway: FakeGateway) -> Endpoint {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint: Url = format!("http://{}", listener.local_addr().unwrap())
        .parse()
        .unwrap();
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(OpenShellServer::new(gateway))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    gateway_endpoint(&endpoint, None).unwrap()
}

async fn client_for(gateway: FakeGateway) -> SandboxPrincipalClient {
    let principal = SandboxPrincipal::new("sb-1", "demo", "default", "jwt-1").unwrap();
    SandboxPrincipalClient::new(serve_gateway(gateway).await.connect_lazy(), principal)
}

fn state(admission: &SandboxConfigurationAdmission) -> ConfigurationAdmissionState {
    ConfigurationAdmissionState::try_from(admission.state).unwrap()
}

#[tokio::test]
async fn policy_changes_use_rotated_credentials_without_reregistering() {
    let (gateway, seen) = FakeGateway::new(true);
    let mut sync = ConfigurationSync::new(client_for(gateway).await);
    let first = sync.changed().await.unwrap().unwrap();
    sync.accept(&first).await.unwrap();
    seen.lock().unwrap().fail_refresh = true;
    sync.client.refresh_at = Some(tokio::time::Instant::now());
    assert!(sync.changed().await.unwrap().is_none());
    assert_eq!(
        seen.lock().unwrap().config_reads.last().unwrap().3,
        "Bearer jwt-1"
    );
    seen.lock().unwrap().fail_refresh = false;
    for version in [2, 3] {
        sync.client.refresh_at = Some(tokio::time::Instant::now());
        seen.lock().unwrap().version = version;
        let snapshot = sync.changed().await.unwrap().unwrap();
        sync.accept(&snapshot).await.unwrap();
        let remaining = sync
            .client
            .refresh_at
            .unwrap()
            .duration_since(tokio::time::Instant::now());
        assert!((2870..=2880).contains(&remaining.as_secs()));
        assert!(sync.changed().await.unwrap().is_none());
    }
    let seen = seen.lock().unwrap();
    assert_eq!(
        seen.refreshes,
        ["Bearer jwt-1", "Bearer jwt-1", "Bearer jwt-3"]
    );
    assert_eq!(seen.reports.len(), 4);
    assert_eq!(seen.config_reads.last().unwrap().3, "Bearer jwt-4");
    assert_eq!(seen.reports.last().unwrap().1, "Bearer jwt-4");
    assert_eq!(seen.policy_reports.last().unwrap().1, "Bearer jwt-4");
}

#[tokio::test]
async fn first_generation_registers_then_accepts_and_reports_the_load() {
    let (gateway, seen) = FakeGateway::new(true);
    let mut sync = ConfigurationSync::new(client_for(gateway).await);

    let snapshot = sync.changed().await.unwrap().expect("a first generation");
    let Acknowledged::Accepted(accepted) = sync.accept(&snapshot).await.unwrap() else {
        panic!("expected acceptance");
    };

    let seen = seen.lock().unwrap();
    for (name, workspace, capabilities, auth) in &seen.config_reads {
        assert_eq!((name.as_str(), workspace.as_str()), ("demo", "default"));
        assert_eq!(capabilities, &[POLICY_CEDAR_V1.to_owned()]);
        assert_eq!(auth, "Bearer jwt-1");
    }
    let [(pending, pending_auth), (accept, accept_auth)] = seen.reports.as_slice() else {
        panic!("expected two reports, got {:?}", seen.reports);
    };
    assert_eq!(
        (pending_auth.as_str(), accept_auth.as_str()),
        ("Bearer jwt-1", "Bearer jwt-1")
    );
    assert_eq!(pending.sandbox_id, "sb-1");
    assert_eq!(pending.expected_instance_id, "");
    let pending = pending.admission.as_ref().unwrap();
    assert_eq!(state(pending), ConfigurationAdmissionState::Pending);
    uuid::Uuid::parse_str(&pending.instance_id).expect("instance id is a UUID");
    let accept = accept.admission.as_ref().unwrap();
    assert_eq!(accept, &accepted);
    assert_eq!(state(accept), ConfigurationAdmissionState::Accepted);
    assert_eq!(accept.instance_id, pending.instance_id);
    assert_eq!(
        (
            accept.policy_version,
            accept.policy_hash.as_str(),
            accept.config_revision,
            accept.provider_env_revision
        ),
        (1, "hash-1", 7, 3)
    );
    let [(loaded, loaded_auth)] = seen.policy_reports.as_slice() else {
        panic!("expected one policy report, got {:?}", seen.policy_reports);
    };
    assert_eq!(loaded_auth, "Bearer jwt-1");
    assert_eq!(
        (loaded.sandbox_id.as_str(), loaded.version, loaded.status()),
        ("sb-1", 1, PolicyStatus::Loaded)
    );
}

#[tokio::test]
async fn a_new_generation_is_accepted_by_the_same_instance_without_reregistering() {
    let (gateway, seen) = FakeGateway::new(true);
    let mut sync = ConfigurationSync::new(client_for(gateway).await);
    let first = sync.changed().await.unwrap().unwrap();
    sync.accept(&first).await.unwrap();

    assert!(
        sync.changed().await.unwrap().is_none(),
        "unchanged generation"
    );
    seen.lock().unwrap().version = 2;
    let second = sync.changed().await.unwrap().expect("a new generation");
    let Acknowledged::Accepted(accepted) = sync.accept(&second).await.unwrap() else {
        panic!("expected acceptance");
    };

    let seen = seen.lock().unwrap();
    let states: Vec<_> = seen
        .reports
        .iter()
        .map(|(report, _)| state(report.admission.as_ref().unwrap()))
        .collect();
    assert_eq!(
        states,
        [
            ConfigurationAdmissionState::Pending,
            ConfigurationAdmissionState::Accepted,
            ConfigurationAdmissionState::Accepted
        ]
    );
    let pending = seen.reports[0].0.admission.as_ref().unwrap();
    assert_eq!(accepted.instance_id, pending.instance_id);
    assert_eq!(
        (accepted.policy_version, accepted.policy_hash.as_str()),
        (2, "hash-2")
    );
    let versions: Vec<_> = seen
        .policy_reports
        .iter()
        .map(|(report, _)| (report.version, report.status()))
        .collect();
    assert_eq!(
        versions,
        [(1, PolicyStatus::Loaded), (2, PolicyStatus::Loaded)]
    );
}

#[tokio::test]
async fn a_first_generation_that_cannot_apply_is_rejected() {
    let (gateway, seen) = FakeGateway::new(true);
    let mut sync = ConfigurationSync::new(client_for(gateway).await);
    let snapshot = sync.changed().await.unwrap().unwrap();

    let Acknowledged::Rejected(rejected) = sync.refuse(&snapshot, "L7 rules".into()).await.unwrap()
    else {
        panic!("expected rejection");
    };

    assert_eq!(state(&rejected), ConfigurationAdmissionState::Rejected);
    assert_eq!(rejected.error, "L7 rules");
    assert!(sync.changed().await.unwrap().is_none(), "refused once");
    let seen = seen.lock().unwrap();
    let (failed, _) = &seen.policy_reports[0];
    assert_eq!(
        (failed.status(), failed.load_error.as_str()),
        (PolicyStatus::Failed, "L7 rules")
    );
}

#[tokio::test]
async fn a_later_generation_that_cannot_apply_keeps_the_accepted_one() {
    let (gateway, seen) = FakeGateway::new(true);
    let mut sync = ConfigurationSync::new(client_for(gateway).await);
    let first = sync.changed().await.unwrap().unwrap();
    sync.accept(&first).await.unwrap();
    seen.lock().unwrap().version = 2;
    let second = sync.changed().await.unwrap().unwrap();

    let refused = sync.refuse(&second, "L7 rules".into()).await.unwrap();

    assert_eq!(refused, Acknowledged::LoadFailed { policy_version: 2 });
    let seen = seen.lock().unwrap();
    assert_eq!(seen.reports.len(), 2, "no admission report for the refusal");
    let (failed, _) = seen.policy_reports.last().unwrap();
    assert_eq!((failed.version, failed.status()), (2, PolicyStatus::Failed));
}

#[tokio::test]
async fn unadmitted_configuration_is_never_reported() {
    let (gateway, seen) = FakeGateway::new(false);
    let mut sync = ConfigurationSync::new(client_for(gateway).await);

    let error = sync.changed().await.unwrap_err();

    assert!(matches!(&error, AdmissionError::NotAdmitted(detail) if detail == "policy rejected"));
    assert!(seen.lock().unwrap().reports.is_empty());
}

#[test]
fn a_principal_needs_a_token_and_never_prints_it() {
    assert!(SandboxPrincipal::new("sb-1", "demo", "default", " ").is_none());
    let principal = SandboxPrincipal::new("sb-1", "demo", "default", "secret-jwt").unwrap();
    assert!(!format!("{principal:?}").contains("secret-jwt"));
}

#[tokio::test]
async fn restarted_driver_revalidates_policy_and_recovers_the_rotated_session() {
    use crate::{
        DriverConfig, SpaceComputeDriver, session_store::SessionStore, test_support::FakeSpace,
    };
    use axum::{Json, Router, routing::get};
    use pplx_space_openshell_protocol::openshell::compute::v1::{
        CreateSandboxRequest, DeleteSandboxRequest, DriverSandbox, DriverSandboxSpec,
        WatchSandboxesRequest, compute_driver_server::ComputeDriver,
        watch_sandboxes_event::Payload,
    };
    use tokio_stream::StreamExt;
    use tokio_util::sync::CancellationToken;

    let secret = Arc::new(Mutex::new(serde_json::json!({
        "apiVersion": "v1", "kind": "Secret", "metadata": {"name": "sessions"}, "data": {}
    })));
    let read = secret.clone();
    let write = secret.clone();
    let api = Router::new().route(
        "/api/v1/namespaces/demo/secrets/sessions",
        get(move || async move { Json(read.lock().unwrap().clone()) }).patch(
            move |Json(patch): Json<serde_json::Value>| async move {
                let mut value = write.lock().unwrap();
                for (key, data) in patch["data"].as_object().unwrap() {
                    if data.is_null() {
                        value["data"].as_object_mut().unwrap().remove(key);
                    } else {
                        value["data"][key] = data.clone();
                    }
                }
                Json(value.clone())
            },
        ),
    );
    let store = SessionStore {
        api: kube::Api::default_namespaced(kube::Client::new(api, "demo")),
        name: "sessions".into(),
    };
    let (gateway, seen) = FakeGateway::new(true);
    let mut config = DriverConfig::new(
        "driver.sock".into(),
        "http://127.0.0.1:8080".parse().unwrap(),
    );
    config.gateway_endpoint = Some(serve_gateway(gateway).await);
    config.session_store = Some(store.clone());
    let space = FakeSpace::new();
    for version in 1..=3 {
        seen.lock().unwrap().version = version;
        let shutdown = CancellationToken::new();
        let driver = SpaceComputeDriver::new(config.clone(), space.api(), shutdown.clone());
        let mut watch = driver
            .watch_sandboxes(Request::new(WatchSandboxesRequest {}))
            .await
            .unwrap()
            .into_inner();
        if version == 1 {
            driver
                .create_sandbox(Request::new(CreateSandboxRequest {
                    sandbox: Some(DriverSandbox {
                        id: "sb-1".into(),
                        name: "demo".into(),
                        workspace: "default".into(),
                        spec: Some(DriverSandboxSpec {
                            sandbox_token: "jwt-1".into(),
                            ..Default::default()
                        }),
                        ..Default::default()
                    }),
                }))
                .await
                .unwrap();
            watch.next().await.unwrap().unwrap();
        } else {
            assert_eq!(driver.reconcile().await.unwrap(), 1);
        }
        let event = tokio::time::timeout(Duration::from_secs(4), watch.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let Some(Payload::Sandbox(event)) = event.payload else {
            panic!("expected recovered sandbox")
        };
        assert_eq!(
            event.sandbox.unwrap().status.unwrap().conditions[0].status,
            "True"
        );
        let report = seen.lock().unwrap().policy_reports.last().unwrap().clone();
        assert_eq!(report.0.version, version);
        assert_eq!(report.0.status(), PolicyStatus::Loaded);
        assert_eq!(report.1, format!("Bearer jwt-{version}"));
        assert_eq!(space.network_policies().len(), version as usize);
        if version == 3 {
            let mut bound = crate::binding::bound_sandboxes(space.sandboxes())
                .pop()
                .unwrap();
            bound.binding.workspace = "other".into();
            assert!(store.load().await.unwrap().token(&bound).is_none());
            driver
                .delete_sandbox(Request::new(DeleteSandboxRequest {
                    sandbox_id: "sb-1".into(),
                    name: "demo".into(),
                }))
                .await
                .unwrap();
            assert!(
                secret.lock().unwrap()["data"]
                    .as_object()
                    .unwrap()
                    .is_empty()
            );
        }
        shutdown.cancel();
    }
    assert_eq!(
        seen.lock().unwrap().refreshes,
        ["Bearer jwt-1", "Bearer jwt-2"]
    );
}

#[tokio::test]
async fn watch_and_inventory_require_the_policy_operation_and_admission() {
    use crate::{DriverConfig, SpaceComputeDriver, test_support::FakeSpace};
    use pplx_space_openshell_protocol::openshell::compute::v1::{
        CreateSandboxRequest, DriverSandbox, DriverSandboxSpec, GetSandboxRequest,
        ListSandboxesRequest, WatchSandboxesRequest, compute_driver_server::ComputeDriver,
        watch_sandboxes_event::Payload,
    };
    use tokio_stream::StreamExt;
    let (gateway, seen) = FakeGateway::new(true);
    let mut config = DriverConfig::new(
        "driver.sock".into(),
        "http://127.0.0.1:8080".parse().unwrap(),
    );
    config.gateway_endpoint = Some(serve_gateway(gateway).await);
    let space = FakeSpace::new();
    let shutdown = tokio_util::sync::CancellationToken::new();
    let driver = SpaceComputeDriver::new(config, space.api(), shutdown.clone());
    let mut watch = driver
        .watch_sandboxes(Request::new(WatchSandboxesRequest {}))
        .await
        .unwrap()
        .into_inner();
    driver
        .create_sandbox(Request::new(CreateSandboxRequest {
            sandbox: Some(DriverSandbox {
                id: "sb-1".into(),
                name: "demo".into(),
                workspace: "default".into(),
                spec: Some(DriverSandboxSpec {
                    sandbox_token: "jwt-1".into(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        }))
        .await
        .unwrap();
    for expected in ["False", "True"] {
        let event = tokio::time::timeout(Duration::from_secs(3), watch.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let Some(Payload::Sandbox(event)) = event.payload else {
            panic!("expected sandbox snapshot")
        };
        let status = event.sandbox.unwrap().status.unwrap();
        assert_eq!(status.conditions[0].status, expected);
    }
    assert_eq!(
        space.network_policies()[0].1,
        pplx_space_net_common::NetworkPolicyV1::deny_all()
    );
    assert_eq!(
        seen.lock().unwrap().policy_reports[0].0.status(),
        PolicyStatus::Loaded
    );
    let sandbox = driver
        .get_sandbox(Request::new(GetSandboxRequest {
            sandbox_id: "sb-1".into(),
            name: String::new(),
        }))
        .await
        .unwrap()
        .into_inner()
        .sandbox
        .unwrap();
    let listed = driver
        .list_sandboxes(Request::new(ListSandboxesRequest {}))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(listed.sandboxes, std::slice::from_ref(&sandbox));
    assert_eq!(sandbox.status.unwrap().conditions[0].status, "True");
    shutdown.cancel();
}
