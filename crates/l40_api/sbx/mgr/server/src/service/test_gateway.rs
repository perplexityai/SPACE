//! A net-gateway served on a socket for one sandbox of a test. While it is
//! held, that sandbox counts as having a live gateway, and its policy
//! refreshes reach this one.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use pplx_space_net_gateway_client::proto::{
    NetworkState, RefreshNetworkPolicyRequest, RefreshNetworkPolicyResponse,
};
use tonic::Status;

static SOCKETS: Mutex<Option<HashMap<String, String>>> = Mutex::new(None);

/// The socket of the gateway a test serves for `sandbox_id`.
pub(super) fn socket(sandbox_id: &str) -> Option<String> {
    SOCKETS.lock().unwrap().as_ref()?.get(sandbox_id).cloned()
}

pub(super) struct TestGateway {
    sandbox_id: String,
    /// Whether a refresh installs the policy it names.
    installs: Arc<AtomicBool>,
    /// The references of the refreshes that installed one, in order.
    installed: Arc<Mutex<Vec<String>>>,
    task: tokio::task::JoinHandle<()>,
    _directory: tempfile::TempDir,
}

impl TestGateway {
    pub(super) fn serve(sandbox_id: &str) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("control.sock");
        let listener = tokio::net::UnixListener::bind(&path).unwrap();
        let installs = Arc::new(AtomicBool::new(true));
        let installed = Arc::<Mutex<Vec<String>>>::default();
        let (installing, recorded) = (Arc::clone(&installs), Arc::clone(&installed));
        let method = tower::service_fn(
            move |request: tonic::Request<RefreshNetworkPolicyRequest>| {
                let installs = installing.load(Ordering::SeqCst);
                let recorded = Arc::clone(&recorded);
                async move {
                    let reference = request.into_inner().expected_policy_ref;
                    if !installs {
                        return Err(Status::unavailable("the gateway installs no policy"));
                    }
                    recorded.lock().unwrap().push(reference.clone());
                    Ok(tonic::Response::new(RefreshNetworkPolicyResponse {
                        state: NetworkState::Ready as i32,
                        installed_policy_ref: reference,
                        verifies_policy_digest: true,
                        ..Default::default()
                    }))
                }
            },
        );
        let rpc = tower::service_fn(move |request: http::Request<tonic::body::Body>| {
            let method = method.clone();
            async move {
                assert!(request.uri().path().ends_with("/RefreshNetworkPolicy"));
                Ok::<_, std::convert::Infallible>(
                    tonic::server::Grpc::new(tonic_prost::ProstCodec::default())
                        .unary(method, request)
                        .await,
                )
            }
        });
        let task = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .serve_with_incoming(
                    rpc,
                    tokio_stream::wrappers::UnixListenerStream::new(listener),
                )
                .await
                .unwrap();
        });
        SOCKETS
            .lock()
            .unwrap()
            .get_or_insert_default()
            .insert(sandbox_id.to_owned(), path.to_str().unwrap().to_owned());
        Self {
            sandbox_id: sandbox_id.to_owned(),
            installs,
            installed,
            task,
            _directory: directory,
        }
    }

    pub(super) fn set_installs(&self, installs: bool) {
        self.installs.store(installs, Ordering::SeqCst);
    }

    pub(super) fn installed(&self) -> Vec<String> {
        self.installed.lock().unwrap().clone()
    }
}

impl Drop for TestGateway {
    fn drop(&mut self) {
        self.task.abort();
        if let Some(sockets) = SOCKETS.lock().unwrap().as_mut() {
            sockets.remove(&self.sandbox_id);
        }
    }
}
