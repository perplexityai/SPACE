use std::convert::Infallible;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use http_body_util::BodyExt;
use pplx_space_bearer_token::{
    SPACE_INTERNAL_TOKEN_ENV, SPACE_NODE_API_TOKEN_PATH_ENV, SpaceBearerToken, space_bearer_token,
};
use pplx_space_node_mgr_client::proto::{VolumeLayer, VolumeLayerList};
use prost::Message;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::body::Body;
use tonic::codegen::http;
use tonic::{Code, Response, Status};

use super::*;
use crate::connected::node_api_endpoint;

fn attach_request() -> AttachVolumeRequest {
    AttachVolumeRequest {
        operation_id: "op-attach".into(),
        sandbox_id: "sbx-1".into(),
        volume_id: "00000000-0000-4000-8000-000000000001".into(),
        slot: 0,
        path: "/data".into(),
        access: VolumeAccess::Write.into(),
        subpath: None,
        filesystem_uuid: "11111111-2222-4333-8444-555555555555".into(),
        serve_counter: 0,
        layer_list: None,
    }
}

fn layer(number: usize) -> VolumeLayer {
    VolumeLayer {
        layer_id: format!("22222222-0000-4000-8000-{number:012x}"),
        home_volume_id: "00000000-0000-4000-8000-000000000001".into(),
        size_bytes: 4096,
        stored: true,
        sealed_node_id: "33333333-0000-4000-8000-000000000001".into(),
        has_point: false,
    }
}

fn layer_list(layers: usize) -> VolumeLayerList {
    VolumeLayerList {
        list_version: 7,
        node_counter: 3,
        org_id: "44444444-0000-4000-8000-000000000001".into(),
        layers: (0..layers).map(layer).collect(),
    }
}

fn check_with(list: VolumeLayerList) -> Result<(), VolumeRequestError> {
    AttachVolumeRequest {
        layer_list: Some(list),
        ..attach_request()
    }
    .validate()
}

fn detach_request() -> DetachVolumeRequest {
    DetachVolumeRequest {
        operation_id: "op-detach".into(),
        sandbox_id: "sbx-1".into(),
        volume_id: "00000000-0000-4000-8000-000000000001".into(),
        attach_operation_id: "op-attach".into(),
    }
}

fn proof(disconnected: bool, never_exposed_to_workload: bool) -> Option<VolumeCleanupEvidence> {
    Some(VolumeCleanupEvidence {
        disconnected,
        never_exposed_to_workload,
    })
}

#[test]
fn an_attach_request_is_checked_field_by_field() {
    use VolumeRequestError::{InvalidPath, InvalidSubpath, Missing, NotAUuid, UnsupportedAccess};

    let base = attach_request();
    assert_eq!(base.validate(), Ok(()));
    let accepted = [
        AttachVolumeRequest {
            access: VolumeAccess::Read.into(),
            ..base.clone()
        },
        AttachVolumeRequest {
            subpath: Some("nested/dir".into()),
            ..base.clone()
        },
        // The worker, not this check, knows how many slots a sandbox has.
        AttachVolumeRequest {
            slot: u32::MAX,
            ..base.clone()
        },
    ];
    for request in accepted {
        assert_eq!(request.validate(), Ok(()), "{request:?}");
    }

    let with = |change: fn(&mut AttachVolumeRequest)| {
        let mut request = base.clone();
        change(&mut request);
        request.validate()
    };
    assert_eq!(
        with(|r| r.operation_id.clear()),
        Err(Missing("operation_id"))
    );
    assert_eq!(with(|r| r.sandbox_id.clear()), Err(Missing("sandbox_id")));
    assert_eq!(with(|r| r.volume_id.clear()), Err(Missing("volume_id")));
    assert_eq!(
        with(|r| r.filesystem_uuid.clear()),
        Err(Missing("filesystem_uuid"))
    );
    // One spelling only: upper case, braces, a missing hyphen, a public ID
    // and a short value are all refused.
    for not_a_uuid in [
        "11111111-2222-4333-8444-55555555555A",
        "{1111111-2222-4333-8444-555555555555}",
        "11111111+2222-4333-8444-555555555555",
        "111111112222433384445555555555555555",
        "vol_11111111222243338444555555555555",
        "11111111-2222-4333-8444-55555555555",
    ] {
        let volume = AttachVolumeRequest {
            volume_id: not_a_uuid.into(),
            ..base.clone()
        };
        assert_eq!(
            volume.validate(),
            Err(NotAUuid("volume_id")),
            "{not_a_uuid}"
        );
        let filesystem = AttachVolumeRequest {
            filesystem_uuid: not_a_uuid.into(),
            ..base.clone()
        };
        assert_eq!(
            filesystem.validate(),
            Err(NotAUuid("filesystem_uuid")),
            "{not_a_uuid}"
        );
    }
    assert_eq!(with(|r| r.access = 0), Err(UnsupportedAccess(0)));
    assert_eq!(with(|r| r.access = 99), Err(UnsupportedAccess(99)));
    for path in ["", "data", "/", "/data/", "/data/../etc", "//data", "/a\0b"] {
        let request = AttachVolumeRequest {
            path: path.into(),
            ..base.clone()
        };
        assert_eq!(request.validate(), Err(InvalidPath), "{path:?}");
    }
    for subpath in ["", ".", "/abs", "a/../b", "./a", "a/"] {
        let request = AttachVolumeRequest {
            subpath: Some(subpath.into()),
            ..base.clone()
        };
        assert_eq!(request.validate(), Err(InvalidSubpath), "{subpath:?}");
    }
}

/// `attach_request()` as it was encoded before the request had a layer list.
const ATTACH_WITHOUT_LIST_HEX: &str = "\
    0a096f702d61747461636812057362782d311a2430303030303030302d303030302d\
    343030302d383030302d3030303030303030303030312a052f646174613002422431\
    313131313131312d323232322d343333332d383434342d353535353535353535353535";

#[test]
fn an_attach_request_without_a_layer_list_adds_no_byte() {
    let request = attach_request();
    assert_eq!(request.layer_list, None);
    assert_eq!(request.validate(), Ok(()));
    let hex: String = request
        .encode_to_vec()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    assert_eq!(hex, ATTACH_WITHOUT_LIST_HEX);
}

#[test]
fn a_layer_list_holds_at_most_255_layers() {
    assert_eq!(check_with(layer_list(255)), Ok(()));
    assert_eq!(
        check_with(layer_list(256)),
        Err(VolumeRequestError::LayerList("more than 255 layers"))
    );
}

#[test]
fn a_layer_list_names_its_organization_by_uuid() {
    for (org_id, refusal) in [
        ("", VolumeRequestError::Missing("org_id")),
        (
            "44444444-0000-4000-8000-00000000000A",
            VolumeRequestError::NotAUuid("org_id"),
        ),
    ] {
        let list = VolumeLayerList {
            org_id: org_id.into(),
            ..layer_list(1)
        };
        assert_eq!(check_with(list), Err(refusal), "{org_id:?}");
    }
}

#[test]
fn a_layer_is_named_by_uuids() {
    use VolumeRequestError::NotAUuid;

    let with = |change: fn(&mut VolumeLayer)| {
        let mut list = layer_list(2);
        change(&mut list.layers[1]);
        check_with(list)
    };
    assert_eq!(
        with(|l| l.layer_id = "layer-1".into()),
        Err(NotAUuid("layer_id"))
    );
    assert_eq!(
        with(|l| l.home_volume_id = "vol_1".into()),
        Err(NotAUuid("home_volume_id"))
    );
    assert_eq!(
        with(|l| l.sealed_node_id = "node-1".into()),
        Err(NotAUuid("sealed_node_id"))
    );
}

#[test]
fn a_layer_named_twice_is_refused() {
    let mut list = layer_list(3);
    list.layers[2].layer_id = list.layers[0].layer_id.clone();
    assert_eq!(
        check_with(list),
        Err(VolumeRequestError::LayerList("a layer is named twice"))
    );
}

#[test]
fn layers_with_list_version_0_are_refused() {
    let list = VolumeLayerList {
        list_version: 0,
        ..layer_list(1)
    };
    assert_eq!(
        check_with(list),
        Err(VolumeRequestError::LayerList("layers with version 0"))
    );
}

#[test]
fn a_layer_list_counter_fits_a_signed_64_bit_value() {
    let largest = i64::MAX.unsigned_abs();
    let at_the_limit = VolumeLayerList {
        list_version: largest,
        node_counter: largest,
        ..layer_list(1)
    };
    assert_eq!(check_with(at_the_limit.clone()), Ok(()));
    let refusal = Err(VolumeRequestError::LayerList(
        "a counter above the largest signed 64-bit value",
    ));
    for list in [
        VolumeLayerList {
            list_version: largest + 1,
            ..at_the_limit.clone()
        },
        VolumeLayerList {
            node_counter: largest + 1,
            ..at_the_limit
        },
    ] {
        assert_eq!(check_with(list.clone()), refusal, "{list:?}");
    }
}

#[test]
fn the_first_failed_check_of_a_layer_list_is_the_answer() {
    use VolumeRequestError::{InvalidPath, LayerList, NotAUuid};

    let mut list = layer_list(256);
    list.org_id = "org".into();
    list.layers[0].layer_id = "layer".into();
    assert_eq!(
        check_with(list.clone()),
        Err(LayerList("more than 255 layers"))
    );
    // The checks of the request itself come before those of its list.
    let request = AttachVolumeRequest {
        path: "data".into(),
        layer_list: Some(list.clone()),
        ..attach_request()
    };
    assert_eq!(request.validate(), Err(InvalidPath));
    list.layers.truncate(3);
    assert_eq!(check_with(list.clone()), Err(NotAUuid("org_id")));
    list.org_id = layer_list(0).org_id;
    // Every UUID is checked before a layer is looked for twice.
    list.layers[0] = layer(1);
    list.layers[2].sealed_node_id = "node".into();
    list.list_version = 0;
    list.node_counter = u64::MAX;
    assert_eq!(check_with(list.clone()), Err(NotAUuid("sealed_node_id")));
    list.layers[2] = layer(2);
    assert_eq!(
        check_with(list.clone()),
        Err(LayerList("a layer is named twice"))
    );
    list.layers[0] = layer(0);
    assert_eq!(check_with(list), Err(LayerList("layers with version 0")));
}

#[test]
fn a_layer_list_may_be_empty_or_hold_a_layer_of_size_0() {
    let mut mixed = layer_list(2);
    mixed.layers[0].size_bytes = 0;
    // A layer that is stored may come after one that is not.
    mixed.layers[0].stored = false;
    let no_layers = layer_list(0);
    let new_volume = VolumeLayerList {
        list_version: 0,
        ..layer_list(0)
    };
    for list in [mixed, no_layers, new_volume] {
        assert_eq!(check_with(list.clone()), Ok(()), "{list:?}");
    }
}

#[test]
fn a_detach_request_needs_its_four_ids() {
    use VolumeRequestError::Missing;

    let base = detach_request();
    assert_eq!(base.validate(), Ok(()));
    let with = |change: fn(&mut DetachVolumeRequest)| {
        let mut request = base.clone();
        change(&mut request);
        request.validate()
    };
    assert_eq!(
        with(|r| r.operation_id.clear()),
        Err(Missing("operation_id"))
    );
    assert_eq!(with(|r| r.sandbox_id.clear()), Err(Missing("sandbox_id")));
    assert_eq!(with(|r| r.volume_id.clear()), Err(Missing("volume_id")));
    assert_eq!(
        with(|r| r.volume_id = "VOLUME".into()),
        Err(VolumeRequestError::NotAUuid("volume_id"))
    );
    assert_eq!(
        with(|r| r.attach_operation_id.clear()),
        Err(Missing("attach_operation_id"))
    );
}

#[test]
fn an_attach_reply_frees_the_volume_only_with_full_proof() {
    use AttachOutcome as O;

    // (outcome, reason left on the volume, may the volume be used again when
    // the worker sends full proof)
    let rows = [
        (O::Attached, None, false),
        (O::DeviceAttachFailed, Some("device_attach_failed"), true),
        (O::MountFailed, Some("mount_failed"), true),
        (
            O::AttachOutcomeUnknown,
            Some("attach_outcome_unknown"),
            false,
        ),
        (O::Unspecified, Some("attach_outcome_unknown"), false),
        (O::LiveAttachUnsupported, None, true),
        (O::SandboxNotRunning, None, true),
        (O::SlotOutOfRange, None, true),
        (O::SlotTaken, None, true),
        (O::VolumeAlreadyAttached, None, false),
        (O::ReadOnly, None, true),
        (O::PathNotEmpty, None, true),
    ];
    for (outcome, reason, reusable) in rows {
        let reply = |cleanup| AttachVolumeResponse {
            outcome: outcome.into(),
            cleanup,
        };
        assert_eq!(
            reply(None)
                .failure_reason()
                .map(AttachFailureReason::as_str),
            reason,
            "{outcome:?}"
        );
        assert_eq!(
            reply(proof(true, true)).safe_to_reuse(),
            reusable,
            "{outcome:?}"
        );
        for partial in [
            None,
            proof(true, false),
            proof(false, true),
            proof(false, false),
        ] {
            assert!(!reply(partial).safe_to_reuse(), "{outcome:?} {partial:?}");
        }
    }
}

#[test]
fn a_detach_reply_is_disconnected_only_when_the_worker_says_so() {
    use DetachOutcome as O;

    let rows = [
        (O::Detached, true),
        (O::AttachmentNotFound, true),
        (O::Unspecified, false),
        (O::UnmountFailed, false),
        (O::DeviceDetachFailed, false),
        (O::DetachOutcomeUnknown, false),
        (O::LiveAttachUnsupported, false),
        (O::SandboxNotRunning, false),
    ];
    for (outcome, with_proof) in rows {
        let reply = |cleanup| DetachVolumeResponse {
            outcome: outcome.into(),
            cleanup,
        };
        assert_eq!(
            reply(proof(true, false)).disconnected(),
            with_proof,
            "{outcome:?}"
        );
        assert!(!reply(None).disconnected(), "{outcome:?}");
        assert!(!reply(proof(false, true)).disconnected(), "{outcome:?}");
    }
}

#[test]
fn only_a_known_outcome_or_an_old_worker_is_a_clear_answer() {
    let attached = AttachVolumeResponse {
        outcome: AttachOutcome::MountFailed.into(),
        cleanup: proof(true, false),
    };
    assert_eq!(attach_reply(Ok(Response::new(attached))), attached);
    let detached = DetachVolumeResponse {
        outcome: DetachOutcome::Detached.into(),
        cleanup: proof(true, false),
    };
    assert_eq!(detach_reply(Ok(Response::new(detached))), detached);

    // 0 is a reply with no outcome; 99 is one from a newer worker. Evidence
    // that comes with either is dropped.
    for outcome in [0, 99] {
        let attach = attach_reply(Ok(Response::new(AttachVolumeResponse {
            outcome,
            cleanup: proof(true, true),
        })));
        assert_eq!(attach.outcome(), AttachOutcome::AttachOutcomeUnknown);
        assert_eq!(attach.cleanup, None);
        let detach = detach_reply(Ok(Response::new(DetachVolumeResponse {
            outcome,
            cleanup: proof(true, true),
        })));
        assert_eq!(detach.outcome(), DetachOutcome::DetachOutcomeUnknown);
        assert_eq!(detach.cleanup, None);
    }
    for code in [
        Code::Unavailable,
        Code::DeadlineExceeded,
        Code::Cancelled,
        Code::Internal,
        Code::InvalidArgument,
        Code::AlreadyExists,
    ] {
        let attach = attach_reply(Err(Status::new(code, "x")));
        assert_eq!(
            attach.outcome(),
            AttachOutcome::AttachOutcomeUnknown,
            "{code:?}"
        );
        assert!(!attach.safe_to_reuse());
        let detach = detach_reply(Err(Status::new(code, "x")));
        assert_eq!(
            detach.outcome(),
            DetachOutcome::DetachOutcomeUnknown,
            "{code:?}"
        );
        assert!(!detach.disconnected());
    }
    let attach = attach_reply(Err(Status::unimplemented("no such method")));
    assert_eq!(attach.outcome(), AttachOutcome::LiveAttachUnsupported);
    assert_eq!(attach.failure_reason(), None);
    assert!(!attach.safe_to_reuse());
    let detach = detach_reply(Err(Status::unimplemented("no such method")));
    assert_eq!(detach.outcome(), DetachOutcome::LiveAttachUnsupported);
    assert!(!detach.disconnected());
}

/// What the `authorization` header of a request held. It keeps no header
/// value, so a compare that fails cannot print one.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Authorization {
    TestToken,
    Other,
    Absent,
}

/// The method and the authorization of each request, in order.
type Received = Arc<Mutex<Vec<(String, Authorization)>>>;

/// The body of each request, in order.
type Bodies = Arc<Mutex<Vec<Vec<u8>>>>;

/// A worker that knows no method: it keeps what each request carried and
/// answers every path with `code`, as a worker built before the volume calls
/// does with UNIMPLEMENTED.
#[derive(Clone)]
struct CountingWorker {
    received: Received,
    bodies: Bodies,
    code: Code,
}

impl tower::Service<http::Request<Body>> for CountingWorker {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let method = request.uri().path().rsplit('/').next();
        let expected = format!("Bearer {OWNED_TOKEN}");
        let authorization = match request.headers().get(http::header::AUTHORIZATION) {
            Some(value) if value.as_bytes() == expected.as_bytes() => Authorization::TestToken,
            Some(_) => Authorization::Other,
            None => Authorization::Absent,
        };
        self.received
            .lock()
            .unwrap()
            .push((method.unwrap_or_default().to_owned(), authorization));
        let response = http::Response::builder()
            .status(200)
            .header("content-type", "application/grpc")
            .header("grpc-status", (self.code as i32).to_string())
            .body(Body::empty())
            .expect("build gRPC status response");
        let bodies = self.bodies.clone();
        Box::pin(async move {
            let body = request.into_body().collect().await.expect("a body");
            bodies.lock().unwrap().push(body.to_bytes().to_vec());
            Ok(response)
        })
    }
}

async fn client_of(code: Code) -> (RuntimeClient, Received) {
    let received = Received::default();
    let worker = CountingWorker {
        received: received.clone(),
        bodies: Bodies::default(),
        code,
    };
    (client_to(worker).await, received)
}

async fn client_to(worker: CountingWorker) -> RuntimeClient {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .serve_with_incoming_shutdown(
                worker,
                TcpListenerStream::new(listener),
                std::future::pending(),
            )
            .await
            .expect("serve the counting worker");
    });
    let channel = node_api_endpoint(&addr, Duration::from_secs(3), Duration::from_secs(10))
        .unwrap()
        .connect()
        .await
        .unwrap();
    RuntimeClient::new(channel, addr)
}

const OWNED_TOKEN: &str = "volume-test-token-of-a-file";

/// The time limit of a call whose worker answers at once. It is far above
/// the time of an answer, and below the limits of each channel of these tests.
const AMPLE_TIME: Duration = Duration::from_secs(5);

// The token path names a file of this test, as the simulator's test process
// does: with none, the client reads the token file of the host when it has
// one. The fallback variable is removed, so no token of the host is left to
// fall back to. The parent keeps the file until its child exits.
fn enter_client_process() -> bool {
    let tokens = tempfile::tempdir().expect("create test token directory");
    let node_api = tokens.path().join("node-api.token");
    std::fs::write(&node_api, OWNED_TOKEN).expect("write node-api token");
    enter_client_process_with_token_path(node_api.as_os_str())
}

fn enter_client_process_with_token_path(path: &std::ffi::OsStr) -> bool {
    pplx_space_test_env::enter_test_process(&[
        (
            "SPACE_INTERNAL_RPC_INSECURE_DEV",
            Some(std::ffi::OsStr::new("true")),
        ),
        (SPACE_INTERNAL_TOKEN_ENV, None),
        (SPACE_NODE_API_TOKEN_PATH_ENV, Some(path)),
    ])
}

#[tokio::test]
async fn each_volume_call_is_sent_once_and_an_invalid_one_is_not_sent() {
    if !enter_client_process() {
        return;
    }
    // Checked before anything resolves a token, and no message holds a value:
    // a token of the host must not reach the output of a failing run.
    let file_is_pinned = std::env::var_os(SPACE_NODE_API_TOKEN_PATH_ENV)
        .and_then(|path| std::fs::read_to_string(path).ok())
        .is_some_and(|token| token == OWNED_TOKEN);
    assert!(
        file_is_pinned,
        "the token path does not name the file of this test"
    );
    assert!(
        std::env::var_os(SPACE_INTERNAL_TOKEN_ENV).is_none(),
        "the fallback token variable is set"
    );
    // This process resolves the node API token from this test's file.
    let resolved = space_bearer_token(SpaceBearerToken::NodeApi);
    assert!(
        matches!(resolved.as_deref(), Ok(OWNED_TOKEN)),
        "the node API token is not the one of this test's file"
    );
    let one_of_each = [
        ("AttachVolume".to_owned(), Authorization::TestToken),
        ("DetachVolume".to_owned(), Authorization::TestToken),
    ];

    // An old worker: one request each, a refusal that proves nothing.
    let (mut client, received) = client_of(Code::Unimplemented).await;
    let attach = client
        .attach_volume_once(attach_request(), AMPLE_TIME)
        .await
        .unwrap();
    assert_eq!(attach.outcome(), AttachOutcome::LiveAttachUnsupported);
    assert_eq!(received.lock().unwrap().len(), 1);
    let detach = client
        .detach_volume_once(detach_request(), AMPLE_TIME)
        .await
        .unwrap();
    assert_eq!(detach.outcome(), DetachOutcome::LiveAttachUnsupported);
    assert_eq!(received.lock().unwrap().len(), 2);

    // A request that fails its check never reaches the worker.
    let invalid = AttachVolumeRequest {
        path: "data".into(),
        ..attach_request()
    };
    assert_eq!(
        client.attach_volume_once(invalid, AMPLE_TIME).await,
        Err(VolumeRequestError::InvalidPath)
    );
    let invalid = DetachVolumeRequest {
        attach_operation_id: String::new(),
        ..detach_request()
    };
    assert_eq!(
        client.detach_volume_once(invalid, AMPLE_TIME).await,
        Err(VolumeRequestError::Missing("attach_operation_id"))
    );
    assert_eq!(*received.lock().unwrap(), one_of_each);

    // A worker that answers "unavailable" is not asked a second time.
    let (mut client, received) = client_of(Code::Unavailable).await;
    let attach = client
        .attach_volume_once(attach_request(), AMPLE_TIME)
        .await
        .unwrap();
    assert_eq!(attach.outcome(), AttachOutcome::AttachOutcomeUnknown);
    assert_eq!(
        attach.failure_reason(),
        Some(AttachFailureReason::AttachOutcomeUnknown)
    );
    let detach = client
        .detach_volume_once(detach_request(), AMPLE_TIME)
        .await
        .unwrap();
    assert_eq!(detach.outcome(), DetachOutcome::DetachOutcomeUnknown);
    assert_eq!(*received.lock().unwrap(), one_of_each);
}

/// The time limit of a call that gets no answer.
const SHORT_TIME: Duration = Duration::from_millis(500);
/// How much later than its time limit a call may end on a loaded machine
/// before a test calls it late. It is far below [`HUNG`].
const SLACK: Duration = Duration::from_secs(1);
/// [`SHORT_TIME`] as a worker is told it: in the unit that tonic picks for it.
const SHORT_TIME_TOLD: &str = "500000u";
/// Only here so that a call that never ends fails its test and does not hang
/// it. It is far above [`SHORT_TIME`] and far below [`CHANNEL_TIME`].
const HUNG: Duration = Duration::from_secs(10);
/// The limits of a channel whose own limits must not end a call.
const CHANNEL_TIME: Duration = Duration::from_secs(60);

/// A worker that keeps the deadline of each call, and the body of each call it
/// answers. With `replies` it answers an attach and a detach with them; with
/// none it never answers.
#[derive(Clone, Default)]
struct TimedWorker {
    deadlines: Arc<Mutex<Vec<Option<String>>>>,
    /// For each request: whether it had one `authorization` value and that was
    /// the test token. No header value is kept.
    authorizations: Arc<Mutex<Vec<bool>>>,
    bodies: Arc<Mutex<Vec<bytes::Bytes>>>,
    replies: Option<(AttachVolumeResponse, DetachVolumeResponse)>,
}

impl TimedWorker {
    fn deadlines(&self) -> Vec<Option<String>> {
        self.deadlines.lock().unwrap().clone()
    }
}

impl tower::Service<http::Request<Body>> for TimedWorker {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let deadline = request.headers().get("grpc-timeout");
        let deadline = deadline.map(|value| value.to_str().expect("ASCII").to_owned());
        self.deadlines.lock().unwrap().push(deadline);
        let expected = format!("Bearer {OWNED_TOKEN}");
        let values: Vec<_> = request.headers().get_all("authorization").iter().collect();
        self.authorizations
            .lock()
            .unwrap()
            .push(values.len() == 1 && values[0].as_bytes() == expected.as_bytes());
        let Some((attach, detach)) = &self.replies else {
            return Box::pin(std::future::pending());
        };
        // Any other call gets the empty message.
        let message = match request.uri().path().rsplit('/').next() {
            Some("AttachVolume") => attach.encode_to_vec(),
            Some("DetachVolume") => detach.encode_to_vec(),
            _ => Vec::new(),
        };
        // One message that is not compressed, then the status OK.
        let length = u32::try_from(message.len()).expect("a short message");
        let mut frame = vec![0];
        frame.extend_from_slice(&length.to_be_bytes());
        frame.extend_from_slice(&message);
        let mut trailers = http::HeaderMap::new();
        trailers.insert("grpc-status", http::HeaderValue::from_static("0"));
        let body = http_body_util::Full::new(bytes::Bytes::from(frame))
            .with_trailers(std::future::ready(Some(Ok(trailers))));
        let response = http::Response::builder()
            .status(200)
            .header("content-type", "application/grpc")
            .body(Body::new(body))
            .expect("build gRPC response");
        let bodies = self.bodies.clone();
        let body = request.into_body();
        Box::pin(async move {
            let sent = body.collect().await.expect("read the request").to_bytes();
            bodies.lock().unwrap().push(sent);
            Ok(response)
        })
    }
}

/// A client of `worker`, on a channel with limits far above each time limit
/// of these tests.
async fn client_of_timed(worker: TimedWorker) -> RuntimeClient {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .serve_with_incoming_shutdown(
                worker,
                TcpListenerStream::new(listener),
                std::future::pending(),
            )
            .await
            .expect("serve the timed worker");
    });
    let channel = node_api_endpoint(&addr, CHANNEL_TIME, CHANNEL_TIME)
        .unwrap()
        .connect()
        .await
        .unwrap();
    RuntimeClient::new(channel, addr)
}

/// An attach reply and a detach reply that each carry cleanup evidence.
fn replies_with_proof() -> (AttachVolumeResponse, DetachVolumeResponse) {
    (
        AttachVolumeResponse {
            outcome: AttachOutcome::PathNotEmpty.into(),
            cleanup: proof(true, true),
        },
        DetachVolumeResponse {
            outcome: DetachOutcome::Detached.into(),
            cleanup: proof(true, false),
        },
    )
}

const ATTACH_UNKNOWN: AttachVolumeResponse = AttachVolumeResponse {
    outcome: AttachOutcome::AttachOutcomeUnknown as i32,
    cleanup: None,
};
const DETACH_UNKNOWN: DetachVolumeResponse = DetachVolumeResponse {
    outcome: DetachOutcome::DetachOutcomeUnknown as i32,
    cleanup: None,
};

#[tokio::test]
async fn a_volume_call_with_no_answer_ends_at_its_time_limit() {
    if !enter_client_process() {
        return;
    }
    let worker = TimedWorker::default();
    let mut client = client_of_timed(worker.clone()).await;

    let started = Instant::now();
    let call = client.attach_volume_once(attach_request(), SHORT_TIME);
    let attach = tokio::time::timeout(HUNG, call).await.expect("it ends");
    let took = started.elapsed();
    assert!(
        took >= SHORT_TIME && took < SHORT_TIME + SLACK,
        "attach took {took:?}"
    );
    // No answer proves nothing: the outcome is unknown, with no evidence.
    assert_eq!(attach, Ok(ATTACH_UNKNOWN));
    assert_eq!(worker.deadlines(), [Some(SHORT_TIME_TOLD.to_owned())]);

    let started = Instant::now();
    let call = client.detach_volume_once(detach_request(), SHORT_TIME);
    let detach = tokio::time::timeout(HUNG, call).await.expect("it ends");
    let took = started.elapsed();
    assert!(
        took >= SHORT_TIME && took < SHORT_TIME + SLACK,
        "detach took {took:?}"
    );
    assert_eq!(detach, Ok(DETACH_UNKNOWN));
    // The worker was told the limit of each call, and got each call once.
    assert_eq!(
        worker.deadlines(),
        [
            Some(SHORT_TIME_TOLD.to_owned()),
            Some(SHORT_TIME_TOLD.to_owned())
        ]
    );
}

#[tokio::test]
async fn a_volume_call_with_a_zero_time_limit_is_not_sent() {
    if !enter_client_process() {
        return;
    }
    let (mut client, received) = client_of(Code::Unavailable).await;
    assert_eq!(
        client
            .attach_volume_once(attach_request(), Duration::ZERO)
            .await,
        Err(VolumeRequestError::ZeroTimeLimit)
    );
    assert_eq!(
        client
            .detach_volume_once(detach_request(), Duration::ZERO)
            .await,
        Err(VolumeRequestError::ZeroTimeLimit)
    );

    // A request that fails its check gives that error first, with any time.
    for time_left in [AMPLE_TIME, Duration::ZERO] {
        let invalid = AttachVolumeRequest {
            path: "data".into(),
            ..attach_request()
        };
        assert_eq!(
            client.attach_volume_once(invalid, time_left).await,
            Err(VolumeRequestError::InvalidPath)
        );
        let invalid = DetachVolumeRequest {
            attach_operation_id: String::new(),
            ..detach_request()
        };
        assert_eq!(
            client.detach_volume_once(invalid, time_left).await,
            Err(VolumeRequestError::Missing("attach_operation_id"))
        );
    }
    assert!(received.lock().unwrap().is_empty());

    // The worker is there: the same client sends a call that has time.
    let attach = client
        .attach_volume_once(attach_request(), AMPLE_TIME)
        .await;
    assert_eq!(attach, Ok(ATTACH_UNKNOWN));
    assert_eq!(received.lock().unwrap().len(), 1);
}

/// A client on a connection that is never made: no worker is told a deadline,
/// so only the wait of the client itself can end a call.
fn client_never_connected() -> RuntimeClient {
    let channel = node_api_endpoint("127.0.0.1:1", CHANNEL_TIME, CHANNEL_TIME)
        .unwrap()
        .connect_with_connector_lazy(tower::service_fn(|_: http::Uri| {
            std::future::pending::<
                Result<hyper_util::rt::TokioIo<tokio::net::TcpStream>, std::io::Error>,
            >()
        }));
    RuntimeClient::new(channel, "127.0.0.1:1")
}

#[tokio::test]
async fn a_volume_call_on_a_connection_never_made_ends_at_its_time_limit() {
    if !enter_client_process() {
        return;
    }
    // No worker is told a deadline here, so only the wait of the client can
    // end the call.
    let mut client = client_never_connected();

    let started = Instant::now();
    let call = client.attach_volume_once(attach_request(), SHORT_TIME);
    let attach = tokio::time::timeout(HUNG, call).await.expect("it ends");
    let took = started.elapsed();
    assert!(
        took >= SHORT_TIME && took < SHORT_TIME + SLACK,
        "attach took {took:?}"
    );
    assert_eq!(attach, Ok(ATTACH_UNKNOWN));

    let started = Instant::now();
    let call = client.detach_volume_once(detach_request(), SHORT_TIME);
    let detach = tokio::time::timeout(HUNG, call).await.expect("it ends");
    let took = started.elapsed();
    assert!(
        took >= SHORT_TIME && took < SHORT_TIME + SLACK,
        "detach took {took:?}"
    );
    assert_eq!(detach, Ok(DETACH_UNKNOWN));
}

#[tokio::test]
async fn a_time_limit_above_one_hour_is_told_to_the_worker_as_one_hour() {
    if !enter_client_process() {
        return;
    }
    let worker = TimedWorker {
        replies: Some(replies_with_proof()),
        ..TimedWorker::default()
    };
    let mut client = client_of_timed(worker.clone()).await;
    // One hour, the first time above it, and a time that no deadline header
    // can carry: uncut, the worker would be told no limit at all.
    let times = [
        Duration::from_secs(3600),
        Duration::from_millis(3_600_001),
        Duration::MAX,
    ];
    for time_left in times {
        let attach = client.attach_volume_once(attach_request(), time_left);
        assert_eq!(attach.await, Ok(replies_with_proof().0), "{time_left:?}");
        let detach = client.detach_volume_once(detach_request(), time_left);
        assert_eq!(detach.await, Ok(replies_with_proof().1), "{time_left:?}");
    }
    // One hour in the unit that tonic picks for it, for each of the six calls.
    assert_eq!(worker.deadlines(), vec![Some("3600000m".to_owned()); 6]);
}

#[tokio::test]
async fn an_answer_inside_the_time_limit_passes_unchanged() {
    if !enter_client_process() {
        return;
    }
    let (attached, detached) = replies_with_proof();
    let worker = TimedWorker {
        replies: Some(replies_with_proof()),
        ..TimedWorker::default()
    };
    let mut client = client_of_timed(worker.clone()).await;

    // The reply is the one of the worker, cleanup evidence included.
    let attach = client
        .attach_volume_once(attach_request(), AMPLE_TIME)
        .await;
    assert_eq!(attach, Ok(attached));
    let detach = client
        .detach_volume_once(detach_request(), AMPLE_TIME)
        .await;
    assert_eq!(detach, Ok(detached));
    // Five seconds in the unit that tonic picks for it.
    assert_eq!(
        worker.deadlines(),
        [Some("5000000u".to_owned()), Some("5000000u".to_owned())]
    );
}

#[tokio::test]
async fn the_wait_of_the_client_itself_is_under_twice_the_limit() {
    if !enter_client_process() {
        return;
    }
    let mut client = client_never_connected();
    let limit = Duration::from_millis(700);
    // Under twice the limit, with room for a loaded machine on both sides.
    let late = limit * 7 / 4;

    let started = Instant::now();
    let attach = client.attach_volume_once(attach_request(), limit).await;
    let took = started.elapsed();
    assert_eq!(attach, Ok(ATTACH_UNKNOWN));
    assert!(took >= limit && took < late, "attach took {took:?}");

    let started = Instant::now();
    let detach = client.detach_volume_once(detach_request(), limit).await;
    let took = started.elapsed();
    assert_eq!(detach, Ok(DETACH_UNKNOWN));
    assert!(took >= limit && took < late, "detach took {took:?}");
}

/// Runs the test in a child whose token path is a named pipe, where a read
/// stalls until a writer opens the pipe. In the child, gives the path.
fn enter_client_process_with_token_pipe() -> Option<std::path::PathBuf> {
    let tokens = tempfile::tempdir().expect("create test token directory");
    let pipe = tokens.path().join("node-api.token");
    make_pipe(&pipe);
    enter_client_process_with_token_path(pipe.as_os_str()).then(|| {
        // The runtime of a test waits for a read that waits in the pipe, so a
        // faulty test could hang: this ends the child process, which fails it.
        std::thread::spawn(|| {
            std::thread::sleep(HUNG * 3);
            eprintln!("a test of the token pipe did not end");
            std::process::exit(101);
        });
        let path = std::env::var_os(SPACE_NODE_API_TOKEN_PATH_ENV);
        path.expect("the pipe of the parent").into()
    })
}

fn make_pipe(pipe: &std::path::Path) {
    let made = std::process::Command::new("mkfifo").arg(pipe).status();
    assert!(made.expect("run mkfifo").success(), "mkfifo failed");
}

/// Puts a new pipe in the place of `pipe`. A token that was read is kept for a
/// second under the time its file had, and a write into a pipe does not move
/// that time on every file system (overlayfs does not). A new pipe has a new
/// time, so the next call opens it and does not take the kept token.
fn renew(pipe: &std::path::Path) {
    let next = pipe.with_extension("next");
    make_pipe(&next);
    std::fs::rename(next, pipe).expect("put a new pipe in place");
}

/// The flag of Linux, and of macOS, for an open that does not wait.
const O_NONBLOCK: i32 = if cfg!(target_os = "macos") {
    0x4
} else {
    0o4000
};

/// Opens `pipe` to write as soon as a reader has it open. With no reader for
/// [`HUNG`] it fails, so that no writer waits for ever.
fn open_to_write(pipe: &std::path::Path) -> std::fs::File {
    use std::os::unix::fs::OpenOptionsExt;

    let since = Instant::now();
    loop {
        let opened = std::fs::OpenOptions::new()
            .write(true)
            .custom_flags(O_NONBLOCK)
            .open(pipe);
        match opened {
            Ok(writer) => return writer,
            // The open fails while no reader has the pipe open.
            Err(error) => assert!(
                since.elapsed() < HUNG,
                "no read opened the token pipe: {error}"
            ),
        }
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// Writes the test token into `writer`, the write end of a token pipe.
fn write_token(mut writer: std::fs::File) {
    std::io::Write::write_all(&mut writer, OWNED_TOKEN.as_bytes())
        .expect("write the token into the pipe");
}

/// Writes the test token into `pipe` after `delay`.
fn feed_after(pipe: &std::path::Path, delay: Duration) -> std::thread::JoinHandle<()> {
    renew(pipe);
    let pipe = pipe.to_owned();
    std::thread::spawn(move || {
        std::thread::sleep(delay);
        write_token(open_to_write(&pipe));
    })
}

/// The latest a stalled token read is released. It is above [`SHORT_TIME`]
/// plus [`SLACK`], so a call that waits for the read ends late.
const STALL: Duration = Duration::from_secs(2);

/// Writes the test token into `pipe` when the returned sender is dropped, or
/// after [`STALL`] if the test cannot drop it because its call is stalled.
fn feed_on_release(
    pipe: &std::path::Path,
) -> (std::sync::mpsc::Sender<()>, std::thread::JoinHandle<()>) {
    renew(pipe);
    let pipe = pipe.to_owned();
    let (release, released) = std::sync::mpsc::channel();
    let writer = std::thread::spawn(move || {
        // Both ends of the wait, a drop and the bound, lead to the write.
        let _ = released.recv_timeout(STALL);
        write_token(open_to_write(&pipe));
    });
    (release, writer)
}

/// Writes the test token into `pipe` `delay` after a reader has opened it, so
/// the read takes `delay` or more, however late it starts.
fn feed_once_read(pipe: &std::path::Path, delay: Duration) -> std::thread::JoinHandle<()> {
    renew(pipe);
    let pipe = pipe.to_owned();
    std::thread::spawn(move || {
        let writer = open_to_write(&pipe);
        std::thread::sleep(delay);
        write_token(writer);
    })
}

/// Runs `call`, whose token read does not end, against the paused clock: it
/// still runs just before [`SHORT_TIME`] and has ended just after it. The
/// clock does not move by itself while the read runs, so only this moves it.
async fn end_at_the_limit<T>(call: impl Future<Output = T>) -> T {
    let step = Duration::from_millis(5);
    let real = Instant::now();
    let mut call = std::pin::pin!(call);
    let mut poll = async || std::future::poll_fn(|cx| Poll::Ready(call.as_mut().poll(cx))).await;
    assert!(poll().await.is_pending(), "ended before any time passed");
    tokio::time::advance(SHORT_TIME - step).await;
    assert!(poll().await.is_pending(), "ended before its limit");
    tokio::time::advance(step * 2).await;
    let Poll::Ready(answer) = poll().await else {
        panic!("still runs after its limit");
    };
    // A read on the thread of the runtime would hold the call until the pipe
    // is written, after [`STALL`].
    let real = real.elapsed();
    assert!(real < SLACK, "the call held the thread for {real:?}");
    answer
}

#[tokio::test]
async fn a_volume_call_whose_token_read_stalls_ends_in_time_and_is_never_sent() {
    let Some(pipe) = enter_client_process_with_token_pipe() else {
        return;
    };
    let (mut client, received) = client_of(Code::Unimplemented).await;
    let requests = || received.lock().unwrap().len();
    // Time for a request that was sent late to reach the worker.
    let settle = Duration::from_millis(200);

    let (release, writer) = feed_on_release(&pipe);
    tokio::time::pause();
    let attach = end_at_the_limit(client.attach_volume_once(attach_request(), SHORT_TIME)).await;
    let at_the_end = requests();
    drop(release);
    writer.join().expect("the writer of the pipe");
    // A request on its way needs real time to arrive.
    tokio::time::resume();
    tokio::time::sleep(settle).await;
    let later = requests();
    assert_eq!(attach, Ok(ATTACH_UNKNOWN));
    assert_eq!((at_the_end, later), (0, 0));

    let (release, writer) = feed_on_release(&pipe);
    tokio::time::pause();
    let detach = end_at_the_limit(client.detach_volume_once(detach_request(), SHORT_TIME)).await;
    let at_the_end = requests();
    drop(release);
    writer.join().expect("the writer of the pipe");
    // A request on its way needs real time to arrive.
    tokio::time::resume();
    tokio::time::sleep(settle).await;
    let later = requests();
    assert_eq!(detach, Ok(DETACH_UNKNOWN));
    assert_eq!((at_the_end, later), (0, 0));
}

#[tokio::test]
async fn a_token_read_inside_the_time_limit_leaves_the_call_its_limit() {
    let Some(pipe) = enter_client_process_with_token_pipe() else {
        return;
    };
    let worker = TimedWorker::default();
    let mut client = client_of_timed(worker.clone()).await;
    let delay = Duration::from_millis(200);

    let writer = feed_after(&pipe, delay);
    let started = Instant::now();
    let call = client.attach_volume_once(attach_request(), SHORT_TIME);
    let attach = tokio::time::timeout(HUNG, call).await.expect("it ends");
    let took = started.elapsed();
    writer.join().expect("the writer of the pipe");
    assert!(
        took >= SHORT_TIME && took < SHORT_TIME + SLACK,
        "attach took {took:?}"
    );
    assert_eq!(attach, Ok(ATTACH_UNKNOWN));

    let writer = feed_after(&pipe, delay);
    let started = Instant::now();
    let call = client.detach_volume_once(detach_request(), SHORT_TIME);
    let detach = tokio::time::timeout(HUNG, call).await.expect("it ends");
    let took = started.elapsed();
    writer.join().expect("the writer of the pipe");
    assert!(
        took >= SHORT_TIME && took < SHORT_TIME + SLACK,
        "detach took {took:?}"
    );
    assert_eq!(detach, Ok(DETACH_UNKNOWN));

    // Both were sent, and the worker was told the limit of the caller.
    assert_eq!(
        worker.deadlines(),
        [
            Some(SHORT_TIME_TOLD.to_owned()),
            Some(SHORT_TIME_TOLD.to_owned())
        ]
    );
    assert_eq!(*worker.authorizations.lock().unwrap(), [true, true]);

    // The calls above cannot tell a wait that the read has cut from a wait of
    // the whole limit. Measure the wait after the read on the paused clock,
    // which does not move while the read runs, on a connection never made.
    // The read stays real: the client times it with the standard clock.
    tokio::time::pause();
    let mut client = client_never_connected();
    let limit = Duration::from_secs(10);
    let delay = Duration::from_millis(100);
    // The read leaves at most `limit - delay`.
    let most = limit - delay / 2;

    let writer = feed_once_read(&pipe, delay);
    let before = tokio::time::Instant::now();
    let attach = client.attach_volume_once(attach_request(), limit).await;
    let waited = before.elapsed();
    assert_eq!(attach, Ok(ATTACH_UNKNOWN));
    assert!(
        waited > limit / 2 && waited < most,
        "attach waited {waited:?} after the read"
    );
    writer.join().expect("the writer of the pipe");

    let writer = feed_once_read(&pipe, delay);
    let before = tokio::time::Instant::now();
    let detach = client.detach_volume_once(detach_request(), limit).await;
    let waited = before.elapsed();
    assert_eq!(detach, Ok(DETACH_UNKNOWN));
    assert!(
        waited > limit / 2 && waited < most,
        "detach waited {waited:?} after the read"
    );
    writer.join().expect("the writer of the pipe");
}

#[tokio::test]
async fn a_volume_call_with_a_token_that_cannot_be_read_is_not_sent() {
    let tokens = tempfile::tempdir().expect("create test token directory");
    let missing = tokens.path().join("no-such.token");
    if !enter_client_process_with_token_path(missing.as_os_str()) {
        return;
    }
    let (mut client, received) = client_of(Code::Unimplemented).await;
    let attach = client
        .attach_volume_once(attach_request(), AMPLE_TIME)
        .await;
    assert_eq!(attach, Ok(ATTACH_UNKNOWN));
    let detach = client
        .detach_volume_once(detach_request(), AMPLE_TIME)
        .await;
    assert_eq!(detach, Ok(DETACH_UNKNOWN));
    assert!(received.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_volume_call_sends_the_token_of_the_file_in_one_authorization_header() {
    if !enter_client_process() {
        return;
    }
    let worker = TimedWorker {
        replies: Some(replies_with_proof()),
        ..TimedWorker::default()
    };
    let mut client = client_of_timed(worker.clone()).await;
    let attach = client
        .attach_volume_once(attach_request(), AMPLE_TIME)
        .await;
    assert_eq!(attach, Ok(replies_with_proof().0));
    let detach = client
        .detach_volume_once(detach_request(), AMPLE_TIME)
        .await;
    assert_eq!(detach, Ok(replies_with_proof().1));
    assert_eq!(*worker.authorizations.lock().unwrap(), [true, true]);
}

/// Stalls more calls than the reads that may run at once. The runtime counts
/// the threads it starts, which on this kind of runtime are those of the
/// blocking pool: a read that waits in the pipe holds one.
#[test]
fn stalled_token_reads_hold_no_more_than_their_cap_of_threads() {
    let Some(pipe) = enter_client_process_with_token_pipe() else {
        return;
    };
    let started = Arc::new(AtomicU64::new(0));
    let count = started.clone();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .on_thread_start(move || {
            count.fetch_add(1, Ordering::SeqCst);
        })
        .build()
        .expect("build the runtime");
    runtime.block_on(async {
        let (mut client, received) = client_of(Code::Unimplemented).await;
        let before = started.load(Ordering::SeqCst);
        let reads = || started.load(Ordering::SeqCst) - before;
        let limit = Duration::from_millis(100);
        let mut first_four = Vec::new();
        for _ in 0..4 {
            let call = client.attach_volume_once(attach_request(), limit);
            first_four.push(tokio::time::timeout(HUNG, call).await.expect("it ends"));
        }
        let reads_of_four = reads();

        // A fifth call, and a sixth that shows the error of the token read.
        let since = Instant::now();
        let call = client.detach_volume_once(detach_request(), limit);
        let fifth = tokio::time::timeout(HUNG, call).await.expect("it ends");
        let took = since.elapsed();
        let read = bearer_token_within(SpaceBearerToken::NodeApi, limit);
        let sixth = tokio::time::timeout(HUNG, read).await.expect("it ends");
        let reads_of_all = reads();
        let sent = received.lock().unwrap().len();

        // The reads end: opening the pipe to write wakes each of them. The
        // next call reads a plain file put in the place of the pipe. This runs
        // before the asserts, so a failed one finds no read that still waits.
        let writer = open_to_write(&pipe);
        let file = pipe.with_extension("next");
        std::fs::write(&file, OWNED_TOKEN).expect("write the next token file");
        std::fs::rename(&file, &pipe).expect("replace the pipe");
        write_token(writer);

        assert_eq!(reads_of_four, 4);
        assert_eq!(first_four, [Ok(ATTACH_UNKNOWN); 4]);
        assert_eq!(reads_of_all, 4, "a read beyond the cap started");
        assert_eq!(sent, 0, "a request was sent");
        assert!(took >= limit && took < limit + SLACK, "took {took:?}");
        assert_eq!(fifth, Ok(DETACH_UNKNOWN));
        // The error of the token read names the token, not the worker.
        let status = sixth.expect_err("no token was written");
        assert_eq!(
            (status.code(), status.message()),
            (
                Code::DeadlineExceeded,
                "no bearer token inside the time limit"
            )
        );

        let call = client.attach_volume_once(attach_request(), AMPLE_TIME);
        let attach = tokio::time::timeout(HUNG, call).await.expect("it ends");
        // The worker of this test does not know the method, and says so.
        assert_eq!(
            attach.map(|reply| reply.outcome()),
            Ok(AttachOutcome::LiveAttachUnsupported)
        );
        assert_eq!(received.lock().unwrap().len(), 1);
    });
    runtime.shutdown_timeout(SLACK);
}

#[tokio::test]
async fn an_attach_sends_the_serve_counter_it_is_given() {
    if !enter_client_process() {
        return;
    }
    let bodies = Bodies::default();
    let mut client = client_to(CountingWorker {
        received: Received::default(),
        bodies: bodies.clone(),
        code: Code::Unimplemented,
    })
    .await;
    let request = AttachVolumeRequest {
        serve_counter: (1 << 32) + 7,
        ..attach_request()
    };
    client
        .attach_volume_once(request.clone(), AMPLE_TIME)
        .await
        .unwrap();

    let bodies = bodies.lock().unwrap();
    // Field 13 as a varint is the byte 13 * 8, then the value. It comes last.
    assert!(bodies[0].ends_with(&[13 << 3, 0x87, 0x80, 0x80, 0x80, 0x10]));
    // The five bytes before a gRPC message are its frame.
    let sent = AttachVolumeRequest::decode(&bodies[0][5..]).expect("a request");
    assert_eq!(sent, request);
}

#[tokio::test]
async fn a_layer_list_reaches_the_worker_as_sent() {
    if !enter_client_process() {
        return;
    }
    let worker = TimedWorker {
        replies: Some(replies_with_proof()),
        ..TimedWorker::default()
    };
    let mut client = client_of_timed(worker.clone()).await;
    let mut list = layer_list(2);
    list.layers[1].has_point = true;
    let request = AttachVolumeRequest {
        layer_list: Some(list),
        ..attach_request()
    };

    let attach = client.attach_volume_once(request.clone(), AMPLE_TIME).await;
    assert_eq!(attach, Ok(replies_with_proof().0));
    let bodies = worker.bodies.lock().unwrap().clone();
    assert_eq!(bodies.len(), 1);
    // One message that is not compressed: a flag, four bytes of length, then
    // the message.
    let received = AttachVolumeRequest::decode(&bodies[0][5..]).expect("a request");
    assert_eq!(received, request);
}

/// Frees every read stalled on `pipe`, and leaves a file with `token` there.
/// The pipe is opened for both ends, so this never blocks, stalled read or not.
fn release_stalled_reads(pipe: &std::path::Path, token: &str) {
    let held = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(pipe)
        .unwrap();
    let next = pipe.with_extension("next");
    std::fs::write(&next, token).unwrap();
    std::fs::rename(&next, pipe).unwrap(); // later reads get this file
    drop(held); // stalled reads now end with an empty token
}

// The token read has its own end. Without it, or with a longer one, a call
// outlives the limit its caller gave. The two calls run side by side.
#[tokio::test]
async fn a_token_read_that_never_ends_holds_each_call_only_to_its_limit() {
    let Some(pipe) = enter_client_process_with_token_pipe() else {
        return;
    };
    let (mut attacher, attaches) = client_of(Code::Unimplemented).await;
    let (mut detacher, detaches) = client_of(Code::Unimplemented).await;
    let limit = Duration::from_millis(800);
    // A read that may take twice the limit ends after 1.6 s.
    let late = Duration::from_millis(1200);
    let started = Instant::now();
    let attach = async {
        let answer = attacher.attach_volume_once(attach_request(), limit).await;
        (answer, started.elapsed())
    };
    let detach = async {
        let answer = detacher.detach_volume_once(detach_request(), limit).await;
        (answer, started.elapsed())
    };
    let ((attach, attach_took), (detach, detach_took)) = tokio::join!(attach, detach);
    release_stalled_reads(&pipe, OWNED_TOKEN);
    assert_eq!((attach, detach), (Ok(ATTACH_UNKNOWN), Ok(DETACH_UNKNOWN)));
    for took in [attach_took, detach_took] {
        assert!(took >= limit && took < late, "{took:?}");
    }
    assert!(attaches.lock().unwrap().is_empty());
    assert!(detaches.lock().unwrap().is_empty());
}

/// A token read takes 800 ms of a 1.2 s limit, and the worker never answers.
/// The call ends at the limit, not the limit after the read (2 s).
async fn assert_the_wait_is_only_what_is_left(detach: bool) {
    let Some(pipe) = enter_client_process_with_token_pipe() else {
        return;
    };
    let worker = TimedWorker::default(); // never answers
    let mut client = client_of_timed(worker.clone()).await;
    let limit = Duration::from_millis(1200);
    let late = Duration::from_millis(1600);
    let writer = feed_after(&pipe, Duration::from_millis(800));
    let started = Instant::now();
    if detach {
        let answer = client.detach_volume_once(detach_request(), limit).await;
        assert_eq!(answer, Ok(DETACH_UNKNOWN));
    } else {
        let answer = client.attach_volume_once(attach_request(), limit).await;
        assert_eq!(answer, Ok(ATTACH_UNKNOWN));
    }
    let took = started.elapsed();
    writer.join().unwrap();
    assert_eq!(
        worker.deadlines().len(),
        1,
        "the slow read left time to send"
    );
    assert!(took >= limit && took < late, "{took:?}");
}

#[tokio::test]
async fn an_attach_after_a_slow_token_read_waits_only_for_what_is_left() {
    assert_the_wait_is_only_what_is_left(false).await;
}

#[tokio::test]
async fn a_detach_after_a_slow_token_read_waits_only_for_what_is_left() {
    assert_the_wait_is_only_what_is_left(true).await;
}

// A busy runtime lets the read win over the timer after the limit has passed.
// Nothing is sent then, and the answer is unknown, not a refusal.
#[tokio::test]
async fn a_token_read_past_the_limit_by_a_busy_runtime_is_not_sent() {
    let Some(pipe) = enter_client_process_with_token_pipe() else {
        return;
    };
    let (mut client, received) = client_of(Code::Unimplemented).await;
    let writer = feed_after(&pipe, Duration::from_millis(200));
    let busy = async {
        tokio::task::yield_now().await;
        std::thread::sleep(SHORT_TIME + Duration::from_millis(500));
    };
    let call = client.attach_volume_once(attach_request(), SHORT_TIME);
    let (attach, ()) = tokio::join!(call, busy);
    writer.join().unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(attach, Ok(ATTACH_UNKNOWN));
    assert!(received.lock().unwrap().is_empty());
}

/// The bytes of a hex string.
fn unhex(hex: &str) -> Vec<u8> {
    hex.as_bytes()
        .chunks(2)
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect()
}

// A round trip cannot see a field that moves to another number. These bytes
// are written by hand from the numbers of the wire.
#[test]
fn the_bytes_of_a_layer_list_follow_the_field_numbers_of_the_wire() {
    // Fields 1 to 8 of `attach_request()`, as before the list existed.
    let before = unhex(ATTACH_WITHOUT_LIST_HEX);
    let mut want = before.clone();
    want.extend([
        0x62, // AttachVolumeRequest.layer_list: field 12, length delimited (12*8+2)
        0xa3, // the list is 163 bytes: low 7 bits, with the "more" bit
        0x01, // 163: the rest (1*128)
        0x08, // VolumeLayerList.list_version: field 1, varint
        0x07, // 7
        0x10, // VolumeLayerList.node_counter: field 2, varint
        0x03, // 3
        0x1a, // VolumeLayerList.org_id: field 3, length delimited
        0x24, // 36 bytes
    ]);
    want.extend(b"44444444-0000-4000-8000-000000000001"); // org_id, 36 ASCII bytes
    want.extend([
        0x22, // VolumeLayerList.layers: field 4, length delimited
        0x77, // one layer of 119 bytes
        0x0a, // VolumeLayer.layer_id: field 1, length delimited
        0x24, // 36 bytes
    ]);
    want.extend(b"22222222-0000-4000-8000-000000000000"); // layer_id
    want.extend([
        0x12, // VolumeLayer.home_volume_id: field 2, length delimited
        0x24, // 36 bytes
    ]);
    want.extend(b"00000000-0000-4000-8000-000000000001"); // home_volume_id
    want.extend([
        0x18, // VolumeLayer.size_bytes: field 3, varint
        0x80, // 4096: low 7 bits (0), with the "more" bit
        0x20, // 4096: the rest (32*128)
        0x20, // VolumeLayer.stored: field 4, varint
        0x01, // true
        0x2a, // VolumeLayer.sealed_node_id: field 5, length delimited
        0x24, // 36 bytes
    ]);
    want.extend(b"33333333-0000-4000-8000-000000000001"); // sealed_node_id
    let request = |list| AttachVolumeRequest {
        layer_list: Some(list),
        ..attach_request()
    };
    assert_eq!(request(layer_list(1)).encode_to_vec(), want);

    // has_point true adds two bytes at the end, and both lengths grow by 2.
    want[before.len() + 1] = 0xa5; // the list is now 165 bytes
    let layer_length = before.len() + 3 + 4 + 38 + 1;
    assert_eq!(want[layer_length], 0x77);
    want[layer_length] = 0x79; // the layer is now 121 bytes
    want.extend([
        0x30, // VolumeLayer.has_point: field 6, varint
        0x01, // true
    ]);
    let mut point = layer_list(1);
    point.layers[0].has_point = true;
    assert_eq!(request(point).encode_to_vec(), want);
}

// A present list, empty or not, is field 12 after the other fields.
#[test]
fn a_layer_list_that_is_present_adds_only_field_12() {
    let without = attach_request().encode_to_vec();
    for list in [VolumeLayerList::default(), layer_list(0), layer_list(2)] {
        let request = AttachVolumeRequest {
            layer_list: Some(list.clone()),
            ..attach_request()
        };
        let mut want = without.clone();
        prost::encoding::message::encode(12, &list, &mut want);
        assert_eq!(request.encode_to_vec(), want, "{list:?}");
        assert_eq!(want[without.len()], 0x62);
    }
    let empty = AttachVolumeRequest {
        layer_list: Some(VolumeLayerList::default()),
        ..attach_request()
    };
    assert_eq!(empty.encode_to_vec().len(), without.len() + 2);
}

#[test]
fn a_layer_size_above_32_bits_passes_decode_and_encode() {
    // VolumeLayer.size_bytes is field 3, a varint. The value is (1 << 32) + 7,
    // which a field of 32 bits cuts to 7.
    let wire = [3 << 3, 0x87, 0x80, 0x80, 0x80, 0x10];
    let layer = VolumeLayer::decode(&wire[..]).expect("a layer");
    assert_eq!(layer.encode_to_vec(), wire);
}
