use std::convert::Infallible;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use pplx_space_bearer_token::{
    SPACE_INTERNAL_TOKEN_ENV, SPACE_NODE_API_TOKEN_PATH_ENV, SpaceBearerToken, space_bearer_token,
};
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
    }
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

/// A worker that knows no method: it keeps what each request carried and
/// answers every path with `code`, as a worker built before the volume calls
/// does with UNIMPLEMENTED.
#[derive(Clone)]
struct CountingWorker {
    received: Received,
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
        Box::pin(async move { Ok(response) })
    }
}

async fn client_of(code: Code) -> (RuntimeClient, Received) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let received = Received::default();
    let worker = CountingWorker {
        received: received.clone(),
        code,
    };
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
    (RuntimeClient::new(channel, addr), received)
}

const OWNED_TOKEN: &str = "volume-test-token-of-a-file";

// The token path names a file of this test, as the simulator's test process
// does: with none, the client reads the token file of the host when it has
// one. The fallback variable is removed, so no token of the host is left to
// fall back to. The parent keeps the file until its child exits.
fn enter_client_process() -> bool {
    let tokens = tempfile::tempdir().expect("create test token directory");
    let node_api = tokens.path().join("node-api.token");
    std::fs::write(&node_api, OWNED_TOKEN).expect("write node-api token");
    pplx_space_test_env::enter_test_process(&[
        (
            "SPACE_INTERNAL_RPC_INSECURE_DEV",
            Some(std::ffi::OsStr::new("true")),
        ),
        (SPACE_INTERNAL_TOKEN_ENV, None),
        (SPACE_NODE_API_TOKEN_PATH_ENV, Some(node_api.as_os_str())),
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
    let attach = client.attach_volume_once(attach_request()).await.unwrap();
    assert_eq!(attach.outcome(), AttachOutcome::LiveAttachUnsupported);
    assert_eq!(received.lock().unwrap().len(), 1);
    let detach = client.detach_volume_once(detach_request()).await.unwrap();
    assert_eq!(detach.outcome(), DetachOutcome::LiveAttachUnsupported);
    assert_eq!(received.lock().unwrap().len(), 2);

    // A request that fails its check never reaches the worker.
    let invalid = AttachVolumeRequest {
        path: "data".into(),
        ..attach_request()
    };
    assert_eq!(
        client.attach_volume_once(invalid).await,
        Err(VolumeRequestError::InvalidPath)
    );
    let invalid = DetachVolumeRequest {
        attach_operation_id: String::new(),
        ..detach_request()
    };
    assert_eq!(
        client.detach_volume_once(invalid).await,
        Err(VolumeRequestError::Missing("attach_operation_id"))
    );
    assert_eq!(*received.lock().unwrap(), one_of_each);

    // A worker that answers "unavailable" is not asked a second time.
    let (mut client, received) = client_of(Code::Unavailable).await;
    let attach = client.attach_volume_once(attach_request()).await.unwrap();
    assert_eq!(attach.outcome(), AttachOutcome::AttachOutcomeUnknown);
    assert_eq!(
        attach.failure_reason(),
        Some(AttachFailureReason::AttachOutcomeUnknown)
    );
    let detach = client.detach_volume_once(detach_request()).await.unwrap();
    assert_eq!(detach.outcome(), DetachOutcome::DetachOutcomeUnknown);
    assert_eq!(*received.lock().unwrap(), one_of_each);
}
