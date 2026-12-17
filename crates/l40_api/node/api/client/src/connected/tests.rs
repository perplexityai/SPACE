use std::time::Instant;

use pplx_space_common_grpc::ConnectionWatch;

use super::*;

#[test]
fn volume_rpc_maps_only_terminal_failures_to_operation_reasons() {
    use crate::proto::{
        AttachVolumeResponse, VolumeAccess, VolumeCleanupEvidence, attach_volume_response::Outcome,
    };
    use pplx_space_volume_model::VolumeAccess as Access;

    assert_eq!(VolumeAccess::from(Access::Write), VolumeAccess::Write);
    for (outcome, reason) in [
        (Outcome::Attached, None),
        (Outcome::DeviceAttachFailed, Some("device_attach_failed")),
        (Outcome::MountFailed, Some("mount_failed")),
        (Outcome::PathNotEmpty, Some("path_not_empty")),
        (
            Outcome::AttachOutcomeUnknown,
            Some("attach_outcome_unknown"),
        ),
        (Outcome::Unspecified, Some("attach_outcome_unknown")),
        (Outcome::LiveAttachUnsupported, None),
        (Outcome::SandboxNotRunning, None),
        (Outcome::NoFreeSlot, None),
    ] {
        let reply = AttachVolumeResponse {
            outcome: outcome.into(),
            cleanup: None,
        };
        assert_eq!(reply.failure_reason().map(|reason| reason.as_str()), reason);
    }

    let proof = VolumeCleanupEvidence {
        disconnected: true,
        never_exposed_to_workload: true,
    };
    assert!(
        AttachVolumeResponse {
            outcome: Outcome::PathNotEmpty.into(),
            cleanup: Some(proof),
        }
        .safe_to_reuse()
    );
    assert!(
        !AttachVolumeResponse {
            outcome: Outcome::PathNotEmpty.into(),
            cleanup: None,
        }
        .safe_to_reuse()
    );
    for evidence in [
        VolumeCleanupEvidence {
            disconnected: false,
            ..proof
        },
        VolumeCleanupEvidence {
            never_exposed_to_workload: false,
            ..proof
        },
    ] {
        let reply = AttachVolumeResponse {
            outcome: Outcome::PathNotEmpty.into(),
            cleanup: Some(evidence),
        };
        assert!(!reply.safe_to_reuse());
        assert_eq!(
            reply.failure_reason().map(|reason| reason.as_str()),
            Some("attach_outcome_unknown")
        );
    }
}

#[test]
fn attach_volume_request_validates_write_only_and_optional_relative_subpath() {
    use crate::AttachVolumeRequestError;
    use crate::proto::{AttachVolumeRequest, VolumeAccess};
    use pplx_space_volume_model::VolumeSubpathParseError;

    let base = AttachVolumeRequest {
        operation_id: "op-1".into(),
        sandbox_id: "sbx-1".into(),
        volume_id: "00000000-0000-4000-8000-000000000001".into(),
        path: "/data".into(),
        access: VolumeAccess::Write.into(),
        subpath: None,
    };
    assert_eq!(base.validate(), Ok(()));

    let with_subpath = AttachVolumeRequest {
        subpath: Some("nested/dir".into()),
        ..base.clone()
    };
    assert_eq!(with_subpath.validate(), Ok(()));

    assert_eq!(
        AttachVolumeRequest {
            operation_id: String::new(),
            ..base.clone()
        }
        .validate(),
        Err(AttachVolumeRequestError::MissingOperationId)
    );
    for invalid_access in [VolumeAccess::Unspecified as i32, 2] {
        assert_eq!(
            AttachVolumeRequest {
                access: invalid_access,
                ..base.clone()
            }
            .validate(),
            Err(AttachVolumeRequestError::UnsupportedAccess(invalid_access))
        );
    }
    for (bad, err) in [
        ("", VolumeSubpathParseError::Empty),
        ("/abs", VolumeSubpathParseError::Absolute),
        ("..", VolumeSubpathParseError::ParentTraversal),
        ("a/../b", VolumeSubpathParseError::ParentTraversal),
        (".", VolumeSubpathParseError::CurrentDirOnly),
        ("a\0b", VolumeSubpathParseError::ControlChar),
    ] {
        assert_eq!(
            AttachVolumeRequest {
                subpath: Some(bad.into()),
                ..base.clone()
            }
            .validate(),
            Err(AttachVolumeRequestError::InvalidSubpath(err)),
            "{bad:?}"
        );
    }
}

#[test]
fn node_api_endpoint_is_scheme_aware() {
    if !pplx_space_test_env::enter_test_process(&[("SPACE_INTERNAL_RPC_INSECURE_DEV", None)]) {
        return;
    }

    let connect = Duration::from_secs(3);
    let request = Duration::from_secs(10);

    // Bare host/port inputs advertise the secure default.
    let bare = node_api_endpoint("worker-1:9800", connect, request).unwrap();
    assert_eq!(bare.uri().scheme_str(), Some("https"));
    assert_eq!(bare.uri().host(), Some("worker-1"));
    assert_eq!(bare.uri().port_u16(), Some(9800));

    // An `http://`-qualified input is not double-prefixed.
    let http = node_api_endpoint("http://worker-1:9800", connect, request).unwrap();
    assert_eq!(http.uri().scheme_str(), Some("http"));
    assert_eq!(http.uri().host(), Some("worker-1"));
    assert_eq!(http.uri().port_u16(), Some(9800));

    // Endpoint construction handles addressing; the shared TLS tests own
    // connection policy and server-identity validation.
    let https = node_api_endpoint("https://worker-1:9800", connect, request).unwrap();
    assert_eq!(https.uri().scheme_str(), Some("https"));
}

#[test]
fn a_native_client_describes_its_connection_only_after_a_long_hold() {
    let watch = ConnectionWatch::default();
    let report = |held: Duration| KeptCallReport {
        handed_out: Instant::now() - held,
        kept: true,
        connection_age: Duration::from_secs(40),
        idle: Duration::from_millis(30),
        connections_at_handout: watch.connections_opened(),
        watch: watch.clone(),
    };
    assert_eq!(report(Duration::ZERO).slow_call(), None);

    watch.close();
    let slow = report(SLOW_KEPT_CALL + Duration::from_millis(1))
        .slow_call()
        .expect("a long hold is described");
    assert!(slow.kept);
    assert_eq!(slow.connection_age, Duration::from_secs(40));
    assert_eq!(slow.idle, Duration::from_millis(30));
    assert_eq!(slow.redials, 0);
    assert!(
        slow.connection_closed,
        "the connection ended while it was held"
    );
}
