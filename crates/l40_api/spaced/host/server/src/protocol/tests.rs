use super::*;

#[test]
fn batch_entry_budget_is_enforced_before_forwarding() {
    use pplx_space_spaced_guest_protocol::proto::operations::WriteBatchEntry;
    let limit = pplx_space_guest_process::MAX_WRITE_BATCH_ENTRIES;
    for count in [limit, limit + 1] {
        let result = bridge_write_batch_request(WriteBatchRequest {
            entries: vec![
                WriteBatchEntry {
                    path: "/tmp/file".into(),
                    data: Vec::new(),
                    append: false,
                    ..Default::default()
                };
                count
            ],
            ..Default::default()
        });
        if count <= limit {
            assert_eq!(result.expect("within budget").entries.len(), count);
        } else {
            assert_eq!(
                result.expect_err("over budget").code(),
                tonic::Code::InvalidArgument
            );
        }
    }
}

#[tokio::test]
async fn relay_is_lazy_and_stops_at_first_error() {
    use futures_util::StreamExt;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let polls = Arc::new(AtomicUsize::new(0));
    let observed = polls.clone();
    let source = futures_util::stream::iter([Ok(1_u8), Ok(2), Ok(3)]).inspect(move |_| {
        observed.fetch_add(1, Ordering::SeqCst);
    });
    let mut stream = relay_stream(source, |value| {
        if value == 2 {
            Err(Status::invalid_argument("bad event"))
        } else {
            Ok(value)
        }
    });
    assert_eq!(polls.load(Ordering::SeqCst), 0);
    assert_eq!(stream.next().await.unwrap().unwrap(), 1);
    assert_eq!(polls.load(Ordering::SeqCst), 1);
    assert_eq!(
        stream.next().await.unwrap().unwrap_err().code(),
        tonic::Code::InvalidArgument
    );
    assert!(stream.next().await.is_none());
    assert_eq!(polls.load(Ordering::SeqCst), 2);
}

// A guest's UNAVAILABLE stays a failure for the trace layers here and
// upstream, whatever metadata the guest attached.
#[tokio::test]
async fn relayed_guest_statuses_lose_the_not_ready_mark() {
    use futures_util::StreamExt;
    use pplx_space_common_grpc::RetryableNotReady;
    let guest_status = || RetryableNotReady.mark(Status::unavailable("guest not ready"));

    let unary = host_relay_status(guest_status(), "bridge_guest_ping", "bridge_guest_meta");
    let mut stream = relay_stream(
        futures_util::stream::iter([Err::<u8, _>(guest_status())]),
        Ok::<_, Status>,
    );
    let streamed = stream.next().await.unwrap().unwrap_err();

    for relayed in [unary, streamed] {
        assert_eq!(relayed.code(), tonic::Code::Unavailable);
        assert_eq!(RetryableNotReady::from_status(&relayed), None);
    }
}

#[test]
fn descriptive_wire_enums_preserve_future_values() {
    for value in [1, 2, 42, -1] {
        assert_eq!(
            bridge_file_type_to_host(value).expect("descriptive type"),
            value
        );
        assert_eq!(
            bridge_file_event_kind_to_host(value).expect("descriptive event"),
            value
        );
    }
    assert_eq!(
        bridge_file_type_to_host(0)
            .expect_err("missing type")
            .code(),
        tonic::Code::Internal
    );
    assert_eq!(
        bridge_file_event_kind_to_host(0)
            .expect_err("missing kind")
            .code(),
        tonic::Code::Internal
    );
    for value in [0, 42, -1] {
        assert_eq!(
            host_resume_reason_to_bridge(value)
                .expect_err("unknown control")
                .code(),
            tonic::Code::InvalidArgument
        );
    }
}

/// A status this host's client made because its connection to the guest
/// failed with `error`, as tonic makes one: the error is only its source.
fn guest_connection_lost(mut status: Status, error: std::io::Error) -> Status {
    status.set_source(std::sync::Arc::new(error));
    status
}

#[tokio::test]
async fn a_lost_guest_connection_is_relayed_as_unavailable_not_as_the_guests_fault() {
    use futures_util::StreamExt;
    use pplx_space_common_grpc::RelayTransportLost;

    // The two shapes tonic gives a connection lost under a call: an HTTP/2
    // error whose reason maps to `Internal`, and a bare transport error.
    let lost = || {
        [
            guest_connection_lost(
                Status::internal("h2 protocol error: http2 error"),
                std::io::Error::from(std::io::ErrorKind::BrokenPipe),
            ),
            guest_connection_lost(
                Status::unknown("transport error"),
                std::io::Error::from(std::io::ErrorKind::ConnectionReset),
            ),
        ]
    };
    for status in lost() {
        let relayed = host_relay_status(
            status,
            "bridge_guest_write_batch",
            "bridge_guest_filesystem",
        );
        assert_eq!(relayed.code(), tonic::Code::Unavailable, "{relayed:?}");
        assert_eq!(
            RelayTransportLost::from_status(&relayed),
            Some(RelayTransportLost)
        );
        assert_eq!(
            pplx_space_common_grpc::retry_after(&relayed),
            Some(std::time::Duration::from_secs(1))
        );
        assert!(!pplx_space_common_grpc::is_refused_before_start(&relayed));
    }
    for status in lost() {
        let mut stream = relay_stream(
            futures_util::stream::iter([Ok(1_u8), Err(status)]),
            Ok::<_, Status>,
        );
        assert_eq!(stream.next().await.map(|item| item.ok()), Some(Some(1)));
        let relayed = stream.next().await.expect("error item").expect_err("lost");
        assert_eq!(
            RelayTransportLost::from_status(&relayed),
            Some(RelayTransportLost)
        );
    }

    // The same code and words the guest itself answered are its own answer.
    for status in [
        Status::internal("h2 protocol error: http2 error"),
        Status::unknown("transport error"),
    ] {
        let code = status.code();
        let relayed = host_relay_status(
            status,
            "bridge_guest_write_batch",
            "bridge_guest_filesystem",
        );
        assert_eq!(relayed.code(), code);
        assert_eq!(RelayTransportLost::from_status(&relayed), None);
    }
    // The caller's own upload failing is not read as the guest's connection.
    let input = tag_relayed_status(
        guest_connection_lost(
            Status::unknown("transport error"),
            std::io::Error::from(std::io::ErrorKind::ConnectionReset),
        ),
        "bridge_guest_write",
        "bridge_guest_filesystem",
    );
    assert_eq!(input.code(), tonic::Code::Unknown);
}
