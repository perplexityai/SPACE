use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64_STANDARD};
use pplx_space_guest_process::GuestUserName;
use pplx_space_native_files::limits::{
    FILE_WRITE_CHUNK_BYTES, MAX_FILE_READ_BYTES, MAX_FILE_WRITE_BATCH_BYTES, MAX_FILE_WRITE_BYTES,
};
use pplx_space_native_files::{
    decode_write_payload, deepest_parent_directories, public_file_event_kind, public_file_type,
    spaced_mkdir_request, spaced_write_requests, write_parent_directory,
};
use pplx_space_public_api::{FileEventKind, FileType, PublicSandboxId};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sbx_mgr_client::proto::{SpacedFileInfo, SpacedFileType, spaced_write_request};

use super::*;

#[test]
fn public_file_info_maps_native_shape() {
    for value in [0, 42, -1] {
        assert_eq!(public_file_type(value), FileType::Other);
        assert_eq!(public_file_event_kind(value), FileEventKind::Unknown);
    }
    let info = SpacedFileInfo {
        windows_metadata: None,
        path: "/workspace/main.rs".to_string(),
        name: None,
        file_type: SpacedFileType::File as i32,
        size_bytes: 42,
        mode: 0o644,
        modified_at: Some(prost_types::Timestamp {
            seconds: 1_700_000_000,
            nanos: 0,
        }),
        owner_uid: 1000,
        owner_gid: 1000,
        symlink_target: None,
        link_count: Some(2),
    };

    let public = public_file_info(info);
    assert_eq!(public.path, "/workspace/main.rs");
    assert_eq!(public.name, "main.rs");
    assert_eq!(public.file_type, FileType::File);
    assert_eq!(public.size_bytes, 42);
    assert_eq!(public.owner_uid, 1000);
    // Carried rather than defaulted: a client that refuses hard-linked
    // files needs the real count, and an assumed 1 would pass that check.
    assert_eq!(public.link_count, Some(2));
    assert!(public.modified_at.is_some());
}

#[test]
fn guest_path_and_user_are_validated_at_boundary() {
    assert_eq!(
        parse_guest_path("/workspace".to_string()).unwrap(),
        "/workspace"
    );
    assert_eq!(
        parse_guest_path("workspace".to_string()).unwrap(),
        "workspace"
    );
    parse_guest_path("bad\npath".to_string()).unwrap_err();
    parse_guest_path("C:\\Users\\user\\file.txt".to_string()).unwrap_err();
    parse_guest_user(Some(String::new())).unwrap_err();
}

#[test]
fn write_payload_decodes_and_enforces_size() {
    let encoded = BASE64_STANDARD.encode("hello");
    assert_eq!(decode_write_payload(&encoded).unwrap(), b"hello");
    decode_write_payload("not base64").unwrap_err();

    let too_large = BASE64_STANDARD.encode(vec![0u8; MAX_FILE_WRITE_BYTES + 1]);
    decode_write_payload(&too_large).unwrap_err();
}

/// Chunked decoding yields exactly what decoding the whole payload would, in
/// message-sized pieces, and rejects what whole decoding rejects.
#[test]
fn write_chunks_decode_like_the_whole_payload() {
    for len in [
        0,
        1,
        FILE_WRITE_CHUNK_BYTES - 1,
        FILE_WRITE_CHUNK_BYTES,
        FILE_WRITE_CHUNK_BYTES + 1,
        3 * FILE_WRITE_CHUNK_BYTES + 2,
        MAX_FILE_WRITE_BYTES,
    ] {
        let data: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
        let chunks = decode_write_chunks(&BASE64_STANDARD.encode(&data)).unwrap();
        assert_eq!(chunks.len(), len.div_ceil(FILE_WRITE_CHUNK_BYTES), "{len}");
        assert!(
            chunks
                .iter()
                .all(|chunk| chunk.len() <= FILE_WRITE_CHUNK_BYTES)
        );
        assert_eq!(chunks.concat(), data, "{len}");
    }

    // Padding in the middle of a payload, at a segment boundary.
    let padded = format!(
        "{}{}",
        BASE64_STANDARD.encode(vec![1u8; FILE_WRITE_CHUNK_BYTES - 1]),
        BASE64_STANDARD.encode(b"ab")
    );
    BASE64_STANDARD.decode(&padded).unwrap_err();
    decode_write_chunks(&padded).unwrap_err();
    decode_write_chunks("not base64").unwrap_err();
    decode_write_chunks(&BASE64_STANDARD.encode(vec![0u8; MAX_FILE_WRITE_BYTES + 1])).unwrap_err();
}

#[test]
fn read_length_is_bounded() {
    validate_read_length(1).unwrap();
    validate_read_length(MAX_FILE_READ_BYTES).unwrap();
    validate_read_length(0).unwrap_err();
    validate_read_length(MAX_FILE_READ_BYTES + 1).unwrap_err();
}

#[test]
fn spaced_write_requests_include_idempotency_on_open() {
    let sandbox_id = SandboxId::new();
    let key = IdempotencyKey::parse("native-file-write").unwrap();
    let requests = spaced_write_requests(
        sandbox_id,
        "/workspace/main.rs".to_string(),
        false,
        key,
        vec![b"abc".to_vec()],
        None,
    );

    assert_eq!(requests.len(), 2);
    let open = requests[0].operation.as_ref().unwrap();
    let Some(spaced_write_request::Message::Open(open)) = open.message.as_ref() else {
        panic!("first write request should open the file");
    };
    assert_eq!(open.path, "/workspace/main.rs");
    assert_eq!(open.idempotency_key.as_deref(), Some("native-file-write"));
}

#[test]
fn modified_filters_are_mutually_exclusive() {
    validate_modified_filters(&FileModifiedRequest {
        window_seconds: Some(60),
        since: None,
        cursor: None,
        user: None,
    })
    .unwrap();
    validate_modified_filters(&FileModifiedRequest {
        window_seconds: Some(60),
        since: Some("2026-06-20T00:00:00Z".to_string()),
        cursor: None,
        user: None,
    })
    .unwrap_err();
}

/// A full sandbox disk reaches clients as a non-retryable precondition
/// failure with a readable message, not as a retryable rate limit: the guest
/// reports ENOSPC with the same gRPC code its admission limits use. Real
/// admission rejections, and host-side failures that mention running out of
/// space, keep their mapping.
#[tokio::test]
async fn a_full_sandbox_disk_is_not_a_retryable_rate_limit() {
    use axum::response::IntoResponse;
    use http_body_util::BodyExt;
    use pplx_space_public_api::{PublicErrorCode, PublicErrorEnvelope};

    async fn envelope(status: tonic::Status) -> (StatusCode, PublicErrorEnvelope) {
        let response = controller_error(ControllerError::from(status)).into_response();
        let code = response.status();
        let body = response.into_body().collect().await.unwrap().to_bytes();
        (code, serde_json::from_slice(&body).unwrap())
    }

    let mut storage_full =
        tonic::Status::resource_exhausted("No space left on device (os error 28)");
    storage_full.metadata_mut().insert(
        pplx_space_guest_process::status::ERROR_REASON_METADATA_KEY,
        tonic::metadata::MetadataValue::from_static(
            pplx_space_guest_process::status::GUEST_STORAGE_FULL,
        ),
    );
    let (status, full) = envelope(storage_full).await;
    assert_eq!(status, StatusCode::PRECONDITION_FAILED);
    assert_eq!(full.code, PublicErrorCode::FailedPrecondition);
    assert!(!full.retryable);
    assert_eq!(
        full.message,
        "sandbox storage is full: No space left on device (os error 28)"
    );

    for other in [
        "payload request capacity exhausted",
        "No space left on device (os error 28)",
        "btrfs subvolume snapshot failed: /snapshots/a: no space left on device",
    ] {
        let (status, envelope) = envelope(tonic::Status::resource_exhausted(other)).await;
        assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{other}");
        assert_eq!(envelope.code, PublicErrorCode::RateLimited, "{other}");
    }
}

/// A file call refused because the sandbox is at rest and may not be woken
/// answers as `createCommand` does: a non-retryable `conflict` whose details
/// name the reason, the state and the request that wakes it. A mutation the
/// sandbox never saw answers the same.
#[tokio::test]
async fn a_sandbox_at_rest_answers_with_the_command_refusal_details() {
    use axum::response::IntoResponse;
    use http_body_util::BodyExt;
    use pplx_space_public_api::{PublicErrorCode, PublicErrorEnvelope};
    use pplx_space_sandbox_model::SandboxLifecycle;

    let sandbox_id = SandboxId::new();
    let refusal = || {
        ControllerError::sandbox_not_running(
            crate::controllers::SandboxNotRunning {
                sandbox_id,
                lifecycle: SandboxLifecycle::Suspended,
            },
            "sandbox is not running",
        )
    };
    for response in [
        controller_error(refusal()).into_response(),
        unprotected_mutation_error(refusal()).into_response(),
    ] {
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let envelope: PublicErrorEnvelope = serde_json::from_slice(&body).unwrap();
        assert_eq!(envelope.code, PublicErrorCode::Conflict);
        assert!(!envelope.retryable);
        assert_eq!(
            envelope.details,
            pplx_space_public_api::sandbox_not_running_details(
                sandbox_id.into(),
                &pplx_space_public_api::SandboxLifecycleState::Suspended,
            )
        );
    }
}

/// A refusal the guest made before starting anything reaches the caller as a
/// retryable 429 or 503 with the guest's hint as `Retry-After` and its own
/// message, not tonic's rendering; a sandbox that does not answer in time is
/// a retryable 503, not a 500.
#[tokio::test]
async fn guest_refusals_and_timeouts_are_retryable_with_their_hint() {
    use axum::response::IntoResponse;
    use http_body_util::BodyExt;
    use pplx_space_public_api::{PublicErrorCode, PublicErrorEnvelope};

    async fn envelope(status: tonic::Status) -> (StatusCode, Option<String>, PublicErrorEnvelope) {
        let response = controller_error(ControllerError::from(status)).into_response();
        let code = response.status();
        let retry_after = response
            .headers()
            .get(axum::http::header::RETRY_AFTER)
            .map(|value| value.to_str().unwrap().to_owned());
        let body = response.into_body().collect().await.unwrap().to_bytes();
        (code, retry_after, serde_json::from_slice(&body).unwrap())
    }

    for (code, expected_status, expected_code) in [
        (
            tonic::Code::ResourceExhausted,
            StatusCode::TOO_MANY_REQUESTS,
            PublicErrorCode::RateLimited,
        ),
        (
            tonic::Code::Unavailable,
            StatusCode::SERVICE_UNAVAILABLE,
            PublicErrorCode::ServiceUnavailable,
        ),
    ] {
        let refused = pplx_space_common_grpc::refused_before_start(
            tonic::Status::new(code, "too many concurrent filesystem file operations"),
            std::time::Duration::from_millis(1500),
        );
        let (status, retry_after, envelope) = envelope(refused).await;
        assert_eq!(status, expected_status, "{code:?}");
        assert_eq!(retry_after.as_deref(), Some("2"), "{code:?}");
        assert_eq!(envelope.code, expected_code, "{code:?}");
        assert!(envelope.retryable, "{code:?}");
        assert_eq!(
            envelope.message,
            "too many concurrent filesystem file operations"
        );
    }

    let (status, _, timeout) = envelope(tonic::Status::deadline_exceeded(
        "request deadline exceeded",
    ))
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(timeout.code, PublicErrorCode::ServiceUnavailable);
    assert!(timeout.retryable);
}

/// mkdir, remove and file-change tracking require an `Idempotency-Key` that
/// the sandbox never sees, so a failure that may have applied the change is
/// not retryable there; a refusal made before anything started still is.
#[tokio::test]
async fn unprotected_mutations_do_not_invite_a_blind_retry() {
    use axum::response::IntoResponse;
    use http_body_util::BodyExt;
    use pplx_space_public_api::PublicErrorEnvelope;

    async fn retry(status: tonic::Status) -> (bool, bool) {
        let response = unprotected_mutation_error(ControllerError::from(status)).into_response();
        let has_retry_after = response
            .headers()
            .contains_key(axum::http::header::RETRY_AFTER);
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let envelope: PublicErrorEnvelope = serde_json::from_slice(&body).unwrap();
        (envelope.retryable, has_retry_after)
    }
    let refused = |code| {
        pplx_space_common_grpc::refused_before_start(
            tonic::Status::new(code, "synthetic refusal"),
            std::time::Duration::from_secs(1),
        )
    };

    // The change may have been applied: no retry. A retry hint without the
    // refusal marker is not evidence that nothing happened.
    for ambiguous in [
        tonic::Status::deadline_exceeded("request deadline exceeded"),
        tonic::Status::unavailable("transport closed"),
        tonic::Status::internal("guest failed"),
        pplx_space_common_grpc::with_retry_after(
            tonic::Status::unavailable("hinted but unmarked"),
            std::time::Duration::from_secs(1),
        ),
    ] {
        let code = ambiguous.code();
        assert_eq!(retry(ambiguous).await, (false, false), "{code:?}");
    }
    // This request did nothing: retry after the hint.
    assert_eq!(
        retry(refused(tonic::Code::ResourceExhausted)).await,
        (true, true)
    );
    assert_eq!(retry(refused(tonic::Code::Unavailable)).await, (true, true));
    // Mapped as before otherwise.
    assert_eq!(
        retry(tonic::Status::not_found("no such file")).await,
        (false, false)
    );
}

/// `files:write` accepts a body carrying its largest documented payload,
/// which the framework's 2 MiB default rejected with 413 above about 1.5 MiB.
#[tokio::test]
async fn the_write_body_limit_admits_the_largest_documented_payload() {
    use axum::{Router, body::Body, extract::DefaultBodyLimit, http::Request, routing::post};
    use tower::ServiceExt;

    async fn accept(Json(request): Json<FileWriteRequest>) -> String {
        request.data_base64.len().to_string()
    }
    // Written out rather than serialized: base64 needs no JSON escaping, and
    // unoptimized serialization of a multi-MiB string is slow.
    let body = |raw_bytes: usize| {
        format!(
            r#"{{"path":"/workspace/{}","data_base64":"{}","append":false}}"#,
            "p".repeat(4000),
            BASE64_STANDARD.encode(vec![7u8; raw_bytes])
        )
        .into_bytes()
    };
    let send = |limit: Option<usize>, body: Vec<u8>| async move {
        let route = post(accept);
        let route = match limit {
            Some(limit) => route.layer(DefaultBodyLimit::max(limit)),
            None => route,
        };
        Router::new()
            .route("/write", route)
            .oneshot(
                Request::post("/write")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap()
            .status()
    };

    assert_eq!(
        send(None, body(3 * 1024 * 1024)).await,
        StatusCode::PAYLOAD_TOO_LARGE,
        "the framework default is what rejected larger writes"
    );
    let limit = Some(WRITE_FILE_BODY_LIMIT_BYTES);
    let largest = body(MAX_FILE_WRITE_BYTES);
    // As long as the body of a payload 1 MiB larger: trailing JSON whitespace
    // stands in for the extra base64, which encoding again would cost.
    let base64_len = |raw_bytes: usize| raw_bytes.div_ceil(3) * 4;
    let mut larger = largest.clone();
    larger.resize(
        largest.len() - base64_len(MAX_FILE_WRITE_BYTES)
            + base64_len(MAX_FILE_WRITE_BYTES + 1024 * 1024),
        b' ',
    );
    assert_eq!(send(limit, largest).await, StatusCode::OK);
    assert_eq!(send(limit, larger).await, StatusCode::PAYLOAD_TOO_LARGE);
    // An encoder that escapes every `/` as `\/` still fits for data whose
    // base64 is roughly uniform; the limit documents the worst case it does not
    // cover.
    let varied: Vec<u8> = (0..MAX_FILE_WRITE_BYTES)
        .map(|i| (i.wrapping_mul(2_654_435_761) >> 24) as u8)
        .collect();
    let encoded = BASE64_STANDARD.encode(varied).replace('/', "\\/");
    assert!(encoded.len() > MAX_FILE_WRITE_BYTES.div_ceil(3) * 4);
    let escaped = format!(
        r#"{{"path":"/workspace/{}","data_base64":"{encoded}","append":false}}"#,
        "p".repeat(4000)
    );
    assert_eq!(send(limit, escaped.into_bytes()).await, StatusCode::OK);
}

mod batch_body_limits {
    use super::*;
    use axum::{
        Router,
        body::Body,
        http::{Method, Request},
    };
    use pplx_space_accounts::{ApiKeyId, OrgId, UserId};
    use pplx_space_accounts_store::{ApiSurface, CreateApiKey, NewUser, UserRole, api_keys, users};
    use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
    use pplx_space_db_test_fixtures::{
        SEED_ORG_ID, SEED_USER_ID, TestDb, TestDbResult, pg_test_db,
    };
    use pplx_space_execution_spec::DiskIoLimits;
    use pplx_space_sandbox_store::{
        SandboxCreate,
        action_stamp::{ActionStamp, stamp_action_lifecycle},
        insert_unplaced,
    };
    use serde_json::{Value, json};
    use sqlx::PgPool;
    use std::collections::BTreeMap;
    use tower::ServiceExt;
    use uuid::Uuid;

    pub(super) const KEY: &str = "native-file-write-limit-key";

    pub(super) struct Fixture {
        pub(super) db: TestDb,
        pub(super) app: Router,
        pub(super) sandbox_id: PublicSandboxId,
    }

    /// A native key and a stopped sandbox it owns, so requests pass auth and
    /// owner scope and reach the handler's body extraction and validation.
    pub(super) async fn fixture() -> TestDbResult<Fixture> {
        let db = pg_test_db().await?;
        insert_creatorless_key(&db.pool).await?;
        let sandbox_id = PublicSandboxId::from(seed_stopped_sandbox(&db.pool).await?);
        let state = AppState::from_pool(db.pool.clone()).await?;
        let app = Router::new()
            .nest("/v1", crate::routes::public::v1_router(state.clone()))
            .with_state(state);
        Ok(Fixture {
            db,
            app,
            sandbox_id,
        })
    }

    /// A Native key for `KEY` with no creator, as a key whose creating user
    /// was deleted has: `api_keys.created_by` is `ON DELETE SET NULL`.
    async fn insert_creatorless_key(pool: &PgPool) -> TestDbResult<()> {
        let org_id = OrgId::from_uuid(SEED_ORG_ID);
        let creator = UserId::new();
        users::create_user(
            pool,
            NewUser {
                id: creator,
                email: format!("native-file-write-limit-{creator}@example.com"),
                password_hash: "x".to_string(),
                display_name: "Native File Write Limit".to_string(),
                org_id,
                role: UserRole::Member,
            },
        )
        .await?;
        api_keys::create_api_key(
            pool,
            CreateApiKey {
                id: ApiKeyId::from_uuid(Uuid::now_v7()),
                org_id,
                name: "native-file-write-limit",
                key_hash: &crate::auth::hash_token(KEY),
                created_by: creator,
                allowed_surfaces: &[ApiSurface::Native],
            },
        )
        .await?;
        if !users::delete_user(pool, creator).await? {
            return Err("the key's creator is missing".into());
        }
        Ok(())
    }

    /// A sandbox of the seed org created on a Direct node and then stopped,
    /// which keeps its node.
    pub(super) async fn seed_stopped_sandbox(pool: &PgPool) -> TestDbResult<SandboxId> {
        let id = SandboxId::new();
        insert_unplaced(
            pool,
            &SandboxCreate {
                id,
                name: None,
                user_id: UserId::from_uuid(SEED_USER_ID),
                org_id: OrgId::from_uuid(SEED_ORG_ID),
                managed_by: "space",
                template: "base",
                content_hash: "sha256:base",
                vcpu: None,
                memory_mib: None,
                disk_mib: None,
                disk_io_limits: DiskIoLimits::default(),
                env: &BTreeMap::new(),
                metadata: &BTreeMap::new(),
                auto_lifecycle: &AutoLifecyclePolicy::default(),
                network_policy_override_json: None,
                egress_profiles: &[],
                activating_client_id: None,
                tenant_id: Default::default(),
            },
            false,
            None,
            0,
        )
        .await?;
        let node = pplx_space_accounts::NodeId::new();
        pplx_space_node_registration_store::direct::registry::register_node(
            pool,
            node,
            &pplx_space_node_registration_store::direct::registry::RegistryNodeWrite {
                address: Some("127.0.0.1"),
                role: pplx_space_node_model::NodeRole::Worker,
                managed_by: pplx_space_node_model::NodeManagedBy::Space,
                state: Some("registered"),
                stamp_heartbeat: false,
            },
        )
        .await?;
        if !pplx_space_sandbox_store::create::finalize_created(
            pool,
            id,
            "started",
            "on_node",
            Some(node),
            true,
            None,
        )
        .await?
        {
            return Err(format!("sandbox {id}: the create's finalize was refused").into());
        }
        if !stamp_action_lifecycle(pool, id, ActionStamp::Stop).await? {
            return Err(format!("sandbox {id}: the stop stamp was refused").into());
        }
        Ok(id)
    }

    /// Serialize `body`, then pad it with trailing JSON whitespace to exactly
    /// `len` bytes so a test can sit precisely on a body limit.
    fn padded_body(body: &Value, len: usize) -> Vec<u8> {
        padded(
            &serde_json::to_vec(body).expect("test body serializes"),
            len,
        )
    }

    /// [`padded_body`] of a body already serialized.
    fn padded(body: &[u8], len: usize) -> Vec<u8> {
        assert!(
            body.len() <= len,
            "body is already {} > {len} bytes",
            body.len()
        );
        let mut bytes = body.to_vec();
        bytes.resize(len, b' ');
        bytes
    }

    async fn post(
        fixture: &Fixture,
        action: &str,
        body: Vec<u8>,
    ) -> TestDbResult<(StatusCode, Value)> {
        let request = Request::builder()
            .method(Method::POST)
            .uri(format!(
                "/v1/sandboxes/{}/files:{action}",
                fixture.sandbox_id
            ))
            .header("authorization", format!("Bearer {KEY}"))
            .header("content-type", "application/json")
            .header("idempotency-key", "file-write-limit")
            .body(Body::from(body))?;
        let response = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            fixture.app.clone().oneshot(request),
        )
        .await??;
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), 1024 * 1024).await?;
        Ok((status, serde_json::from_slice(&body)?))
    }

    fn batch_body(decoded_lens: &[usize]) -> Value {
        let entries = decoded_lens
            .iter()
            .enumerate()
            .map(|(index, len)| {
                json!({
                    "path": format!("/workspace/f{index}"),
                    "data_base64": BASE64_STANDARD.encode(vec![0u8; *len]),
                })
            })
            .collect::<Vec<_>>();
        json!({ "entries": entries })
    }

    fn assert_payload_too_large(status: StatusCode, body: &Value) {
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE, "{body}");
        assert_eq!(body["code"], "invalid_request", "{body}");
        assert_eq!(body["retryable"], false, "{body}");
    }

    fn assert_accepted_past_size_checks(status: StatusCode, body: &Value) {
        eprintln!("UNDER-LIMIT status={status} body={body}");
        assert_ne!(status, StatusCode::PAYLOAD_TOO_LARGE, "{body}");
        assert!(
            !body["message"]
                .as_str()
                .unwrap_or_default()
                .contains("too large"),
            "{body}"
        );
    }

    #[tokio::test]
    async fn file_write_batch_limits_bound_the_total_payload() -> TestDbResult<()> {
        let fixture = fixture().await?;
        let path_bytes = "/workspace/f0".len() + "/workspace/f1".len();
        let half = (MAX_FILE_WRITE_BATCH_BYTES - path_bytes) / 2;
        let at_cap = [half, MAX_FILE_WRITE_BATCH_BYTES - path_bytes - half];

        let at_cap = serde_json::to_vec(&batch_body(&at_cap))?;
        let (status, body) = post(
            &fixture,
            "write_batch",
            padded(&at_cap, WRITE_FILE_BATCH_BODY_LIMIT_BYTES),
        )
        .await?;
        assert_accepted_past_size_checks(status, &body);

        let (status, body) = post(
            &fixture,
            "write_batch",
            padded(&at_cap, WRITE_FILE_BATCH_BODY_LIMIT_BYTES + 1),
        )
        .await?;
        assert_payload_too_large(status, &body);

        let over_cap = [half, MAX_FILE_WRITE_BATCH_BYTES - path_bytes - half + 1];
        let (status, body) = post(
            &fixture,
            "write_batch",
            serde_json::to_vec(&batch_body(&over_cap))?,
        )
        .await?;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert!(
            body["message"]
                .as_str()
                .unwrap_or_default()
                .starts_with("file write batch is too large"),
            "{body}"
        );
        Ok(())
    }

    /// The mounted `files:write` route carries its own limit: a body past the
    /// framework's 2 MiB default reaches the handler, and one byte over the
    /// route's limit gets 413.
    #[tokio::test]
    async fn file_write_route_applies_its_body_limit() -> TestDbResult<()> {
        let fixture = fixture().await?;
        let write = serde_json::to_vec(&json!({
            "path": "/workspace/f",
            "data_base64": BASE64_STANDARD.encode(vec![0u8; 3 * 1024 * 1024]),
            "append": false,
        }))?;

        let (status, body) = post(
            &fixture,
            "write",
            padded(&write, WRITE_FILE_BODY_LIMIT_BYTES),
        )
        .await?;
        assert_accepted_past_size_checks(status, &body);

        let (status, body) = post(
            &fixture,
            "write",
            padded(&write, WRITE_FILE_BODY_LIMIT_BYTES + 1),
        )
        .await?;
        assert_payload_too_large(status, &body);
        Ok(())
    }

    #[tokio::test]
    async fn other_file_routes_keep_the_default_body_limit() -> TestDbResult<()> {
        let fixture = fixture().await?;
        let body = padded_body(&json!({ "path": "/workspace" }), 2 * 1024 * 1024 + 1);
        let (status, body) = post(&fixture, "stat", body).await?;
        assert_payload_too_large(status, &body);
        Ok(())
    }

    #[tokio::test]
    async fn a_parents_batch_refuses_append_entries() -> TestDbResult<()> {
        let fixture = fixture().await?;
        let batch = |parents: bool| {
            serde_json::to_vec(&json!({
                "entries": [
                    { "path": "/workspace/a/one", "data_base64": "" },
                    { "path": "/workspace/a/two", "data_base64": "", "append": true },
                ],
                "parents": parents,
            }))
            .unwrap()
        };
        let (status, body) = post(&fixture, "write_batch", batch(true)).await?;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert!(
            body["message"]
                .as_str()
                .unwrap_or_default()
                .contains("append"),
            "{body}"
        );
        // Without `parents` the same batch passes validation.
        let (status, body) = post(&fixture, "write_batch", batch(false)).await?;
        assert_ne!(status, StatusCode::BAD_REQUEST, "{body}");
        Ok(())
    }
}

/// A file mutation's `Idempotency-Key` belongs to the request it first came
/// with. The fixture's sandbox is stopped, so a request bound to its key goes
/// on to the sandbox and fails there; a refused one is answered with
/// `idempotency_conflict` before the sandbox is asked anything.
mod key_binding {
    use super::batch_body_limits::{Fixture, KEY, fixture, seed_stopped_sandbox};
    use super::*;
    use axum::{
        body::Body,
        http::{Method, Request},
    };
    use pplx_space_db_test_fixtures::TestDbResult;
    use pplx_space_sql_locator::sql;
    use serde_json::{Value, json};
    use tower::ServiceExt;

    async fn post(
        fixture: &Fixture,
        sandbox_id: &PublicSandboxId,
        action: &str,
        key: &str,
        body: &Value,
    ) -> TestDbResult<(StatusCode, Value)> {
        let request = Request::builder()
            .method(Method::POST)
            .uri(format!("/v1/sandboxes/{sandbox_id}/files:{action}"))
            .header("authorization", format!("Bearer {KEY}"))
            .header("content-type", "application/json")
            .header("idempotency-key", key)
            .body(Body::from(serde_json::to_vec(body)?))?;
        let response = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            fixture.app.clone().oneshot(request),
        )
        .await??;
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), 1024 * 1024).await?;
        Ok((status, serde_json::from_slice(&body)?))
    }

    fn is_conflict(status: StatusCode, body: &Value) -> bool {
        status == StatusCode::CONFLICT && body["code"] == "idempotency_conflict"
    }

    /// Send `first` twice under one key, then each of `changed` under it.
    /// The repeat reaches the sandbox as the first did; every change is
    /// refused.
    async fn assert_bound(
        fixture: &Fixture,
        action: &str,
        first: Value,
        changed: &[Value],
    ) -> TestDbResult<()> {
        let key = format!("file-{action}-binding");
        let sandbox = &fixture.sandbox_id;
        let (status, body) = post(fixture, sandbox, action, &key, &first).await?;
        assert!(!is_conflict(status, &body), "{action}: {body}");
        let (replay_status, replay) = post(fixture, sandbox, action, &key, &first).await?;
        assert_eq!(
            (replay_status, &replay["code"]),
            (status, &body["code"]),
            "{action}: {replay}"
        );
        for request in changed {
            let (status, body) = post(fixture, sandbox, action, &key, request).await?;
            assert!(is_conflict(status, &body), "{action} {request}: {body}");
        }
        Ok(())
    }

    /// The sandbox scopes its replay to itself, and so does the binding: the
    /// same key in another sandbox, or on another route, is a new request.
    #[tokio::test]
    async fn a_reused_write_key_refuses_another_path_or_body() -> TestDbResult<()> {
        let fixture = fixture().await?;
        let write = |path: &str, data: &[u8], append: bool| {
            json!({
                "path": path,
                "data_base64": BASE64_STANDARD.encode(data),
                "append": append,
            })
        };
        assert_bound(
            &fixture,
            "write",
            write("/workspace/a", b"first", false),
            &[
                write("/workspace/b", b"first", false),
                write("/workspace/a", b"other", false),
                write("/workspace/a", b"first", true),
                json!({
                    "path": "/workspace/a",
                    "data_base64": BASE64_STANDARD.encode(b"first"),
                    "user": "root",
                }),
            ],
        )
        .await?;

        let other = PublicSandboxId::from(seed_stopped_sandbox(&fixture.db.pool).await?);
        let key = "file-write-binding";
        let (status, body) = post(
            &fixture,
            &other,
            "write",
            key,
            &write("/workspace/b", b"other", false),
        )
        .await?;
        assert!(!is_conflict(status, &body), "{body}");
        let mkdir = json!({ "path": "/workspace/b" });
        let (status, body) = post(&fixture, &fixture.sandbox_id, "mkdir", key, &mkdir).await?;
        assert!(!is_conflict(status, &body), "{body}");
        Ok(())
    }

    /// A refused write is answered before the API asks for the sandbox's
    /// runtime, so it can neither charge an implicit wake nor restore a
    /// dormant sandbox. Runtime acquisition starts at the drain gate, whose
    /// snapshot check reads `snapshot_storage_locations`; with that table
    /// locked, a refused write still gets its 409, while the same write under
    /// its own key waits on the lock.
    #[tokio::test]
    async fn a_refused_write_never_acquires_the_runtime() -> TestDbResult<()> {
        use sqlx::Connection as _;

        let fixture = fixture().await?;
        let sandbox = &fixture.sandbox_id;
        let key = "file-write-before-runtime";
        let write = |data: &[u8]| {
            json!({
                "path": "/workspace/a",
                "data_base64": BASE64_STANDARD.encode(data),
            })
        };
        let (status, body) = post(&fixture, sandbox, "write", key, &write(b"first")).await?;
        assert!(!is_conflict(status, &body), "{body}");

        let mut lock = sqlx::PgConnection::connect(&fixture.db.database_url).await?;
        let mut held = lock.begin().await?;
        sqlx::query(sql!(
            "LOCK TABLE snapshot_storage_locations IN ACCESS EXCLUSIVE MODE"
        ))
        .execute(&mut *held)
        .await?;

        let (status, body) = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            post(&fixture, sandbox, "write", key, &write(b"other")),
        )
        .await
        .map_err(|_| "the refused write waited on runtime acquisition")??;
        assert!(is_conflict(status, &body), "{body}");

        let retry = {
            let app = fixture.app.clone();
            let request = Request::builder()
                .method(Method::POST)
                .uri(format!("/v1/sandboxes/{sandbox}/files:write"))
                .header("authorization", format!("Bearer {KEY}"))
                .header("content-type", "application/json")
                .header("idempotency-key", key)
                .body(Body::from(serde_json::to_vec(&write(b"first"))?))?;
            tokio::spawn(app.oneshot(request))
        };
        crate::test_support::wait_until_blocked_by(&mut *held).await?;
        assert!(
            !retry.is_finished(),
            "the bound write did not wait on runtime acquisition, so the lock proves nothing"
        );
        held.rollback().await?;
        let response = tokio::time::timeout(std::time::Duration::from_secs(30), retry).await???;
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), 1024 * 1024).await?;
        assert!(
            !is_conflict(status, &serde_json::from_slice(&body)?),
            "{status}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_reused_batch_key_refuses_other_entries() -> TestDbResult<()> {
        let fixture = fixture().await?;
        let entry = |path: &str, data: &[u8]| json!({ "path": path, "data_base64": BASE64_STANDARD.encode(data) });
        assert_bound(
            &fixture,
            "write_batch",
            json!({ "entries": [entry("/workspace/a", b"1"), entry("/workspace/b", b"2")] }),
            &[
                json!({ "entries": [entry("/workspace/a", b"1"), entry("/workspace/c", b"2")] }),
                json!({ "entries": [entry("/workspace/a", b"1"), entry("/workspace/b", b"3")] }),
                json!({ "entries": [entry("/workspace/a", b"1")] }),
            ],
        )
        .await
    }

    /// mkdir and remove never pass the key to the sandbox, and rename's
    /// sandbox replay compares only the key. All three refuse a changed
    /// request rather than ignoring or replaying it.
    #[tokio::test]
    async fn mkdir_remove_and_rename_keys_refuse_a_changed_request() -> TestDbResult<()> {
        let fixture = fixture().await?;
        assert_bound(
            &fixture,
            "mkdir",
            json!({ "path": "/workspace/d" }),
            &[
                json!({ "path": "/workspace/e" }),
                json!({ "path": "/workspace/d", "parents": false }),
            ],
        )
        .await?;
        assert_bound(
            &fixture,
            "remove",
            json!({ "path": "/workspace/d" }),
            &[
                json!({ "path": "/workspace/e" }),
                json!({ "path": "/workspace/d", "recursive": true }),
            ],
        )
        .await?;
        assert_bound(
            &fixture,
            "rename",
            json!({ "old_path": "/workspace/a", "new_path": "/workspace/b" }),
            &[
                json!({ "old_path": "/workspace/a", "new_path": "/workspace/c" }),
                json!({ "old_path": "/workspace/c", "new_path": "/workspace/b" }),
            ],
        )
        .await
    }
}

/// A write's later sends read its sandbox again, so the access path charges
/// one implicit wake per write: a wake an earlier send started is not charged
/// again, and a refused send that started none does not use up the charge.
mod later_sends {
    use super::batch_body_limits::seed_stopped_sandbox;
    use super::*;
    use crate::controllers::sandbox::{fetch_sandbox, lifecycle::SandboxAction};
    use crate::controllers::substrate::ExecutionActivityKind;
    use pplx_space_db_test_fixtures::{TestDbResult, pg_test_db};
    use pplx_space_sandbox_store::action_stamp::{
        ActionStamp, StartSubstrate, stamp_action_lifecycle,
    };

    fn charges_a_wake(sandbox: &Sandbox) -> bool {
        SandboxAction::ImplicitWake(ExecutionActivityKind::Access)
            .activation_class(sandbox.lifecycle.parse().ok())
            .is_some()
    }

    #[tokio::test]
    async fn a_later_send_charges_only_a_wake_no_earlier_send_started() -> TestDbResult<()> {
        let test_db = pg_test_db().await?;
        let id = seed_stopped_sandbox(&test_db.pool).await?;
        let db = Db::from(test_db.pool.clone());
        let authorized = fetch_sandbox(&db, id).await?.ok_or("seeded sandbox")?;

        assert!(charges_a_wake(
            &*sandbox_for_send(&db, &authorized, false).await?
        ));
        // The first send was refused before it woke anything.
        assert!(charges_a_wake(
            &*sandbox_for_send(&db, &authorized, true).await?
        ));

        // The first send's wake started the sandbox; the request's row still
        // reads stopped.
        if !stamp_action_lifecycle(
            &test_db.pool,
            id,
            ActionStamp::Start(StartSubstrate::ClaimsRestoring),
        )
        .await?
        {
            return Err("the stopped row takes the start stamp".into());
        }
        assert!(charges_a_wake(&authorized));
        assert!(!charges_a_wake(
            &*sandbox_for_send(&db, &authorized, true).await?
        ));
        Ok(())
    }
}

/// Only the guest's own missing-path answer carries the `resource: path`
/// detail; a not-found from a hop that could not find the sandbox stays bare.
/// The code, status, and `retryable` are the same either way.
#[tokio::test]
async fn only_a_guest_missing_path_carries_the_path_detail() {
    use axum::response::IntoResponse;
    use http_body_util::BodyExt;
    use pplx_space_public_api::{PublicErrorCode, PublicErrorDetail, PublicErrorEnvelope};

    async fn envelope(error: PublicApiError) -> (StatusCode, PublicErrorEnvelope) {
        let response = error.into_response();
        let code = response.status();
        let body = response.into_body().collect().await.unwrap().to_bytes();
        (code, serde_json::from_slice(&body).unwrap())
    }
    let missing_path = || {
        pplx_space_rpc_status_protocol::mark_guest_path_not_found(tonic::Status::not_found(
            "No such file or directory (os error 2)",
        ))
    };

    for public in [
        controller_error(ControllerError::from(missing_path())),
        unprotected_mutation_error(ControllerError::from(missing_path())),
    ] {
        let (status, path) = envelope(public).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(path.code, PublicErrorCode::NotFound);
        assert!(!path.retryable);
        assert_eq!(
            path.details,
            vec![PublicErrorDetail {
                key: "resource".to_string(),
                value: "path".to_string(),
            }]
        );
    }

    for bare in [
        ControllerError::from(tonic::Status::not_found("sandbox not found")),
        ControllerError::new(StatusCode::NOT_FOUND, "sandbox not found"),
    ] {
        let (status, envelope) = envelope(controller_error(bare)).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(envelope.code, PublicErrorCode::NotFound);
        assert!(!envelope.retryable);
        assert!(envelope.details.is_empty(), "{:?}", envelope.details);
    }
}

#[test]
fn a_parents_write_creates_the_directory_its_path_resolves_into() {
    for (path, expected) in [
        ("/workspace/a/b/file.txt", Some("/workspace/a/b")),
        ("/workspace/a/./b//file.txt", Some("/workspace/a/b")),
        ("/workspace/a/../b/file.txt", Some("/workspace/b")),
        ("/../workspace/file.txt", Some("/workspace")),
        ("project/src/main.rs", Some("project/src")),
        ("project/../src/main.rs", Some("src")),
        ("../shared/file", Some("../shared")),
        ("project/../../file", Some("..")),
        // The root and the user's home always exist.
        ("/file.txt", None),
        ("file.txt", None),
        ("project/../file.txt", None),
        // No file to write, so no directory to create for it.
        ("/", None),
        ("", None),
        ("/workspace/..", None),
    ] {
        assert_eq!(
            write_parent_directory(path).as_deref(),
            expected,
            "{path:?}"
        );
    }
}

#[test]
fn a_batch_creates_only_its_deepest_distinct_directories() {
    assert_eq!(
        deepest_parent_directories([
            "/workspace/a/one",
            "/workspace/a/b/two",
            "/workspace/ab/three",
            "/top-level",
            "/workspace/a/b/four",
            "/workspace/c/five",
        ]),
        vec!["/workspace/a/b", "/workspace/ab", "/workspace/c"]
    );
}

#[test]
fn write_requests_create_parents_only_when_asked() {
    let write: FileWriteRequest = serde_json::from_value(serde_json::json!({
        "path": "/workspace/a/b", "data_base64": "",
    }))
    .unwrap();
    assert!(
        !write.parents,
        "a missing parent stays not found by default"
    );
    let write: FileWriteRequest = serde_json::from_value(serde_json::json!({
        "path": "/workspace/a/b", "data_base64": "", "parents": true,
    }))
    .unwrap();
    assert!(write.parents);

    let batch: FileWriteBatchRequest = serde_json::from_value(serde_json::json!({
        "entries": [{ "path": "/workspace/a/b", "data_base64": "" }],
    }))
    .unwrap();
    assert!(!batch.parents);
    let batch: FileWriteBatchRequest = serde_json::from_value(serde_json::json!({
        "entries": [{ "path": "/workspace/a/b", "data_base64": "" }], "parents": true,
    }))
    .unwrap();
    assert!(batch.parents);
}

mod write_creating_parents {
    use std::cell::RefCell;

    use super::*;

    fn missing_path() -> ControllerError {
        ControllerError::from(pplx_space_rpc_status_protocol::mark_guest_path_not_found(
            tonic::Status::not_found("No such file or directory (os error 2)"),
        ))
    }

    fn status_of(result: Result<u64, PublicApiError>) -> StatusCode {
        use axum::response::IntoResponse;
        result.unwrap_err().into_response().status()
    }

    #[derive(Default)]
    struct Guest {
        writes: RefCell<Vec<String>>,
        mkdirs: RefCell<Vec<SpacedMkdirRequest>>,
    }

    /// Runs a `parents` write of `paths` against a guest whose writes answer
    /// from `outcomes` in order.
    async fn run(
        paths: &[&str],
        outcomes: Vec<Result<u64, ControllerError>>,
        mkdir_error: Option<ControllerError>,
    ) -> (Result<u64, PublicApiError>, Guest) {
        let guest = Guest::default();
        let outcomes = RefCell::new(outcomes.into_iter());
        let mkdir_error = RefCell::new(mkdir_error);
        let user = GuestUserName::parse("builder").unwrap();
        let result = write_creating_parents(
            &IdempotencyKey::parse("client-key").unwrap(),
            paths.iter().copied(),
            Some(&user),
            |key| {
                guest.writes.borrow_mut().push(key.as_str().to_string());
                let outcome = outcomes.borrow_mut().next().expect("unexpected write");
                async move { outcome }
            },
            |request| {
                guest.mkdirs.borrow_mut().push(request);
                let error = mkdir_error.borrow_mut().take();
                async move { error.map_or(Ok(()), Err) }
            },
            SandboxId::new(),
        )
        .await
        .map_err(controller_error);
        (result, guest)
    }

    #[tokio::test]
    async fn a_missing_parent_is_created_as_files_mkdir_creates_it_then_written() {
        let (result, guest) = run(
            &["/workspace/new/deep/file.txt"],
            vec![Err(missing_path()), Ok(3)],
            None,
        )
        .await;
        assert_eq!(result.unwrap(), 3);
        let mkdirs = guest.mkdirs.borrow();
        assert_eq!(mkdirs.len(), 1);
        // The same guest request `files:mkdir` sends for this path and user,
        // so the directories get its permissions and ownership.
        let expected = spaced_mkdir_request(
            SandboxId::new(),
            "/workspace/new/deep".to_string(),
            true,
            Some(&GuestUserName::parse("builder").unwrap()),
        );
        assert_eq!(mkdirs[0].operation, expected.operation);
        let op = mkdirs[0].operation.as_ref().unwrap();
        assert!(op.parents && op.exist_ok);
        assert_eq!(op.user.as_deref(), Some("builder"));
        // The guest settled the first key with its not-found answer.
        assert_eq!(
            *guest.writes.borrow(),
            vec!["client-key".to_string(), "client-key:parents".to_string()]
        );
    }

    #[tokio::test]
    async fn a_write_that_lands_creates_nothing() {
        // A write through a symlinked directory lands; mkdir would refuse it.
        let (result, guest) = run(&["/workspace/link/file.txt"], vec![Ok(5)], None).await;
        assert_eq!(result.unwrap(), 5);
        assert!(guest.mkdirs.borrow().is_empty());
        assert_eq!(guest.writes.borrow().len(), 1);
    }

    #[tokio::test]
    async fn only_a_missing_guest_path_is_retried() {
        for error in [
            ControllerError::new(StatusCode::NOT_FOUND, "sandbox not found"),
            ControllerError::new(StatusCode::FORBIDDEN, "permission denied"),
        ] {
            let status = error.status();
            let (result, guest) = run(&["/workspace/a/file"], vec![Err(error)], None).await;
            assert_eq!(status_of(result), status);
            assert!(guest.mkdirs.borrow().is_empty());
        }
        // Nothing to create for a file at the root: the 404 stands.
        let (result, guest) = run(&["/file"], vec![Err(missing_path())], None).await;
        assert_eq!(status_of(result), StatusCode::NOT_FOUND);
        assert!(guest.mkdirs.borrow().is_empty());
    }

    #[tokio::test]
    async fn a_refused_mkdir_surfaces_and_skips_the_retry() {
        let (result, guest) = run(
            &["/root/private/file"],
            vec![Err(missing_path())],
            Some(ControllerError::new(
                StatusCode::FORBIDDEN,
                "permission denied",
            )),
        )
        .await;
        assert_eq!(status_of(result), StatusCode::FORBIDDEN);
        assert_eq!(guest.writes.borrow().len(), 1);
    }

    #[tokio::test]
    async fn a_still_missing_path_after_mkdir_is_not_found() {
        let (result, guest) = run(
            &["/workspace/a/file"],
            vec![Err(missing_path()), Err(missing_path())],
            None,
        )
        .await;
        assert_eq!(status_of(result), StatusCode::NOT_FOUND);
        assert_eq!(guest.writes.borrow().len(), 2, "retried once only");
    }
}

/// A read the guest refuses before its first chunk, as it refuses a
/// directory, answers with that refusal instead of a 200 and an aborted body;
/// a read that starts streams every chunk.
#[tokio::test]
async fn a_read_refused_before_its_first_chunk_answers_with_the_refusal() {
    use http_body_util::BodyExt;
    use pplx_space_public_api::{PublicErrorCode, PublicErrorEnvelope};
    use pplx_space_sbx_mgr_client::proto::SpacedFileChunk;

    let refused = stream::iter([Err(tonic::Status::failed_precondition(
        "Is a directory (os error 21)",
    ))]);
    let response = read_response(refused)
        .await
        .expect_err("the refusal is the answer")
        .into_response();
    assert_eq!(response.status(), StatusCode::PRECONDITION_FAILED);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let envelope: PublicErrorEnvelope = serde_json::from_slice(&body).unwrap();
    assert_eq!(envelope.code, PublicErrorCode::FailedPrecondition);
    assert_eq!(envelope.message, "Is a directory (os error 21)");

    let chunk = |data: &'static [u8]| {
        Ok(SpacedFileChunk {
            data: data.to_vec().into(),
        })
    };
    let response = read_response(stream::iter([chunk(b"hel"), chunk(b"lo")]))
        .await
        .expect("a read whose first chunk arrives starts");
    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(body.as_ref(), b"hello");
}
