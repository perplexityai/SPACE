use super::*;
use crate::{
    federated_identity::{
        FEDERATED_ORG_ID_HEADER, FEDERATED_USER_ID_HEADER, FederatedIdentityConfig,
        FederatedIdentityPolicy,
    },
    routes::hidden_operations::{EnabledOrgs, HiddenOperationsGate},
};
use axum::{
    Router,
    body::{Body, Bytes},
    http::{Method, Request, header},
};
use http_body_util::BodyExt;
use pplx_space_accounts::{ApiKeyId, OrgId, UserId};
use pplx_space_accounts_store::{
    ApiSurface, CreateApiKey, NewUser, UserRole, api_keys, organizations, users,
};
use pplx_space_db_test_fixtures::{SEED_ORG_ID, TestDb, TestDbResult, pg_test_db};
use pplx_space_sql_locator::sql;
use serde_json::{Value, json};
use sha2::Digest;
use std::collections::{BTreeSet, HashMap};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};
use tower::ServiceExt;
use uuid::Uuid;

type ReplayKey = (OrgId, &'static str, &'static str, String);

#[derive(Default)]
struct InMemoryVolumeStore {
    entries: Mutex<HashMap<ReplayKey, (RequestFingerprint, VolumeRecord)>>,
    volumes: Mutex<HashMap<(OrgId, PublicVolumeId), StoredVolume>>,
    create_calls: AtomicUsize,
    get_calls: AtomicUsize,
    delete_calls: AtomicUsize,
    fail_delete: std::sync::atomic::AtomicBool,
    replace_after_read: Mutex<Option<StoredVolume>>,
    fail_next: AtomicUsize,
}

impl InMemoryVolumeStore {
    fn len(&self) -> usize {
        self.entries.lock().expect("lock").len()
    }
}

impl VolumeStore for InMemoryVolumeStore {
    fn create_volume(&self, input: CreateVolumeStoreInput) -> VolumeStoreFuture<'_> {
        self.create_calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            let mut entries = self.entries.lock().expect("lock");
            let key = (
                input.org_id,
                input.method,
                input.path,
                input.idempotency_key.as_str().to_owned(),
            );
            if let Some((fingerprint, existing)) = entries.get(&key) {
                return if *fingerprint == input.request_fingerprint {
                    Ok(existing.clone())
                } else {
                    Err(VolumeStoreError::IdempotencyConflict)
                };
            }
            if self
                .fail_next
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_ok()
            {
                return Err(VolumeStoreError::ServiceUnavailable);
            }
            let record = VolumeRecord {
                id: PublicVolumeId::new(),
                org_id: input.org_id,
                owner: input.owner,
                tenant_id: input.tenant.stored(),
                created_by: input.created_by,
                limit_mib: input.limit_mib,
                created_at: OffsetDateTime::now_utc(),
            };
            entries.insert(key, (input.request_fingerprint, record.clone()));
            self.volumes.lock().expect("lock").insert(
                (input.org_id, record.id),
                StoredVolume {
                    record: record.clone(),
                    state: VolumeState::Available {
                        latest_operation_id: None,
                    },
                },
            );
            Ok(record)
        })
    }

    fn get_volume(
        &self,
        org_id: OrgId,
        volume_id: PublicVolumeId,
    ) -> VolumeStoreFuture<'_, Option<StoredVolume>, VolumeUnavailable> {
        self.get_calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            if self.fail_next.swap(0, Ordering::SeqCst) != 0 {
                return Err(VolumeUnavailable);
            }
            let mut volumes = self.volumes.lock().expect("lock");
            let key = (org_id, volume_id);
            let observed = volumes.get(&key).cloned();
            // A concurrent update can invalidate the authorization read before deletion.
            if let Some(current) = self.replace_after_read.lock().unwrap().take() {
                volumes.insert(key, current);
            }
            Ok(observed)
        })
    }

    fn delete_available_volume(
        &self,
        org_id: OrgId,
        volume_id: PublicVolumeId,
        owner: VolumeOwner,
    ) -> VolumeStoreFuture<'_, (), DeleteVolumeError> {
        self.delete_calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            if self.fail_delete.swap(false, Ordering::SeqCst) {
                return Err(VolumeUnavailable.into());
            }
            let mut volumes = self.volumes.lock().expect("lock");
            let key = (org_id, volume_id);
            let volume = volumes.get(&key).ok_or(DeleteVolumeError::NotFound)?;
            volume.check_delete(org_id, volume_id, &owner, OffsetDateTime::now_utc())?;
            volumes.remove(&key);
            Ok(())
        })
    }
}

pub(in crate::routes::public) async fn volume_test_state(
    db: &TestDb,
    key: &str,
) -> TestDbResult<AppState> {
    seed_key(db, OrgId::from_uuid(SEED_ORG_ID), key, false).await?;
    let mut state = AppState::from_pool(db.pool.clone()).await?;
    state.volume_store = Some(Arc::new(InMemoryVolumeStore::default()));
    Ok(state)
}

async fn seed_key(
    db: &TestDb,
    org_id: OrgId,
    raw_key: &str,
    trusted_fed: bool,
) -> TestDbResult<()> {
    let creator = UserId::new();
    users::create_user(
        &db.pool,
        NewUser {
            id: creator,
            email: format!("vol-{creator}@space.invalid"),
            password_hash: "unused".to_owned(),
            display_name: "Vol Test".to_owned(),
            org_id,
            role: UserRole::Member,
        },
    )
    .await?;
    let key_id = ApiKeyId::from_uuid(Uuid::now_v7());
    api_keys::create_api_key(
        &db.pool,
        CreateApiKey {
            id: key_id,
            org_id,
            name: "volumes-http-test",
            key_hash: &crate::auth::hash_token(raw_key),
            created_by: creator,
            allowed_surfaces: &[ApiSurface::Native],
        },
    )
    .await?;
    if trusted_fed {
        sqlx::query(sql!(
            "UPDATE api_keys SET federated_owner_assertions_enabled = TRUE WHERE id = $1"
        ))
        .bind(key_id)
        .execute(&db.pool)
        .await?;
    }
    Ok(())
}

async fn build_app(
    db: &TestDb,
    enabled: EnabledOrgs,
    store: Option<Arc<InMemoryVolumeStore>>,
    federated: bool,
) -> TestDbResult<Router> {
    let mut state = AppState::from_pool(db.pool.clone()).await?;
    state.native_hidden_operations = HiddenOperationsGate::listing(enabled);
    state.volume_store = store.map(|s| s as Arc<dyn VolumeStore>);
    if federated {
        state.federated_identity = FederatedIdentityConfig {
            enabled: true,
            policy: FederatedIdentityPolicy::parse(Some("test-issuer"), None, Some(r#"["0"]"#))?,
        };
    }
    Ok(Router::new()
        .nest("/v1", crate::routes::public::v1_router(state.clone()))
        .with_state(state))
}

async fn send(
    app: &Router,
    method: Method,
    path: &str,
    bearer: Option<&str>,
    idem: Option<&str>,
    extra_headers: &[(&str, &str)],
    raw_body: Option<&str>,
) -> (StatusCode, HeaderMap, Value) {
    let (status, headers, bytes) =
        send_raw(app, method, path, bearer, idem, extra_headers, raw_body).await;
    let json = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).expect("json")
    };
    (status, headers, json)
}

async fn send_raw(
    app: &Router,
    method: Method,
    path: &str,
    bearer: Option<&str>,
    idem: Option<&str>,
    extra_headers: &[(&str, &str)],
    raw_body: Option<&str>,
) -> (StatusCode, HeaderMap, Bytes) {
    let mut b = Request::builder().method(method).uri(path);
    if let Some(tok) = bearer {
        b = b.header(header::AUTHORIZATION, format!("Bearer {tok}"));
    }
    if let Some(k) = idem {
        b = b.header("idempotency-key", k);
    }
    for (k, v) in extra_headers {
        b = b.header(*k, *v);
    }
    let body = match raw_body {
        Some(s) => {
            b = b.header(header::CONTENT_TYPE, "application/json");
            Body::from(s.as_bytes().to_vec())
        }
        None => Body::empty(),
    };
    let resp = app
        .clone()
        .oneshot(b.body(body).expect("req"))
        .await
        .expect("resp");
    let status = resp.status();
    let headers = resp.headers().clone();
    let bytes = resp.into_body().collect().await.expect("body").to_bytes();
    if status == StatusCode::NO_CONTENT {
        assert!(bytes.is_empty());
    }
    (status, headers, bytes)
}

async fn post(
    app: &Router,
    bearer: Option<&str>,
    idem: &str,
    headers: &[(&str, &str)],
) -> (StatusCode, HeaderMap, Value) {
    send(
        app,
        Method::POST,
        "/v1/volumes",
        bearer,
        Some(idem),
        headers,
        Some(r#"{"limit_mib":51200}"#),
    )
    .await
}

#[test]
fn create_fingerprint_rejects_unserializable_input() {
    let invalid = HashMap::from([(vec![1], 1)]);
    let err = super::super::sandboxes::request_fingerprint(&invalid)
        .expect_err("JSON object keys cannot be arrays");
    assert_eq!(err.classification().0, StatusCode::INTERNAL_SERVER_ERROR);
}

#[tokio::test]
async fn create_volume_handler_hides_missing_store() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let state = AppState::from_pool(db.pool.clone()).await?;
    let org = organizations::get_organization(&db.pool, OrgId::from_uuid(SEED_ORG_ID))
        .await?
        .expect("seed organization");
    let mut headers = HeaderMap::new();
    headers.insert("idempotency-key", "k-missing-store".parse().expect("key"));

    // Without a store the router skips mounting the handler entirely.
    let response = create_volume(
        State(state),
        Extension(AuthOrg(org)),
        Extension(Tenant::Unset),
        None,
        headers,
        PublicJson(CreateVolumeRequest { limit_mib: 51200 }),
    )
    .await
    .into_response();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    Ok(())
}

#[tokio::test]
async fn create_volume_contract_replay_and_conflict() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let org_id = OrgId::from_uuid(SEED_ORG_ID);
    let key = "vol-key-1";
    seed_key(&db, org_id, key, false).await?;
    let store = Arc::new(InMemoryVolumeStore::default());
    let app = build_app(
        &db,
        EnabledOrgs::Listed(BTreeSet::from([org_id])),
        Some(store.clone()),
        false,
    )
    .await?;

    let tenant = Uuid::now_v7();
    let label = tenant.to_string();
    let headers = [("x-tenant-id", label.as_str())];
    let (st, _, first) = post(&app, Some(key), "k1", &headers).await;
    assert_eq!(st, StatusCode::CREATED);
    assert_eq!(store.len(), 1);
    let id = first["id"].as_str().expect("volume ID");
    {
        let entries = store.entries.lock().expect("lock");
        let (fingerprint, record) = &entries[&(org_id, "POST", "/v1/volumes", "k1".to_owned())];
        assert_eq!(id, record.id.to_string());
        assert_eq!(record.org_id, org_id);
        assert_eq!(record.tenant_id, Some(tenant));
        assert_eq!(
            fingerprint.as_str(),
            hex::encode(sha2::Sha256::digest(br#"{"limit_mib":51200}"#))
        );
    }
    let created_at = first["created_at"].as_str().expect("creation timestamp");
    OffsetDateTime::parse(created_at, &Rfc3339).expect("rfc3339");
    assert_eq!(
        first,
        json!({
            "id": id,
            "created_by": null,
            "limit_mib": 51200,
            "lifetime": "sandbox",
            "state": "available",
            "failure_reason": null,
            "latest_operation_id": null,
            "attachments": [],
            "created_at": created_at,
        })
    );

    // Omitting attribution on a retry must not create a second key scope.
    let (st, _, replay) = post(&app, Some(key), "k1", &[]).await;
    assert_eq!(st, StatusCode::CREATED);
    assert!(replay.get("tenant_id").is_none());
    assert_eq!(replay, first);
    assert_eq!(store.len(), 1);

    // RFC 3339 cannot represent a UTC offset with a seconds component.
    {
        let mut entries = store.entries.lock().expect("lock");
        let (_, record) = entries
            .get_mut(&(org_id, "POST", "/v1/volumes", "k1".to_owned()))
            .expect("stored volume");
        assert_eq!(record.tenant_id, Some(tenant));
        let offset = time::UtcOffset::from_whole_seconds(1).expect("valid offset");
        record.created_at = record.created_at.to_offset(offset);
    }
    let (st, _, err) = post(&app, Some(key), "k1", &[]).await;
    assert_eq!(st, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(err["code"], "internal");

    let (r1, r2) = tokio::join!(
        send(
            &app,
            Method::POST,
            "/v1/volumes",
            Some(key),
            Some("k-conc"),
            &[],
            Some(r#"{"limit_mib":4096}"#)
        ),
        send(
            &app,
            Method::POST,
            "/v1/volumes",
            Some(key),
            Some("k-conc"),
            &[],
            Some(r#"{"limit_mib":4096}"#)
        ),
    );
    assert_eq!((r1.0, r2.0), (StatusCode::CREATED, StatusCode::CREATED));
    assert_eq!(r1.2, r2.2);
    assert_eq!(store.len(), 2);

    let (st, _, err) = send(
        &app,
        Method::POST,
        "/v1/volumes",
        Some(key),
        Some("k1"),
        &[],
        Some(r#"{"limit_mib":1024}"#),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT);
    assert_eq!(err["code"], json!("idempotency_conflict"));
    Ok(())
}

#[tokio::test]
async fn create_volume_two_orgs_auth_and_federated_attribution() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let org_a = OrgId::from_uuid(SEED_ORG_ID);
    let org_b = OrgId::from_uuid(Uuid::from_u128(2));
    seed_key(&db, org_a, "ka", true).await?;
    seed_key(&db, org_b, "kb", false).await?;

    let store = Arc::new(InMemoryVolumeStore::default());
    let app = build_app(&db, EnabledOrgs::All, Some(store.clone()), true).await?;

    let (st, _, err) = post(
        &app,
        None,
        "k-unauth",
        &[(FEDERATED_USER_ID_HEADER, "spoof")],
    )
    .await;
    assert_eq!(st, StatusCode::UNAUTHORIZED);
    assert_eq!(err["code"], json!("unauthorized"));

    let upstream_org = "8a3f64c2-1f2b-4c4e-9a90-1f0d4f6f5a01";
    let fed_u1 = [
        (FEDERATED_ORG_ID_HEADER, upstream_org),
        (FEDERATED_USER_ID_HEADER, "123"),
    ];
    let fed_u2 = [
        (FEDERATED_ORG_ID_HEADER, upstream_org),
        (FEDERATED_USER_ID_HEADER, "456"),
    ];
    let (st, _, _) = post(&app, Some("kb"), "k-spoof", &fed_u1).await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    let (sa, _, ba) = post(&app, Some("ka"), "shared", &[]).await;
    let (sb, _, bb) = post(&app, Some("kb"), "shared", &[]).await;
    assert_eq!((sa, sb), (StatusCode::CREATED, StatusCode::CREATED));
    assert_ne!(ba["id"], bb["id"]);
    assert_eq!(
        (&ba["created_by"], &bb["created_by"]),
        (&Value::Null, &Value::Null)
    );

    let (s1, _, v1) = post(&app, Some("ka"), "fed-k", &fed_u1).await;
    let (s1r, _, v1r) = post(&app, Some("ka"), "fed-k", &fed_u1).await;
    let (s2, _, v2) = post(&app, Some("ka"), "fed-k", &fed_u2).await;
    assert_eq!(
        (s1, s1r, s2),
        (
            StatusCode::CREATED,
            StatusCode::CREATED,
            StatusCode::CREATED
        )
    );
    let effective =
        organizations::federated_organization_user(&db.pool, "test-issuer", upstream_org, "123")
            .await?
            .expect("federated subject was materialized");
    assert_ne!(effective.org.id, org_a);
    seed_key(&db, effective.org.id, "local-in-fed", false).await?;
    let (s2r, _, v2r) = post(&app, Some("ka"), "fed-k", &fed_u2).await;
    assert_eq!(s2r, StatusCode::CREATED);
    assert_eq!(v2r, v2);

    let request = async |method: Method, key: &str, headers: &[(&str, &str)], id: &str| {
        let path = format!("/v1/volumes/{id}");
        let mut headers = headers.to_vec();
        headers.push(("x-request-id", "req-volume-owner"));
        let before = store.get_calls.load(Ordering::SeqCst);
        let (status, _, bytes) =
            send_raw(&app, method, &path, Some(key), None, &headers, None).await;
        assert_eq!(store.get_calls.load(Ordering::SeqCst), before + 1);
        (status, bytes)
    };
    let id = v1["id"].as_str().unwrap();
    let (status, body) = request(Method::GET, "ka", &fed_u1, id).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(serde_json::from_slice::<Value>(&body)?, v1);
    let missing_id = PublicVolumeId::new().to_string();
    let missing = request(Method::GET, "ka", &fed_u2, &missing_id).await;
    assert_eq!(missing.0, StatusCode::NOT_FOUND);
    assert_eq!(
        request(Method::DELETE, "ka", &fed_u2, &missing_id).await,
        missing
    );
    for method in [Method::GET, Method::DELETE] {
        assert_eq!(request(method.clone(), "ka", &fed_u2, id).await, missing);
        assert_eq!(
            request(method.clone(), "local-in-fed", &[], id).await,
            missing
        );
        assert_eq!(request(method.clone(), "kb", &[], id).await, missing);
        assert_eq!(
            request(method, "ka", &fed_u1, ba["id"].as_str().unwrap()).await,
            missing
        );
    }

    // Hold the effective org and creator attribution fixed: neither alone
    // suffices, even for a local row in a materialized organization.
    let named = |subject: &str| {
        VolumeOwner::FederatedIdentity(FederatedOwner {
            issuer: "test-issuer".parse().unwrap(),
            org_id: upstream_org.parse().unwrap(),
            subject_id: subject.parse().unwrap(),
        })
    };
    let volume_key = (effective.org.id, id.parse()?);
    for owner in [
        VolumeOwner::Local,
        VolumeOwner::FederatedIdentity(FederatedOwner {
            issuer: "other-issuer".parse()?,
            org_id: upstream_org.parse()?,
            subject_id: "123".parse()?,
        }),
        VolumeOwner::FederatedIdentity(FederatedOwner {
            issuer: "test-issuer".parse()?,
            org_id: "other-org".parse()?,
            subject_id: "123".parse()?,
        }),
    ] {
        {
            let mut volumes = store.volumes.lock().unwrap();
            volumes.get_mut(&volume_key).unwrap().record.owner = owner;
        }
        for method in [Method::GET, Method::DELETE] {
            assert_eq!(request(method, "ka", &fed_u1, id).await, missing);
        }
    }
    assert_eq!(store.delete_calls.load(Ordering::SeqCst), 0);
    {
        let mut volumes = store.volumes.lock().unwrap();
        volumes.get_mut(&volume_key).unwrap().record.owner = named("123");
    }
    assert_eq!(
        request(Method::DELETE, "ka", &fed_u1, id).await.0,
        StatusCode::NO_CONTENT
    );
    for method in [Method::DELETE, Method::GET] {
        assert_eq!(request(method, "ka", &fed_u1, id).await, missing);
    }
    assert_eq!(store.delete_calls.load(Ordering::SeqCst), 1);

    let entries = store.entries.lock().expect("lock");
    for (body, expected_org, owner) in [
        (&ba, org_a, VolumeOwner::Local),
        (&bb, org_b, VolumeOwner::Local),
        (&v1, effective.org.id, named("123")),
        (&v2, effective.org.id, named("456")),
    ] {
        assert!(body.get("tenant_id").is_none());
        let (key, (_, record)) = entries
            .iter()
            .find(|(_, (_, record))| body["id"] == record.id.to_string())
            .expect("stored volume");
        assert_eq!(key.0, expected_org);
        assert_eq!(record.org_id, expected_org);
        assert_eq!(record.owner, owner);
        assert_eq!(record.tenant_id, None);
    }
    assert_eq!(v1["created_by"], json!("123"));
    assert_eq!(v1r, v1);
    assert_eq!(v2["created_by"], json!("456"));
    assert_ne!(v1["id"], v2["id"]);
    Ok(())
}

#[tokio::test]
async fn create_volume_requires_an_asserted_owner_in_a_federated_org() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let owner = crate::federated_identity::FederatedOwner {
        issuer: "test-issuer".parse()?,
        org_id: "test-org".parse()?,
        subject_id: "123".parse()?,
    };
    let effective = crate::federated_identity::materialize_owner(
        &pplx_space_postgres_pool::Db::from(db.pool.clone()),
        &owner,
    )
    .await?;
    seed_key(&db, effective.org_id, "local-only", false).await?;
    let store = Arc::new(InMemoryVolumeStore::default());
    let app = build_app(&db, EnabledOrgs::All, Some(store.clone()), true).await?;
    let (status, _, error) = post(&app, Some("local-only"), "no-owner", &[]).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(error["code"], "forbidden");
    assert_eq!(
        error["message"],
        "federated volume creation requires an asserted owner"
    );
    assert_eq!(store.create_calls.load(Ordering::SeqCst), 0);
    Ok(())
}

#[tokio::test]
async fn create_volume_size_bounds() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let key = "vol-size";
    seed_key(&db, OrgId::from_uuid(SEED_ORG_ID), key, false).await?;
    let store = Arc::new(InMemoryVolumeStore::default());
    let app = build_app(&db, EnabledOrgs::All, Some(store.clone()), false).await?;

    // 2^44 MiB would overflow a u64 byte count.
    for size in [1_u64 << 44, 524_289, u64::MAX, 1, 524_288] {
        let before = store.create_calls.load(Ordering::SeqCst);
        let (status, _, body) = send(
            &app,
            Method::POST,
            "/v1/volumes",
            Some(key),
            Some(&format!("size-{size}")),
            &[],
            Some(&format!(r#"{{"limit_mib":{size}}}"#)),
        )
        .await;
        if size > 524_288 {
            assert_eq!(status, StatusCode::BAD_REQUEST, "{size} MiB");
            assert_eq!(body["code"], "invalid_request");
            assert_eq!(body["message"], "Size must be at most 524288 MiB.");
            assert_eq!(store.create_calls.load(Ordering::SeqCst), before);
        } else {
            assert_eq!(status, StatusCode::CREATED, "{size} MiB");
            assert_eq!(body["limit_mib"], size);
            assert_eq!(store.create_calls.load(Ordering::SeqCst), before + 1);
        }
    }

    let spec = pplx_space_public_api_http::public_docs::public_openapi_value();
    let schema =
        &spec["paths"]["/volumes"]["post"]["requestBody"]["content"]["application/json"]["schema"];
    assert_eq!(schema["type"], "object");
    assert_eq!(schema["properties"]["limit_mib"]["minimum"], 1);
    assert_eq!(schema["properties"]["limit_mib"]["maximum"], 524_288);
    Ok(())
}

#[tokio::test]
async fn create_volume_validation_retry_and_gating_parity() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let org_id = OrgId::from_uuid(SEED_ORG_ID);
    let key = "vol-key-val";
    seed_key(&db, org_id, key, false).await?;

    let store = Arc::new(InMemoryVolumeStore::default());
    let app = build_app(
        &db,
        EnabledOrgs::Listed(BTreeSet::from([org_id])),
        Some(store.clone()),
        false,
    )
    .await?;

    // Naming an enabled org as the tenant cannot authorize a different org.
    seed_key(
        &db,
        OrgId::from_uuid(Uuid::from_u128(2)),
        "other-key",
        false,
    )
    .await?;
    let label = SEED_ORG_ID.to_string();
    let headers = [("x-tenant-id", label.as_str())];
    let (st, _, _) = post(&app, Some("other-key"), "k-denied", &headers).await;
    assert_eq!(st, StatusCode::NOT_FOUND);
    let (st, _, _) = post(&app, None, "k-anonymous", &headers).await;
    assert_eq!(st, StatusCode::UNAUTHORIZED);

    let invalid = StatusCode::UNPROCESSABLE_ENTITY;
    for (idem, body, expected) in [
        (Some("k-array"), "[1]", invalid),
        (Some("k-empty"), "{}", invalid),
        (Some("k-string"), r#"{"limit_mib":"1"}"#, invalid),
        (Some("k-bool"), r#"{"limit_mib":true}"#, invalid),
        (Some("k-null"), r#"{"limit_mib":null}"#, invalid),
        (Some("k-neg"), r#"{"limit_mib":-1}"#, invalid),
        (Some("k-neg-zero"), r#"{"limit_mib":-0}"#, invalid),
        (Some("k-zero-float"), r#"{"limit_mib":0.0}"#, invalid),
        (Some("k-fraction"), r#"{"limit_mib":1.5}"#, invalid),
        (
            Some("k-over-u64"),
            r#"{"limit_mib":18446744073709551616}"#,
            invalid,
        ),
        (Some("k-dup"), r#"{"limit_mib":1,"limit_mib":2}"#, invalid),
        (Some("k0"), r#"{"limit_mib":0}"#, StatusCode::BAD_REQUEST),
        (None, r#"{"limit_mib":51200}"#, StatusCode::BAD_REQUEST),
        (Some(""), r#"{"limit_mib":51200}"#, StatusCode::BAD_REQUEST),
        (Some("k-mal"), r#"{"limit_mib":"#, StatusCode::BAD_REQUEST),
        (
            Some("k-l"),
            r#"{"limit_mib":51200,"lifetime":"persistent"}"#,
            StatusCode::UNPROCESSABLE_ENTITY,
        ),
        (
            Some("k-t"),
            r#"{"limit_mib":51200,"tenant_id":"x"}"#,
            StatusCode::UNPROCESSABLE_ENTITY,
        ),
        (
            Some("k-c"),
            r#"{"limit_mib":51200,"created_by":"u"}"#,
            StatusCode::UNPROCESSABLE_ENTITY,
        ),
    ] {
        let (st, _, err) = send(
            &app,
            Method::POST,
            "/v1/volumes",
            Some(key),
            idem,
            &[],
            Some(body),
        )
        .await;
        assert_eq!(st, expected, "{body}");
        assert_eq!(err["code"], json!("invalid_request"));
        let message = match idem {
            Some("k0") => "Size must be positive.",
            Some("k-neg") => concat!(
                "invalid request body: limit_mib: invalid value: integer `-1`, ",
                "expected u64 at line 1 column 15"
            ),
            Some("k-mal") => concat!(
                "request body is not valid JSON: limit_mib: ",
                "EOF while parsing a value at line 1 column 13"
            ),
            Some("k-t") => concat!(
                "invalid request body: tenant_id: unknown field `tenant_id`, ",
                "expected `limit_mib` at line 1 column 30"
            ),
            _ => continue,
        };
        assert_eq!(err["message"], message);
    }
    assert_eq!(store.create_calls.load(Ordering::SeqCst), 0);

    store.fail_next.store(1, Ordering::SeqCst);
    let ok_body = r#"{"limit_mib":51200}"#;
    let (st, _, err) = post(&app, Some(key), "k-retry", &[]).await;
    assert_eq!(st, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(err["code"], json!("service_unavailable"));
    assert_eq!(err["retryable"], json!(true));
    assert_eq!(store.len(), 0);

    let (st, _, created) = post(&app, Some(key), "k-retry", &[]).await;
    let (strp, _, replayed) = post(&app, Some(key), "k-retry", &[]).await;
    assert_eq!((st, strp), (StatusCode::CREATED, StatusCode::CREATED));
    assert_eq!(replayed, created);
    assert_eq!(store.len(), 1);

    let app_off = build_app(&db, EnabledOrgs::None, Some(store.clone()), false).await?;
    let app_no_store = build_app(
        &db,
        EnabledOrgs::Listed(BTreeSet::from([org_id])),
        None,
        false,
    )
    .await?;
    let rid = [("x-request-id", "req-parity-1")];
    for method in [Method::POST, Method::GET, Method::HEAD] {
        let (u_st, u_hdrs, u_body) = send(
            &app,
            method.clone(),
            "/v1/does-not-exist",
            Some(key),
            Some("ku"),
            &rid,
            Some(ok_body),
        )
        .await;
        assert_eq!(u_st, StatusCode::NOT_FOUND);
        assert!(u_hdrs.get(header::ALLOW).is_none());
        for (router, idem) in [(&app_off, "k-off"), (&app_no_store, "k-ns")] {
            let (st, hdrs, body) = send(
                router,
                method.clone(),
                "/v1/volumes",
                Some(key),
                Some(idem),
                &rid,
                Some(ok_body),
            )
            .await;
            assert_eq!(st, u_st);
            assert!(hdrs.get(header::ALLOW).is_none());
            assert_eq!(body, u_body);
        }
    }
    let (st, _, _) = send(&app, Method::GET, "/v1/volumes", Some(key), None, &[], None).await;
    assert_eq!(st, StatusCode::METHOD_NOT_ALLOWED);
    Ok(())
}

#[tokio::test]
async fn get_volume_exposes_mount_state_and_keeps_the_latest_operation_after_cleanup()
-> TestDbResult<()> {
    let db = pg_test_db().await?;
    let org_id = OrgId::from_uuid(SEED_ORG_ID);
    let key = "vol-read";
    seed_key(&db, org_id, key, false).await?;
    let store = Arc::new(InMemoryVolumeStore::default());
    let app = build_app(&db, EnabledOrgs::All, Some(store.clone()), false).await?;
    let (status, _, created) = post(&app, Some(key), "create-for-read", &[]).await;
    assert_eq!(status, StatusCode::CREATED);
    let id: PublicVolumeId = created["id"].as_str().unwrap().parse().unwrap();
    let path = format!("/v1/volumes/{id}");
    let read = || send(&app, Method::GET, &path, Some(key), None, &[], None);
    let (status, _, body) = read().await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, created);
    assert!(body.get("tenant_id").is_none());

    let spec = pplx_space_public_api_http::public_docs::public_openapi_value();
    let mut leaked = body.clone();
    leaked["tenant_id"] = json!(org_id.to_string());
    for (route, method, status) in [
        ("/volumes", "post", "201"),
        ("/volumes/{volume_id}", "get", "200"),
    ] {
        let schema = &spec["paths"][route][method]["responses"][status]["content"]["application/json"]
            ["schema"];
        let validator = jsonschema::validator_for(schema).expect("volume response schema");
        assert!(validator.is_valid(&body), "{method} {route}");
        assert!(!validator.is_valid(&leaked), "{method} {route}");
    }

    let operation = OperationId::new();
    let sandbox = PublicSandboxId::new();
    let attachments = vec![VolumeAttachment {
        sandbox_id: sandbox,
        path: "/data".to_owned(),
        subpath: None,
        access: VolumeAccess::Write,
        operation_id: operation,
    }];
    let mut expected = created.clone();
    expected["latest_operation_id"] = json!(operation);
    expected["attachments"] = json!([{
        "sandbox_id": sandbox, "path": "/data", "subpath": null, "access": "write", "operation_id": operation,
    }]);
    for (state, name, failure) in [
        (
            VolumeState::Attaching {
                latest_operation_id: operation,
                attachments: attachments.clone(),
            },
            "attaching",
            Value::Null,
        ),
        (
            VolumeState::Attached {
                latest_operation_id: operation,
                attachments: attachments.clone(),
            },
            "attached",
            Value::Null,
        ),
        (
            VolumeState::FailedBound {
                latest_operation_id: operation,
                attachments,
                failure_reason: VolumeFailureReason::MountFailed,
            },
            "failed_bound",
            json!("mount_failed"),
        ),
    ] {
        // Bound volumes do not expire, even while the first mount is in flight.
        {
            let mut volumes = store.volumes.lock().unwrap();
            let volume = volumes.get_mut(&(org_id, id)).unwrap();
            volume.record.created_at = OffsetDateTime::UNIX_EPOCH;
            volume.state = state;
        }
        expected["created_at"] = json!("1970-01-01T00:00:00Z");
        expected["state"] = json!(name);
        expected["failure_reason"] = failure;
        let (status, _, error) =
            send(&app, Method::DELETE, &path, Some(key), None, &[], None).await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(error["code"], "conflict");
        assert_eq!(error["message"], "Volume is already reserved or attached.");
        assert_eq!(error["retryable"], false);
        assert_eq!(
            error["details"],
            json!([{"key":"reason","value":"volume_in_use"}])
        );
        let (status, _, actual) = read().await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(actual, expected);
    }

    {
        let mut volumes = store.volumes.lock().unwrap();
        let volume = volumes.get_mut(&(org_id, id)).unwrap();
        volume.state = VolumeState::Available {
            latest_operation_id: Some(operation),
        };
        volume.record.created_at =
            OffsetDateTime::parse(created["created_at"].as_str().unwrap(), &Rfc3339).unwrap();
    }
    let mut cleaned = created;
    cleaned["latest_operation_id"] = json!(operation);
    let (status, _, actual) = read().await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(actual, cleaned);
    let (status, _, _) = send(&app, Method::DELETE, &path, Some(key), None, &[], None).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    Ok(())
}

#[tokio::test]
async fn get_volume_hides_foreign_expired_and_missing_resources_and_unmounted_routes()
-> TestDbResult<()> {
    let db = pg_test_db().await?;
    let org = OrgId::from_uuid(SEED_ORG_ID);
    let other = OrgId::from_uuid(Uuid::from_u128(2));
    seed_key(&db, org, "owner", false).await?;
    seed_key(&db, other, "other", false).await?;
    let store = Arc::new(InMemoryVolumeStore::default());
    let app = build_app(&db, EnabledOrgs::All, Some(store.clone()), false).await?;
    let (status, _, created) = post(&app, Some("owner"), "private", &[]).await;
    assert_eq!(status, StatusCode::CREATED);
    let id: PublicVolumeId = created["id"].as_str().unwrap().parse().unwrap();
    let path = format!("/v1/volumes/{id}");
    let rid = [("x-request-id", "req-volume-read")];
    for method in [Method::GET, Method::DELETE] {
        let (status, _, error) = send(&app, method, &path, None, None, &rid, None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert_eq!(error["code"], "unauthorized");
        assert_eq!(error["message"], "Missing or invalid Authorization header");
    }
    let (status, _, missing) = send(
        &app,
        Method::GET,
        &format!("/v1/volumes/{}", PublicVolumeId::new()),
        Some("owner"),
        None,
        &rid,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(missing["code"], "not_found");
    assert_eq!(missing["message"], "Resource not found.");
    assert_eq!(missing["retryable"], false);
    for method in [Method::GET, Method::DELETE] {
        let (status, _, foreign) = send(&app, method, &path, Some("other"), None, &rid, None).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(foreign, missing);
    }
    for invalid in [
        "invalid".to_owned(),
        OperationId::new().to_string(),
        PublicSandboxId::new().to_string(),
        "vol_xyz".to_owned(),
    ] {
        let path = format!("/v1/volumes/{invalid}");
        for method in [Method::GET, Method::DELETE] {
            let (status, _, error) =
                send(&app, method, &path, Some("owner"), None, &rid, None).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{invalid}");
            assert_eq!(error["code"], "invalid_request");
            assert_eq!(error["message"], "invalid volume id");
        }
    }
    store.fail_next.store(1, Ordering::SeqCst);
    let (status, _, error) = send(&app, Method::GET, &path, Some("owner"), None, &rid, None).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(error["code"], "service_unavailable");
    assert_eq!(error["retryable"], true);
    let disabled = build_app(
        &db,
        EnabledOrgs::Listed(BTreeSet::from([other])),
        Some(store.clone()),
        false,
    )
    .await?;
    let absent = build_app(&db, EnabledOrgs::All, None, false).await?;
    for method in [Method::GET, Method::DELETE, Method::PUT] {
        let (_, _, unknown) = send(
            &app,
            method.clone(),
            "/v1/unknown",
            Some("owner"),
            None,
            &rid,
            None,
        )
        .await;
        for router in [&disabled, &absent] {
            let (status, headers, body) = send(
                router,
                method.clone(),
                &path,
                Some("owner"),
                None,
                &rid,
                None,
            )
            .await;
            assert_eq!(status, StatusCode::NOT_FOUND);
            assert!(!headers.contains_key(header::ALLOW));
            assert_eq!(body, unknown);
        }
    }
    {
        let mut volumes = store.volumes.lock().unwrap();
        let volume = volumes.get_mut(&(org, id)).unwrap();
        let now = OffsetDateTime::now_utc();
        volume.record.created_at = now - time::Duration::days(30);
        assert!(!volume.expired_at(now - time::Duration::nanoseconds(1)));
        assert!(volume.expired_at(now));
    }
    for method in [Method::GET, Method::DELETE] {
        let (status, _, body) = send(&app, method, &path, Some("owner"), None, &rid, None).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body, missing);
    }
    Ok(())
}

#[tokio::test]
async fn delete_volume_requires_an_actor_on_both_mounts() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let org = OrgId::from_uuid(Uuid::from_u128(2));
    let key = "volume-service-delete";
    seed_key(&db, org, key, false).await?;
    let creators = users::list_organization_users(&db.pool, org).await?;
    assert_eq!(creators.len(), 1);
    assert!(users::delete_user(&db.pool, creators[0].id).await?);
    assert!(
        users::list_organization_users(&db.pool, org)
            .await?
            .is_empty()
    );

    let store = Arc::new(InMemoryVolumeStore::default());
    let mut state = AppState::from_pool(db.pool.clone()).await?;
    state.native_hidden_operations = HiddenOperationsGate::listing(EnabledOrgs::All);
    state.volume_store = Some(store.clone());
    let app = crate::routes::public_api_router(state.clone()).with_state(state);
    let id = PublicVolumeId::new();
    for root in ["/v1", "/api/v1"] {
        let path = format!("{root}/volumes/{id}");
        let (status, _, error) =
            send(&app, Method::DELETE, &path, Some(key), None, &[], None).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{path}: {error}");
        assert_eq!(error["code"], "forbidden");
        assert_eq!(
            error["message"],
            "this operation requires an effective owner; a service credential cannot call it"
        );
        assert_eq!(store.create_calls.load(Ordering::SeqCst), 0);
        assert_eq!(store.get_calls.load(Ordering::SeqCst), 0);
        assert_eq!(store.delete_calls.load(Ordering::SeqCst), 0);
    }
    Ok(())
}

#[tokio::test]
async fn delete_volume_rechecks_the_locked_row_after_authorization() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let key = "volume-race";
    seed_key(&db, OrgId::from_uuid(SEED_ORG_ID), key, true).await?;
    let upstream_org = "8a3f64c2-1f2b-4c4e-9a90-1f0d4f6f5a01";
    let headers = [
        (FEDERATED_ORG_ID_HEADER, upstream_org),
        (FEDERATED_USER_ID_HEADER, "123"),
        ("x-request-id", "req-race"),
    ];
    let store = Arc::new(InMemoryVolumeStore::default());
    let app = build_app(&db, EnabledOrgs::All, Some(store.clone()), true).await?;
    let (status, _, created) = post(&app, Some(key), "before-race", &headers).await;
    assert_eq!(status, StatusCode::CREATED);
    let original = store
        .volumes
        .lock()
        .unwrap()
        .values()
        .next()
        .unwrap()
        .clone();
    let target = (original.record.org_id, original.record.id);
    let delete = async |id: PublicVolumeId| {
        let path = format!("/v1/volumes/{id}");
        let (status, _, bytes) =
            send_raw(&app, Method::DELETE, &path, Some(key), None, &headers, None).await;
        (status, bytes)
    };
    assert_eq!(created["id"], target.1.to_string());
    let missing = delete(PublicVolumeId::new()).await;
    assert_eq!(missing.0, StatusCode::NOT_FOUND);
    let mut other = original.clone();
    other.record.owner = VolumeOwner::FederatedIdentity(FederatedOwner {
        issuer: "test-issuer".parse()?,
        org_id: upstream_org.parse()?,
        subject_id: "456".parse()?,
    });
    let mut bound = original.clone();
    bound.state = VolumeState::Attaching {
        latest_operation_id: OperationId::new(),
        attachments: vec![],
    };
    let mut other_bound = other.clone();
    other_bound.state = bound.state.clone();
    let mut expired = original.clone();
    expired.record.created_at = OffsetDateTime::UNIX_EPOCH;
    let mut foreign = original.clone();
    foreign.record.org_id = OrgId::new();
    let mut wrong_id = original.clone();
    wrong_id.record.id = PublicVolumeId::new();
    for current in [other, other_bound, expired, foreign, wrong_id] {
        store
            .volumes
            .lock()
            .unwrap()
            .insert(target, original.clone());
        *store.replace_after_read.lock().unwrap() = Some(current.clone());
        assert_eq!(delete(target.1).await, missing);
        assert_eq!(store.volumes.lock().unwrap().get(&target), Some(&current));
    }
    store.volumes.lock().unwrap().insert(target, original);
    *store.replace_after_read.lock().unwrap() = Some(bound.clone());
    let (status, bytes) = delete(target.1).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(
        serde_json::from_slice::<Value>(&bytes)?["details"][0]["value"],
        "volume_in_use"
    );
    assert_eq!(store.volumes.lock().unwrap().get(&target), Some(&bound));
    Ok(())
}

#[tokio::test]
async fn delete_volume_succeeds_once_and_create_replay_does_not_resurrect_it() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let org = OrgId::from_uuid(SEED_ORG_ID);
    let key = "volume-creator";
    seed_key(&db, org, key, false).await?;
    seed_key(&db, org, "same-org-member", false).await?;
    let store = Arc::new(InMemoryVolumeStore::default());
    let app = build_app(&db, EnabledOrgs::All, Some(store.clone()), false).await?;
    let (status, _, created) = post(&app, Some(key), "create", &[]).await;
    assert_eq!(status, StatusCode::CREATED);
    let path = format!("/v1/volumes/{}", created["id"].as_str().expect("volume ID"));
    let delete = || {
        send(
            &app,
            Method::DELETE,
            &path,
            Some("same-org-member"),
            None,
            &[],
            None,
        )
    };

    store.fail_delete.store(true, Ordering::SeqCst);
    let (status, _, error) = delete().await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(error["code"], "service_unavailable");
    assert_eq!(error["message"], "Storage temporarily unavailable.");
    assert_eq!(store.delete_calls.load(Ordering::SeqCst), 1);
    assert_eq!(error["retryable"], true);

    let (first, second) = tokio::join!(delete(), delete());
    let mut statuses = [first.0, second.0];
    statuses.sort();
    assert_eq!(statuses, [StatusCode::NO_CONTENT, StatusCode::NOT_FOUND]);
    let (status, _, replay) = post(&app, Some(key), "create", &[]).await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(replay, created);
    for method in [Method::GET, Method::DELETE] {
        let (status, _, body) = send(&app, method, &path, Some(key), None, &[], None).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body["code"], "not_found");
    }
    Ok(())
}
