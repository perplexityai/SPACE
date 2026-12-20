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
    body::Body,
    http::{Method, Request, header},
};
use http_body_util::BodyExt;
use pplx_space_accounts::{ApiKeyId, OrgId, UserId};
use pplx_space_accounts_store::{
    ApiSurface, CreateApiKey, NewUser, UserRole, api_keys, organizations, users,
};
use pplx_space_db_test_fixtures::{SEED_ORG_ID, TestDb, TestDbResult, pg_test_db};
use pplx_space_postgres_pool::Db;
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

mod postgres;

type ReplayKey = (OrgId, &'static str, &'static str, String);

#[derive(Default)]
struct InMemoryVolumeStore {
    entries: Mutex<HashMap<ReplayKey, (RequestFingerprint, VolumeRecord)>>,
}

impl VolumeStore for InMemoryVolumeStore {
    fn create_volume(&self, input: CreateVolumeStoreInput) -> VolumeStoreFuture<'_> {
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
            Ok(record)
        })
    }
}

/// The store a test runs against. Every create test runs against both.
#[derive(Clone, Copy, Debug)]
enum StoreKind {
    InMemory,
    Postgres,
}

enum Backend {
    InMemory(InMemoryVolumeStore),
    Postgres(PostgresVolumeStore),
}

/// A volume as a store holds it, with the org and key of its replay record.
struct Stored {
    key_org: OrgId,
    idempotency_key: String,
    fingerprint: String,
    record: VolumeRecord,
}

/// One of the two stores, behind what a test observes from outside it: the
/// calls, their inputs, and a failure on request before the store is called.
struct TestStore {
    backend: Backend,
    pool: sqlx::PgPool,
    create_calls: AtomicUsize,
    fail_next: AtomicUsize,
    inputs: Mutex<Vec<CreateVolumeStoreInput>>,
}

impl TestStore {
    fn new(kind: StoreKind, db: &TestDb) -> Arc<Self> {
        Arc::new(Self {
            backend: match kind {
                StoreKind::InMemory => Backend::InMemory(InMemoryVolumeStore::default()),
                StoreKind::Postgres => {
                    Backend::Postgres(PostgresVolumeStore::new(Db::from(db.pool.clone())))
                }
            },
            pool: db.pool.clone(),
            create_calls: AtomicUsize::new(0),
            fail_next: AtomicUsize::new(0),
            inputs: Mutex::default(),
        })
    }

    /// Every volume the store holds. For Postgres this reads the tables.
    async fn stored(&self) -> Vec<Stored> {
        match &self.backend {
            Backend::InMemory(store) => {
                let entries = store.entries.lock().expect("lock");
                let stored = entries.iter().map(|(key, (fingerprint, record))| Stored {
                    key_org: key.0,
                    idempotency_key: key.3.clone(),
                    fingerprint: fingerprint.as_str().to_owned(),
                    record: record.clone(),
                });
                stored.collect()
            }
            Backend::Postgres(_) => postgres::stored(&self.pool).await,
        }
    }

    async fn len(&self) -> usize {
        self.stored().await.len()
    }

    async fn find(&self, org_id: OrgId, idempotency_key: &str) -> Stored {
        let mut stored = self.stored().await;
        stored.retain(|s| s.key_org == org_id && s.idempotency_key == idempotency_key);
        assert_eq!(stored.len(), 1, "{org_id:?} {idempotency_key}");
        stored.remove(0)
    }
}

impl VolumeStore for TestStore {
    fn create_volume(&self, input: CreateVolumeStoreInput) -> VolumeStoreFuture<'_> {
        self.create_calls.fetch_add(1, Ordering::SeqCst);
        self.inputs.lock().expect("lock").push(input.clone());
        if self
            .fail_next
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok()
        {
            return Box::pin(async { Err(VolumeStoreError::ServiceUnavailable) });
        }
        match &self.backend {
            Backend::InMemory(store) => store.create_volume(input),
            Backend::Postgres(store) => store.create_volume(input),
        }
    }
}

/// Declares each create test twice: against the in-memory store and against
/// the Postgres store.
macro_rules! on_both_stores {
    ($($test:ident),* $(,)?) => {
        mod in_memory_store {
            $(#[tokio::test]
            async fn $test() -> super::TestDbResult<()> {
                super::$test(super::StoreKind::InMemory).await
            })*
        }
        mod postgres_store {
            $(#[tokio::test]
            async fn $test() -> super::TestDbResult<()> {
                super::$test(super::StoreKind::Postgres).await
            })*
        }
    };
}

on_both_stores!(
    create_volume_contract_replay_and_conflict,
    create_volume_two_orgs_auth_and_federated_attribution,
    create_volume_requires_an_asserted_owner_in_a_federated_org,
    create_volume_passes_the_authenticated_user_to_the_store,
    create_volume_refuses_a_credential_without_a_user,
    create_volume_size_bounds,
    create_volume_validation_retry_and_gating_parity,
    create_volume_keeps_a_forged_owner_key_in_its_own_org,
);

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
    store: Option<Arc<dyn VolumeStore>>,
    federated: bool,
) -> TestDbResult<Router> {
    let mut state = AppState::from_pool(db.pool.clone()).await?;
    state.native_hidden_operations = HiddenOperationsGate::listing(enabled);
    state.volume_store = store;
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
    let json = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).expect("json")
    };
    (status, headers, json)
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

async fn create_volume_contract_replay_and_conflict(kind: StoreKind) -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let org_id = OrgId::from_uuid(SEED_ORG_ID);
    let key = "vol-key-1";
    seed_key(&db, org_id, key, false).await?;
    let store = TestStore::new(kind, &db);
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
    assert_eq!(store.len().await, 1);
    let id = first["id"].as_str().expect("volume ID");
    {
        let Stored {
            fingerprint,
            record,
            ..
        } = store.find(org_id, "k1").await;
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
    let spec = pplx_space_public_api_http::public_docs::public_openapi_value();
    let schema = &spec["paths"]["/volumes"]["post"]["responses"]["201"]["content"]["application/json"]
        ["schema"];
    let validator = jsonschema::validator_for(schema).expect("volume response schema");
    assert!(validator.is_valid(&first));
    let mut leaked = first.clone();
    leaked["tenant_id"] = json!(label);
    assert!(!validator.is_valid(&leaked));

    // Omitting attribution on a retry must not create a second key scope.
    let (st, _, replay) = post(&app, Some(key), "k1", &[]).await;
    assert_eq!(st, StatusCode::CREATED);
    assert!(replay.get("tenant_id").is_none());
    assert_eq!(replay, first);
    assert_eq!(store.len().await, 1);

    // RFC 3339 cannot represent a UTC offset with a seconds component. Only
    // the in-memory store can hold such a time: a stored replay cannot.
    if let Backend::InMemory(memory) = &store.backend {
        {
            let mut entries = memory.entries.lock().expect("lock");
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
    }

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
    assert_eq!(store.len().await, 2);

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

async fn create_volume_two_orgs_auth_and_federated_attribution(
    kind: StoreKind,
) -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let org_a = OrgId::from_uuid(SEED_ORG_ID);
    let org_b = OrgId::from_uuid(Uuid::from_u128(2));
    seed_key(&db, org_a, "ka", true).await?;
    seed_key(&db, org_b, "kb", false).await?;

    let store = TestStore::new(kind, &db);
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
    let (s2r, _, v2r) = post(&app, Some("ka"), "fed-k", &fed_u2).await;
    assert_eq!(s2r, StatusCode::CREATED);
    assert_eq!(v2r, v2);

    let named = |subject: &str| {
        VolumeOwner::FederatedIdentity(FederatedOwner {
            issuer: "test-issuer".parse().unwrap(),
            org_id: upstream_org.parse().unwrap(),
            subject_id: subject.parse().unwrap(),
        })
    };
    let entries = store.stored().await;
    for (body, expected_org, owner) in [
        (&ba, org_a, VolumeOwner::Local),
        (&bb, org_b, VolumeOwner::Local),
        (&v1, effective.org.id, named("123")),
        (&v2, effective.org.id, named("456")),
    ] {
        assert!(body.get("tenant_id").is_none());
        let Stored {
            key_org, record, ..
        } = entries
            .iter()
            .find(|stored| body["id"] == stored.record.id.to_string())
            .expect("stored volume");
        assert_eq!(*key_org, expected_org);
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

async fn create_volume_requires_an_asserted_owner_in_a_federated_org(
    kind: StoreKind,
) -> TestDbResult<()> {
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
    let store = TestStore::new(kind, &db);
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

async fn create_volume_passes_the_authenticated_user_to_the_store(
    kind: StoreKind,
) -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let org_id = OrgId::from_uuid(SEED_ORG_ID);
    let key = "vol-owner-user";
    seed_key(&db, org_id, key, true).await?;
    let key_creator: UserId =
        sqlx::query_scalar(sql!("SELECT created_by FROM api_keys WHERE key_hash = $1"))
            .bind(crate::auth::hash_token(key))
            .fetch_one(&db.pool)
            .await?;
    let store = TestStore::new(kind, &db);
    let app = build_app(&db, EnabledOrgs::All, Some(store.clone()), true).await?;

    // One key and one body: only the asserted owner changes between requests.
    let upstream_org = "8a3f64c2-1f2b-4c4e-9a90-1f0d4f6f5a01";
    let asserted = |subject| {
        [
            (FEDERATED_ORG_ID_HEADER, upstream_org),
            (FEDERATED_USER_ID_HEADER, subject),
        ]
    };
    let (local_status, _, local) = post(&app, Some(key), "owner-user", &[]).await;
    let (first_status, _, first) = post(&app, Some(key), "owner-user", &asserted("123")).await;
    let (second_status, _, second) = post(&app, Some(key), "owner-user", &asserted("456")).await;
    assert_eq!(
        (local_status, first_status, second_status),
        (
            StatusCode::CREATED,
            StatusCode::CREATED,
            StatusCode::CREATED
        )
    );

    let mut effective = Vec::new();
    for subject in ["123", "456"] {
        let found = organizations::federated_organization_user(
            &db.pool,
            "test-issuer",
            upstream_org,
            subject,
        )
        .await?
        .expect("federated subject was materialized");
        assert_eq!(found.user.org_id, found.org.id);
        effective.push((found.org.id, found.user.id));
    }
    let expected = [(org_id, key_creator), effective[0], effective[1]];
    let seen: Vec<_> = store
        .inputs
        .lock()
        .expect("lock")
        .iter()
        .map(|input| (input.org_id, input.owner_user_id))
        .collect();
    assert_eq!(seen, expected);
    let users: BTreeSet<_> = expected.iter().map(|(_, user)| *user).collect();
    assert_eq!(users.len(), 3);

    // The user id is for the store only: the response does not change.
    for (body, (_, user)) in [&local, &first, &second].into_iter().zip(expected) {
        assert!(body.get("owner_user_id").is_none());
        assert!(!body.to_string().contains(&user.as_uuid().to_string()));
        assert_eq!(body.as_object().expect("volume object").len(), 9);
    }
    Ok(())
}

async fn create_volume_refuses_a_credential_without_a_user(kind: StoreKind) -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let org_id = OrgId::from_uuid(Uuid::from_u128(2));
    let key = "vol-no-user";
    seed_key(&db, org_id, key, false).await?;
    let store = TestStore::new(kind, &db);
    let app = build_app(&db, EnabledOrgs::All, Some(store.clone()), false).await?;
    let (status, _, _) = post(&app, Some(key), "with-user", &[]).await;
    assert_eq!(status, StatusCode::CREATED);

    // The key's creator leaves its organization: the key resolves no user.
    let moved = sqlx::query(sql!(
        "UPDATE users SET org_id = $1
         WHERE id = (SELECT created_by FROM api_keys WHERE key_hash = $2)"
    ))
    .bind(SEED_ORG_ID)
    .bind(crate::auth::hash_token(key))
    .execute(&db.pool)
    .await?;
    assert_eq!(moved.rows_affected(), 1);
    let (status, _, error) = post(&app, Some(key), "without-user", &[]).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(error["code"], "forbidden");
    assert_eq!(
        error["message"],
        "this operation requires an effective owner; a service credential cannot call it"
    );
    assert_eq!(store.create_calls.load(Ordering::SeqCst), 1);
    assert_eq!(store.len().await, 1);
    Ok(())
}

async fn create_volume_size_bounds(kind: StoreKind) -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let key = "vol-size";
    seed_key(&db, OrgId::from_uuid(SEED_ORG_ID), key, false).await?;
    let store = TestStore::new(kind, &db);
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

async fn create_volume_validation_retry_and_gating_parity(kind: StoreKind) -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let org_id = OrgId::from_uuid(SEED_ORG_ID);
    let key = "vol-key-val";
    seed_key(&db, org_id, key, false).await?;

    let store = TestStore::new(kind, &db);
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
    assert_eq!(store.len().await, 0);

    let (st, _, created) = post(&app, Some(key), "k-retry", &[]).await;
    let (strp, _, replayed) = post(&app, Some(key), "k-retry", &[]).await;
    assert_eq!((st, strp), (StatusCode::CREATED, StatusCode::CREATED));
    assert_eq!(replayed, created);
    assert_eq!(store.len().await, 1);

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

/// A key that starts with `native-owner-` has the form that `owner_scope`
/// gives the key of a caller with an asserted owner, and a local caller can
/// send one by hand. It gains nothing: a record is scoped to its org, and the
/// records of a federated caller are in an org where no local caller can act.
async fn create_volume_keeps_a_forged_owner_key_in_its_own_org(
    kind: StoreKind,
) -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let local_org = OrgId::from_uuid(SEED_ORG_ID);
    seed_key(&db, local_org, "trusted", true).await?;
    let upstream_org = "8a3f64c2-1f2b-4c4e-9a90-1f0d4f6f5a01";
    let owner = FederatedOwner {
        issuer: "test-issuer".parse()?,
        org_id: upstream_org.parse()?,
        subject_id: "123".parse()?,
    };
    let subject =
        crate::federated_identity::materialize_owner(&Db::from(db.pool.clone()), &owner).await?;
    seed_key(&db, subject.org_id, "in-federated-org", false).await?;
    let store = TestStore::new(kind, &db);
    let app = build_app(&db, EnabledOrgs::All, Some(store.clone()), true).await?;

    // The text that `owner_scope` makes of this subject's key "retry-1".
    let mut hash = sha2::Sha256::new();
    hash.update(subject.user_id.as_uuid().as_bytes());
    hash.update(b"retry-1");
    let forged = format!("native-owner-{}", hex::encode(hash.finalize()));

    // A federated org refuses a caller that asserts no owner, whatever its key.
    let (status, _, error) = post(&app, Some("in-federated-org"), &forged, &[]).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(
        error["message"],
        "federated volume creation requires an asserted owner"
    );
    assert_eq!(store.create_calls.load(Ordering::SeqCst), 0);
    assert_eq!(store.len().await, 0);

    // A local org stores the key like any other key, under that org only.
    let (status, _, local) = post(&app, Some("trusted"), &forged, &[]).await;
    assert_eq!(status, StatusCode::CREATED);
    let stored = store.stored().await;
    assert_eq!(stored.len(), 1);
    assert_eq!(stored[0].key_org, local_org);
    assert_eq!(stored[0].idempotency_key, forged);

    // The subject's own key becomes the same text through the route, in the
    // subject's org: it creates a volume and does not replay the local one.
    let asserted = [
        (FEDERATED_ORG_ID_HEADER, upstream_org),
        (FEDERATED_USER_ID_HEADER, "123"),
    ];
    let (status, _, federated) = post(&app, Some("trusted"), "retry-1", &asserted).await;
    assert_eq!(status, StatusCode::CREATED);
    assert_ne!(federated["id"], local["id"]);
    assert_eq!(
        (&local["created_by"], &federated["created_by"]),
        (&Value::Null, &json!("123"))
    );
    for (org_id, body) in [(local_org, &local), (subject.org_id, &federated)] {
        let own = store.find(org_id, &forged).await;
        assert_eq!(body["id"], own.record.id.to_string());
    }
    assert_eq!(
        post(&app, Some("trusted"), "retry-1", &asserted).await.2,
        federated
    );
    assert_eq!(post(&app, Some("trusted"), &forged, &[]).await.2, local);
    assert_eq!(store.len().await, 2);

    // An asserted owner ran in its materialized org, which is not a local one.
    let ran_in: Vec<_> = store
        .inputs
        .lock()
        .expect("lock")
        .iter()
        .map(|input| (input.org_id, input.owner == VolumeOwner::Local))
        .collect();
    let subject_org = (subject.org_id, false);
    assert_eq!(
        ran_in,
        [
            (local_org, true),
            subject_org,
            subject_org,
            (local_org, true)
        ]
    );
    assert!(organizations::organization_has_local_owner(&db.pool, local_org).await?);
    assert!(!organizations::organization_has_local_owner(&db.pool, subject.org_id).await?);
    Ok(())
}
