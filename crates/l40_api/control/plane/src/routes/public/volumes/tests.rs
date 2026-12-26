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
use pplx_space_feature_flags::{
    Attributes, FeatureFlagClient, FeatureFlagProvider, ProviderState,
    SPACE_NATIVE_HIDDEN_OPERATIONS_FLAG, SPACE_NATIVE_VOLUME_OPERATIONS_FLAG, Unresolved,
};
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
    volumes: Mutex<HashMap<(OrgId, PublicVolumeId), StoredVolume>>,
    get_calls: AtomicUsize,
    delete_calls: AtomicUsize,
    fail_next: AtomicUsize,
    fail_delete: AtomicUsize,
    /// The next read returns the volume and removes it, as when another
    /// delete commits between the read and the delete of one request.
    vanish_after_read: AtomicUsize,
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
            self.volumes.lock().expect("lock").insert(
                (input.org_id, record.id),
                StoredVolume {
                    record: record.clone(),
                    owner_user_id: input.owner_user_id,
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
            if self.vanish_after_read.swap(0, Ordering::SeqCst) != 0 {
                return Ok(volumes.remove(&key));
            }
            Ok(volumes.get(&key).cloned())
        })
    }

    /// The check of the user, the check of the state and the removal are
    /// one step under the lock. The replay entry of the create stays.
    fn delete_available_volume(
        &self,
        org_id: OrgId,
        volume_id: PublicVolumeId,
        owner_user_id: UserId,
    ) -> VolumeStoreFuture<'_, (), DeleteVolumeError> {
        self.delete_calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            if self.fail_delete.swap(0, Ordering::SeqCst) != 0 {
                return Err(VolumeUnavailable.into());
            }
            let mut volumes = self.volumes.lock().expect("lock");
            let key = (org_id, volume_id);
            let available = match volumes.get(&key) {
                None => return Err(DeleteVolumeError::NotFound),
                Some(volume) if volume.owner_user_id != owner_user_id => {
                    return Err(DeleteVolumeError::NotFound);
                }
                Some(volume) => matches!(volume.state, VolumeState::Available { .. }),
            };
            if !available {
                return Err(DeleteVolumeError::InUse);
            }
            volumes.remove(&key);
            Ok(())
        })
    }
}

/// A state with a Native key of the seed organization and an empty volume
/// store, for a test outside this module that mounts the volume routes.
pub(in crate::routes::public) async fn volume_test_state(
    db: &TestDb,
    key: &str,
) -> TestDbResult<AppState> {
    seed_key(db, OrgId::from_uuid(SEED_ORG_ID), key, false).await?;
    let mut state = AppState::from_pool(db.pool.clone()).await?;
    state.volume_store = Some(Arc::new(InMemoryVolumeStore::default()));
    Ok(state)
}

/// The store a test runs against. Each test of `on_both_stores!` runs
/// against both.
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
    get_calls: AtomicUsize,
    delete_calls: AtomicUsize,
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
            get_calls: AtomicUsize::new(0),
            delete_calls: AtomicUsize::new(0),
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

    fn get_volume(
        &self,
        org_id: OrgId,
        volume_id: PublicVolumeId,
    ) -> VolumeStoreFuture<'_, Option<StoredVolume>, VolumeUnavailable> {
        self.get_calls.fetch_add(1, Ordering::SeqCst);
        match &self.backend {
            Backend::InMemory(store) => store.get_volume(org_id, volume_id),
            Backend::Postgres(store) => store.get_volume(org_id, volume_id),
        }
    }

    fn delete_available_volume(
        &self,
        org_id: OrgId,
        volume_id: PublicVolumeId,
        owner_user_id: UserId,
    ) -> VolumeStoreFuture<'_, (), DeleteVolumeError> {
        self.delete_calls.fetch_add(1, Ordering::SeqCst);
        match &self.backend {
            Backend::InMemory(store) => {
                store.delete_available_volume(org_id, volume_id, owner_user_id)
            }
            Backend::Postgres(store) => {
                store.delete_available_volume(org_id, volume_id, owner_user_id)
            }
        }
    }
}

/// Declares each test twice: against the in-memory store and against the
/// Postgres store.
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
    create_volume_reads_the_sandbox_lifetime_as_the_field_left_out,
    create_volume_refuses_another_lifetime,
    create_volume_refuses_the_lifetime_in_another_case,
    create_volume_refuses_an_empty_lifetime,
    create_volume_refuses_a_null_lifetime,
    create_volume_refuses_a_number_as_the_lifetime,
    create_volume_refuses_an_object_as_the_lifetime,
    create_volume_refuses_the_lifetime_sent_twice,
    delete_volume_removes_the_volume_and_keeps_the_create_replay,
    delete_volume_hides_a_volume_from_every_caller_but_its_owner,
    delete_volume_lets_any_key_of_the_organization_delete_a_volume_with_no_owner,
    delete_volume_leaves_a_volume_that_has_another_user_than_the_one_passed,
);

async fn seed_key(
    db: &TestDb,
    org_id: OrgId,
    raw_key: &str,
    trusted_fed: bool,
) -> TestDbResult<UserId> {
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
    Ok(creator)
}

/// The volume flag on for the orgs of `enabled`, and every other flag off.
struct VolumeFlag(EnabledOrgs);

impl FeatureFlagProvider for VolumeFlag {
    fn state(&self) -> ProviderState {
        ProviderState::Ready
    }

    fn bool_value(&self, key: &str, subject: &str, _: &Attributes) -> Result<bool, Unresolved> {
        let targeted = match &self.0 {
            EnabledOrgs::None => false,
            EnabledOrgs::All => true,
            EnabledOrgs::Listed(orgs) => orgs.iter().any(|org| org.to_string() == subject),
        };
        Ok(key == SPACE_NATIVE_VOLUME_OPERATIONS_FLAG.key() && targeted)
    }

    fn integer_value(&self, _: &str, _: &str, _: &Attributes) -> Result<i64, Unresolved> {
        Err(Unresolved::NoAssignment)
    }

    fn float_value(&self, _: &str, _: &str, _: &Attributes) -> Result<f64, Unresolved> {
        Err(Unresolved::NoAssignment)
    }

    fn string_value(&self, _: &str, _: &str, _: &Attributes) -> Result<String, Unresolved> {
        Err(Unresolved::NoAssignment)
    }

    fn json_value(&self, _: &str, _: &str, _: &Attributes) -> Result<Value, Unresolved> {
        Err(Unresolved::NoAssignment)
    }
}

fn volume_flag_for(enabled: EnabledOrgs) -> FeatureFlagClient {
    FeatureFlagClient::from_provider(VolumeFlag(enabled))
}

/// With their flag off, or on for another org only, every volume route answers
/// as an unmounted one and reaches no store, also for an org that has the hidden
/// operations on by the env list and by their flag. With the flag on the same
/// requests are served.
#[tokio::test]
async fn volume_routes_are_refused_with_the_volume_flag_off() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let org = OrgId::from_uuid(SEED_ORG_ID);
    seed_key(&db, org, "owner", false).await?;
    let store = TestStore::new(StoreKind::InMemory, &db);
    let mut state = AppState::from_pool(db.pool.clone()).await?;
    state.native_hidden_operations = HiddenOperationsGate::all_orgs();
    state.volume_store = Some(store.clone());
    let id = PublicVolumeId::new();
    let app = |flags: FeatureFlagClient| {
        let mut state = state.clone();
        state.feature_flags = flags;
        crate::routes::public_api_router(state.clone()).with_state(state)
    };
    let off = app(FeatureFlagClient::fixed_bools([(
        SPACE_NATIVE_HIDDEN_OPERATIONS_FLAG.key(),
        true,
    )]));
    let other = OrgId::from_uuid(Uuid::from_u128(2));
    let on_elsewhere = app(volume_flag_for(EnabledOrgs::Listed(BTreeSet::from([
        other,
    ]))));
    let on = app(volume_flag_for(EnabledOrgs::All));
    for prefix in ["/v1", "/api/v1"] {
        let collection = format!("{prefix}/volumes");
        let item = format!("{collection}/{id}");
        for (method, path, idem, body, served_status) in [
            (
                Method::POST,
                &collection,
                Some(prefix),
                Some(r#"{"limit_mib":1}"#),
                StatusCode::CREATED,
            ),
            (Method::GET, &item, None, None, StatusCode::NOT_FOUND),
            (
                Method::DELETE,
                &item,
                Some(prefix),
                None,
                StatusCode::NOT_FOUND,
            ),
        ] {
            for closed in [&off, &on_elsewhere] {
                let (status, _, refused) =
                    send(closed, method.clone(), path, Some("owner"), idem, &[], body).await;
                assert_eq!(status, StatusCode::NOT_FOUND, "{method} {path}");
                assert_eq!(refused["message"], "route not found", "{method} {path}");
            }
            let (status, _, served) =
                send(&on, method.clone(), path, Some("owner"), idem, &[], body).await;
            assert_eq!(status, served_status, "{method} {path}: {served}");
            assert_ne!(served["message"], "route not found", "{method} {path}");
        }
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
    state.feature_flags = volume_flag_for(enabled);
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

/// The public API under `/v1` and `/api/v1`, on one of the two stores, with
/// owner assertions on.
async fn app_under_both_prefixes(
    db: &TestDb,
    kind: StoreKind,
) -> TestDbResult<(Arc<TestStore>, Router)> {
    let store = TestStore::new(kind, db);
    let mut state = AppState::from_pool(db.pool.clone()).await?;
    state.feature_flags = volume_flag_for(EnabledOrgs::All);
    state.volume_store = Some(store.clone());
    state.federated_identity = FederatedIdentityConfig {
        enabled: true,
        policy: FederatedIdentityPolicy::parse(Some("test-issuer"), None, Some(r#"["0"]"#))?,
    };
    let app = crate::routes::public_api_router(state.clone()).with_state(state);
    Ok((store, app))
}

/// GET and HEAD of a volume under `/v1`, then under `/api/v1`: the status and
/// the JSON body of each read, null for no body, and how many times each read
/// called the store.
async fn read_each_way(
    app: &Router,
    store: &TestStore,
    key: &str,
    headers: &[(&str, &str)],
    id: &str,
) -> (Vec<(StatusCode, Value)>, Vec<usize>) {
    let (mut reads, mut store_calls) = (Vec::new(), Vec::new());
    for prefix in ["/v1", "/api/v1"] {
        for method in [Method::GET, Method::HEAD] {
            let path = format!("{prefix}/volumes/{id}");
            let before = store.get_calls.load(Ordering::SeqCst);
            let (status, _, body) = send(app, method, &path, Some(key), None, headers, None).await;
            reads.push((status, body));
            store_calls.push(store.get_calls.load(Ordering::SeqCst) - before);
        }
    }
    (reads, store_calls)
}

/// What `read_each_way` returns for a volume that the caller may read.
fn shown_each_way(volume: &Value) -> Vec<(StatusCode, Value)> {
    let (get, head) = (
        (StatusCode::OK, volume.clone()),
        (StatusCode::OK, Value::Null),
    );
    vec![get.clone(), head.clone(), get, head]
}

const UPSTREAM_ORG_A: &str = "8a3f64c2-1f2b-4c4e-9a90-1f0d4f6f5a01";
const UPSTREAM_ORG_B: &str = "8a3f64c2-1f2b-4c4e-9a90-1f0d4f6f5a02";

/// The headers with which the key `asserting` names the subject `123` of an
/// upstream organization as the owner.
fn subject_of(upstream_org: &'static str) -> [(&'static str, &'static str); 3] {
    [
        (FEDERATED_ORG_ID_HEADER, upstream_org),
        (FEDERATED_USER_ID_HEADER, "123"),
        ("x-request-id", "req-volume-user"),
    ]
}

/// The subject `123` creates one volume in each of two upstream
/// organizations, A and B. Its first request in an upstream organization
/// makes that organization and the subject's user in it, so the two users
/// have one issuer and one subject and differ in the organization, in the id
/// and in the email, which holds the id. Returns the volume in A, as created,
/// and the id of the user in A and of the user in B.
async fn one_subject_in_two_organizations(
    db: &TestDb,
    app: &Router,
) -> TestDbResult<(Value, UserId, UserId)> {
    seed_key(db, OrgId::from_uuid(SEED_ORG_ID), "asserting", true).await?;
    let mut made = Vec::new();
    for upstream_org in [UPSTREAM_ORG_A, UPSTREAM_ORG_B] {
        let (status, _, volume) = post(
            app,
            Some("asserting"),
            "one-each",
            &subject_of(upstream_org),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "{upstream_org}");
        let found = organizations::federated_organization_user(
            &db.pool,
            "test-issuer",
            upstream_org,
            "123",
        )
        .await?
        .expect("the first request made the user");
        made.push((volume, found.org.id, found.user.id));
    }
    let ((volume, org_a, user_a), (_, org_b, user_b)) = (made.remove(0), made.remove(0));
    assert_ne!(org_a, org_b);
    assert_ne!(user_a, user_b);
    Ok((volume, user_a, user_b))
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
    seed_key(&db, effective.org.id, "local-in-fed", false).await?;
    let (s2r, _, v2r) = post(&app, Some("ka"), "fed-k", &fed_u2).await;
    assert_eq!(s2r, StatusCode::CREATED);
    assert_eq!(v2r, v2);

    let read = async |key: &str, headers: &[(&str, &str)], id: &str| {
        let path = format!("/v1/volumes/{id}");
        let mut headers = headers.to_vec();
        headers.push(("x-request-id", "req-volume-owner"));
        let before = store.get_calls.load(Ordering::SeqCst);
        let (status, _, bytes) =
            send_raw(&app, Method::GET, &path, Some(key), None, &headers, None).await;
        assert_eq!(store.get_calls.load(Ordering::SeqCst), before + 1);
        (status, bytes)
    };
    let id = v1["id"].as_str().unwrap();
    let (status, body) = read("ka", &fed_u1, id).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(serde_json::from_slice::<Value>(&body)?, v1);
    let missing = read("ka", &fed_u2, &PublicVolumeId::new().to_string()).await;
    assert_eq!(missing.0, StatusCode::NOT_FOUND);
    assert_eq!(read("ka", &fed_u2, id).await, missing);
    assert_eq!(read("local-in-fed", &[], id).await, missing);
    assert_eq!(read("kb", &[], id).await, missing);
    assert_eq!(
        read("ka", &fed_u1, ba["id"].as_str().unwrap()).await,
        missing
    );

    // Hold the effective org and creator attribution fixed: neither alone
    // suffices, even for a local row in a materialized organization.
    let named = |subject: &str| {
        VolumeOwner::FederatedIdentity(FederatedOwner {
            issuer: "test-issuer".parse().unwrap(),
            org_id: upstream_org.parse().unwrap(),
            subject_id: subject.parse().unwrap(),
        })
    };
    // This part changes the owner in the in-memory map, so it runs on the
    // in-memory store only.
    if let Backend::InMemory(memory) = &store.backend {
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
            // Only the stored subject differs: the row keeps its user, its
            // issuer and its upstream organization.
            named("456"),
        ] {
            memory
                .volumes
                .lock()
                .unwrap()
                .get_mut(&volume_key)
                .unwrap()
                .record
                .owner = owner;
            assert_eq!(read("ka", &fed_u1, id).await, missing);
        }
    }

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

#[tokio::test]
async fn volume_routes_reject_a_native_service_key_without_an_actor() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let org = OrgId::from_uuid(Uuid::from_u128(2));
    let key = "volume-service";
    let creator = seed_key(&db, org, key, false).await?;
    // Deleting the creator leaves the key valid but no user to act for.
    assert!(users::delete_user(&db.pool, creator).await?);
    assert!(
        users::list_organization_users(&db.pool, org)
            .await?
            .is_empty()
    );

    let store = TestStore::new(StoreKind::InMemory, &db);
    let mut state = AppState::from_pool(db.pool.clone()).await?;
    state.feature_flags = volume_flag_for(EnabledOrgs::All);
    state.volume_store = Some(store.clone());
    let app = crate::routes::public_api_router(state.clone()).with_state(state);
    let id = PublicVolumeId::new();
    for prefix in ["/v1", "/api/v1"] {
        let collection = format!("{prefix}/volumes");
        let resource = format!("{collection}/{id}");
        for (method, path, idem, body) in [
            (
                Method::POST,
                &collection,
                Some("create"),
                Some(r#"{"limit_mib":1}"#),
            ),
            (Method::GET, &resource, None, None),
            (Method::HEAD, &resource, None, None),
            (Method::DELETE, &resource, None, None),
        ] {
            let (status, _, bytes) =
                send_raw(&app, method.clone(), path, Some(key), idem, &[], body).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{method} {path}: {bytes:?}");
            if method != Method::HEAD {
                let error: Value = serde_json::from_slice(&bytes)?;
                assert_eq!(error["code"], "forbidden", "{method} {path}");
                assert_eq!(
                    error["message"],
                    "this operation requires an effective owner; a service credential cannot call it",
                    "{method} {path}"
                );
            }
            assert_eq!(
                store.create_calls.load(Ordering::SeqCst),
                0,
                "{method} {path}"
            );
            assert_eq!(store.get_calls.load(Ordering::SeqCst), 0, "{method} {path}");
            assert_eq!(
                store.delete_calls.load(Ordering::SeqCst),
                0,
                "{method} {path}"
            );
        }
    }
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
                "expected `limit_mib` or `lifetime` at line 1 column 30"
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

/// What a create of 51200 MiB stored as its request fingerprint before the
/// request had a `lifetime` field: the SHA-256 of `{"limit_mib":51200}`.
const FINGERPRINT_OF_51200_MIB: &str =
    "db3db5a7e2965ad5a9718cc66dc8b998fe8f96a313ab1e99c345c89a68ef384e";

/// `lifetime` set to `sandbox` is the field left out: the same volume and,
/// under one key, the same request in either order.
async fn create_volume_reads_the_sandbox_lifetime_as_the_field_left_out(
    kind: StoreKind,
) -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let org_id = OrgId::from_uuid(SEED_ORG_ID);
    let key = "vol-lifetime";
    seed_key(&db, org_id, key, false).await?;
    let store = TestStore::new(kind, &db);
    let app = build_app(&db, EnabledOrgs::All, Some(store.clone()), false).await?;
    let create = |idem: &'static str, body: &'static str| {
        send(
            &app,
            Method::POST,
            "/v1/volumes",
            Some(key),
            Some(idem),
            &[],
            Some(body),
        )
    };

    let without = r#"{"limit_mib":51200}"#;
    let with = r#"{"limit_mib":51200,"lifetime":"sandbox"}"#;
    let mut volumes = Vec::new();
    for (idem, first, retry) in [
        ("k-without-first", without, with),
        ("k-with-first", with, without),
    ] {
        let (status, _, created) = create(idem, first).await;
        assert_eq!(status, StatusCode::CREATED, "{first}");
        let (status, _, replayed) = create(idem, retry).await;
        assert_eq!(status, StatusCode::CREATED, "{retry} after {first}");
        assert_eq!(replayed, created);
        let stored = store.find(org_id, idem).await;
        assert_eq!(stored.fingerprint, FINGERPRINT_OF_51200_MIB, "{first}");
        assert_eq!(created["id"], stored.record.id.to_string());
        volumes.push(created);
    }
    assert_eq!(store.len().await, 2);

    // Apart from what names one volume, the two answers are one answer.
    for volume in &mut volumes {
        assert_eq!(volume["lifetime"], "sandbox");
        volume["id"].take();
        volume["created_at"].take();
    }
    assert_eq!(volumes[0], volumes[1]);

    // The field does not hide a change of the size under the same key.
    let other_size = r#"{"limit_mib":1024,"lifetime":"sandbox"}"#;
    let (status, _, err) = create("k-with-first", other_size).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(err["code"], "idempotency_conflict");
    assert_eq!(store.len().await, 2);
    Ok(())
}

/// A create whose `lifetime` is not the string `sandbox` once is refused for
/// `reason` before the store is called, and stores nothing.
async fn refused_lifetime(kind: StoreKind, lifetime: &str, reason: &str) -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let key = "vol-lifetime-refused";
    seed_key(&db, OrgId::from_uuid(SEED_ORG_ID), key, false).await?;
    let store = TestStore::new(kind, &db);
    let app = build_app(&db, EnabledOrgs::All, Some(store.clone()), false).await?;

    let body = format!(r#"{{"limit_mib":51200,{lifetime}}}"#);
    let idem = Some("k-refused");
    let (status, _, err) = send(
        &app,
        Method::POST,
        "/v1/volumes",
        Some(key),
        idem,
        &[],
        Some(&body),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(err["code"], "invalid_request", "{body}");
    assert_eq!(err["message"], format!("invalid request body: {reason}"));
    assert_eq!(store.create_calls.load(Ordering::SeqCst), 0);
    assert_eq!(store.len().await, 0);
    Ok(())
}

async fn create_volume_refuses_another_lifetime(kind: StoreKind) -> TestDbResult<()> {
    let reason = "lifetime: unknown variant, expected `sandbox` at line 1 column 42";
    refused_lifetime(kind, r#""lifetime":"persistent""#, reason).await
}

async fn create_volume_refuses_the_lifetime_in_another_case(kind: StoreKind) -> TestDbResult<()> {
    let reason = "lifetime: unknown variant, expected `sandbox` at line 1 column 39";
    refused_lifetime(kind, r#""lifetime":"Sandbox""#, reason).await
}

async fn create_volume_refuses_an_empty_lifetime(kind: StoreKind) -> TestDbResult<()> {
    let reason = "lifetime: unknown variant, expected `sandbox` at line 1 column 32";
    refused_lifetime(kind, r#""lifetime":"""#, reason).await
}

async fn create_volume_refuses_a_null_lifetime(kind: StoreKind) -> TestDbResult<()> {
    let reason = "lifetime: invalid type: null, expected the string `sandbox` at line 1 column 34";
    refused_lifetime(kind, r#""lifetime":null"#, reason).await
}

async fn create_volume_refuses_a_number_as_the_lifetime(kind: StoreKind) -> TestDbResult<()> {
    let reason =
        "lifetime: invalid type: integer `1`, expected the string `sandbox` at line 1 column 31";
    refused_lifetime(kind, r#""lifetime":1"#, reason).await
}

async fn create_volume_refuses_an_object_as_the_lifetime(kind: StoreKind) -> TestDbResult<()> {
    let reason = "lifetime: invalid type: map, expected the string `sandbox` at line 1 column 30";
    refused_lifetime(kind, r#""lifetime":{}"#, reason).await
}

async fn create_volume_refuses_the_lifetime_sent_twice(kind: StoreKind) -> TestDbResult<()> {
    let reason = "duplicate field `lifetime` at line 1 column 50";
    refused_lifetime(kind, r#""lifetime":"sandbox","lifetime":"sandbox""#, reason).await
}

/// The public description of the create offers the field with its one value
/// and does not ask for it.
#[test]
fn create_volume_description_offers_the_one_lifetime() {
    let spec = pplx_space_public_api_http::public_docs::public_openapi_value();
    let schema =
        &spec["paths"]["/volumes"]["post"]["requestBody"]["content"]["application/json"]["schema"];
    assert_eq!(schema["properties"]["lifetime"]["const"], "sandbox");
    assert_eq!(schema["required"], json!(["limit_mib"]));
}

/// The handler shows the volume that the store returns, in each mount state,
/// and has no expiry rule of its own. The store here is a stand-in: at 31
/// days it returns a row that the real store would not. The real store hides
/// a volume from 720 hours, so no caller reads an expired one:
/// `postgres::an_http_read_hides_a_volume_from_720_hours_by_the_database_clock`
/// here, and `every_verb_expires_a_volume_at_exactly_720_hours` in
/// `pplx-space-volume-store`.
#[tokio::test]
async fn get_volume_exposes_mount_state_and_shows_a_stored_volume_at_any_age() -> TestDbResult<()> {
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
        assert_eq!(
            spec["paths"][route][method]["responses"]["403"]["description"],
            "Owner assertion rejected",
            "{method} {route}"
        );
    }

    // Two attachments, each with its own operation, and a latest operation
    // that is neither of them. The response lists them in the store's order.
    let operation = OperationId::new();
    let (data, cache) = (PublicSandboxId::new(), PublicSandboxId::new());
    let (data_operation, cache_operation) = (OperationId::new(), OperationId::new());
    let attachments = vec![
        VolumeAttachment {
            sandbox_id: data,
            path: "/data".to_owned(),
            subpath: None,
            access: VolumeAccess::Write,
            operation_id: data_operation,
        },
        VolumeAttachment {
            sandbox_id: cache,
            path: "/cache".to_owned(),
            subpath: Some("builds".to_owned()),
            access: VolumeAccess::Write,
            operation_id: cache_operation,
        },
    ];
    for age in [29, 31] {
        let created_at = OffsetDateTime::now_utc() - time::Duration::days(age);
        let mut expected = created.clone();
        expected["created_at"] = json!(created_at.format(&Rfc3339)?);
        store
            .volumes
            .lock()
            .unwrap()
            .get_mut(&(org_id, id))
            .unwrap()
            .record
            .created_at = created_at;
        expected["latest_operation_id"] = json!(operation);
        expected["attachments"] = json!([
            { "sandbox_id": data, "path": "/data", "subpath": null, "access": "write", "operation_id": data_operation },
            { "sandbox_id": cache, "path": "/cache", "subpath": "builds", "access": "write", "operation_id": cache_operation },
        ]);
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
                    attachments: attachments.clone(),
                    failure_reason: VolumeFailureReason::MountFailed,
                },
                "failed_bound",
                json!("mount_failed"),
            ),
        ] {
            // A bound volume reads the same at both ages.
            {
                let mut volumes = store.volumes.lock().unwrap();
                let volume = volumes.get_mut(&(org_id, id)).unwrap();
                volume.state = state;
            }
            expected["state"] = json!(name);
            expected["failure_reason"] = failure;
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
        }
        // Available again after cleanup, the volume keeps its last operation.
        // This store returns the row at both ages, so the handler shows it.
        let (status, _, actual) = read().await;
        let mut cleaned = created.clone();
        cleaned["created_at"] = expected["created_at"].clone();
        cleaned["latest_operation_id"] = json!(operation);
        assert_eq!(status, StatusCode::OK, "{age} days");
        assert_eq!(actual, cleaned);
        assert_eq!(
            store.volumes.lock().unwrap()[&(org_id, id)]
                .record
                .created_at,
            created_at
        );
    }
    Ok(())
}

#[tokio::test]
async fn get_volume_rejects_an_untrusted_owner_assertion_before_the_store() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let key = "vol-untrusted";
    seed_key(&db, OrgId::from_uuid(SEED_ORG_ID), key, false).await?;
    let store = Arc::new(InMemoryVolumeStore::default());
    let app = build_app(&db, EnabledOrgs::All, Some(store.clone()), true).await?;
    let (status, _, created) = post(&app, Some(key), "create-for-refusal", &[]).await;
    assert_eq!(status, StatusCode::CREATED);
    let path = format!("/v1/volumes/{}", created["id"].as_str().unwrap());
    let asserted = [
        (
            FEDERATED_ORG_ID_HEADER,
            "8a3f64c2-1f2b-4c4e-9a90-1f0d4f6f5a01",
        ),
        (FEDERATED_USER_ID_HEADER, "123"),
    ];
    // The same key reads its own volume when it asserts no owner, so the
    // refusal below is for the assertion and not for the key or the volume.
    let before = store.get_calls.load(Ordering::SeqCst);
    let (status, _, body) = send(&app, Method::GET, &path, Some(key), None, &[], None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, created);
    assert_eq!(store.get_calls.load(Ordering::SeqCst), before + 1);

    let before = store.get_calls.load(Ordering::SeqCst);
    let (status, _, error) = send(&app, Method::GET, &path, Some(key), None, &asserted, None).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(error["code"], "forbidden");
    assert_eq!(error["message"], "this credential may not assert an owner");
    assert_eq!(store.get_calls.load(Ordering::SeqCst), before);
    Ok(())
}

#[tokio::test]
async fn unsupported_volume_methods_reject_before_owner_lookup() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let org = OrgId::from_uuid(SEED_ORG_ID);
    seed_key(&db, org, "owner", false).await?;
    let store = Arc::new(InMemoryVolumeStore::default());
    // Keep the item GET-only even when another method shares its path.
    let mut state = AppState::from_pool(db.pool.clone()).await?;
    state.feature_flags = volume_flag_for(EnabledOrgs::All);
    state.volume_store = Some(store.clone());
    let mut mounts = crate::routes::public::mounted_operations();
    mounts
        .retain(|(operation, _)| matches!(*operation, native::CREATE_VOLUME | native::GET_VOLUME));
    let routes = crate::routes::public::native_router(state.clone(), mounts);
    let app = Router::new().nest("/v1", routes).with_state(state);
    let (status, _, created) = post(&app, Some("owner"), "method-check", &[]).await;
    assert_eq!(status, StatusCode::CREATED);
    let path = format!("/v1/volumes/{}", created["id"].as_str().unwrap());
    let missing = format!("/v1/volumes/{}", PublicVolumeId::new());
    let mut results = Vec::new();
    for (method, target, fail) in [
        (Method::PUT, &path, false),
        (Method::DELETE, &missing, false),
        (Method::PATCH, &path, true),
    ] {
        let before = store.get_calls.load(Ordering::SeqCst);
        store.fail_next.store(usize::from(fail), Ordering::SeqCst);
        let (status, headers, _) =
            send_raw(&app, method, target, Some("owner"), None, &[], None).await;
        results.push((
            status,
            headers.get(header::ALLOW).cloned(),
            store.get_calls.load(Ordering::SeqCst) - before,
        ));
    }
    assert_eq!(
        results,
        vec![
            (
                StatusCode::METHOD_NOT_ALLOWED,
                Some(header::HeaderValue::from_static("GET,HEAD")),
                0
            );
            3
        ]
    );
    Ok(())
}

#[tokio::test]
async fn get_volume_hides_foreign_and_missing_resources_and_unmounted_routes() -> TestDbResult<()> {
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
    let (status, _, _) = send(&app, Method::GET, &path, None, None, &rid, None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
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
    let (status, _, foreign) =
        send(&app, Method::GET, &path, Some("other"), None, &rid, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(foreign, missing);
    for (bearer, expected) in [("owner", StatusCode::OK), ("other", StatusCode::NOT_FOUND)] {
        let before = store.get_calls.load(Ordering::SeqCst);
        let (status, _, body) =
            send_raw(&app, Method::HEAD, &path, Some(bearer), None, &rid, None).await;
        assert_eq!(status, expected);
        assert!(body.is_empty());
        assert_eq!(store.get_calls.load(Ordering::SeqCst), before + 1);
    }
    for invalid in [
        "invalid".to_owned(),
        OperationId::new().to_string(),
        PublicSandboxId::new().to_string(),
        "vol_xyz".to_owned(),
    ] {
        let path = format!("/v1/volumes/{invalid}");
        let (status, _, error) =
            send(&app, Method::GET, &path, Some("owner"), None, &rid, None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{invalid}");
        assert_eq!(error["code"], "invalid_request");
        assert_eq!(error["message"], "invalid volume id");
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
    let before = store.get_calls.load(Ordering::SeqCst);
    for method in [Method::GET, Method::HEAD, Method::DELETE, Method::PUT] {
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
    assert_eq!(store.get_calls.load(Ordering::SeqCst), before);
    Ok(())
}

/// The handler checks the row that the store hands it: under the caller's
/// key, a row of another organization and a row of another id each read as
/// the 404 of an unknown id. Each case changes one field of the created row.
#[tokio::test]
async fn get_volume_hides_a_row_of_another_organization_or_another_id_that_the_store_returns()
-> TestDbResult<()> {
    let db = pg_test_db().await?;
    let org = OrgId::from_uuid(SEED_ORG_ID);
    seed_key(&db, org, "owner", false).await?;
    let store = Arc::new(InMemoryVolumeStore::default());
    let app = build_app(&db, EnabledOrgs::All, Some(store.clone()), false).await?;
    let (status, _, created) = post(&app, Some("owner"), "private", &[]).await;
    assert_eq!(status, StatusCode::CREATED);
    let id: PublicVolumeId = created["id"].as_str().unwrap().parse().unwrap();
    let rid = [("x-request-id", "req-volume-row")];
    let read = async |id: PublicVolumeId| {
        let path = format!("/v1/volumes/{id}");
        let (status, _, body) =
            send(&app, Method::GET, &path, Some("owner"), None, &rid, None).await;
        (status, body)
    };
    let missing = read(PublicVolumeId::new()).await;
    assert_eq!(missing.0, StatusCode::NOT_FOUND);
    let stored = store.volumes.lock().unwrap()[&(org, id)].clone();
    let (mut foreign, mut renamed) = (stored.clone(), stored.clone());
    foreign.record.org_id = OrgId::from_uuid(Uuid::from_u128(2));
    renamed.record.id = PublicVolumeId::new();
    for (changed, row, expected) in [
        ("nothing", stored, (StatusCode::OK, created)),
        ("org_id", foreign, missing.clone()),
        ("id", renamed, missing),
    ] {
        store.volumes.lock().unwrap().insert((org, id), row);
        assert_eq!(read(id).await, expected, "{changed}");
    }
    Ok(())
}

/// The in-memory store reads a volume with the user of its create, as the
/// Postgres store reads one with the user of its row. A read with an asserted
/// owner compares that user with the caller, on both stores.
#[tokio::test]
async fn the_in_memory_store_reads_a_volume_with_the_user_id_of_its_create() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let org = OrgId::from_uuid(SEED_ORG_ID);
    let creator = seed_key(&db, org, "owner", false).await?;
    let store = Arc::new(InMemoryVolumeStore::default());
    let app = build_app(&db, EnabledOrgs::All, Some(store.clone()), false).await?;
    let (status, _, created) = post(&app, Some("owner"), "keeps-user", &[]).await;
    assert_eq!(status, StatusCode::CREATED);
    let id: PublicVolumeId = created["id"].as_str().unwrap().parse().unwrap();
    let read = store.get_volume(org, id).await.expect("read");
    assert_eq!(read.expect("stored").owner_user_id, creator);
    Ok(())
}

/// The handler checks the user of the row that the store hands it. Under an
/// asserted owner, a row whose owner has the caller's issuer, upstream
/// organization and subject and whose user is another user reads as the 404
/// of an unknown id, on GET and HEAD under both prefixes, with one store call
/// for each read. The case changes one field of the created row: its user,
/// to the user of the same subject in another organization.
#[tokio::test]
async fn a_read_with_an_asserted_owner_hides_a_row_of_another_user_that_the_store_returns()
-> TestDbResult<()> {
    let db = pg_test_db().await?;
    let (store, app) = app_under_both_prefixes(&db, StoreKind::InMemory).await?;
    let Backend::InMemory(rows) = &store.backend else {
        panic!("the in-memory store");
    };
    let (volume, user_a, user_b) = one_subject_in_two_organizations(&db, &app).await?;
    let caller = subject_of(UPSTREAM_ORG_A);
    let id = volume["id"].as_str().unwrap();
    let unknown = PublicVolumeId::new().to_string();
    let (missing, _) = read_each_way(&app, &store, "asserting", &caller, &unknown).await;
    for (status, _) in &missing {
        assert_eq!(*status, StatusCode::NOT_FOUND);
    }
    let (read, _) = read_each_way(&app, &store, "asserting", &caller, id).await;
    assert_eq!(read, shown_each_way(&volume));

    {
        let mut rows = rows.volumes.lock().unwrap();
        let row = rows
            .values_mut()
            .find(|row| row.record.id.to_string() == id)
            .expect("the created row");
        assert_eq!(row.owner_user_id, user_a);
        row.owner_user_id = user_b;
        let VolumeOwner::FederatedIdentity(owner) = &row.record.owner else {
            panic!("a federated owner");
        };
        assert_eq!(
            [
                owner.issuer.as_str(),
                owner.org_id.as_str(),
                owner.subject_id.as_str()
            ],
            ["test-issuer", UPSTREAM_ORG_A, "123"]
        );
    }
    let (read, store_calls) = read_each_way(&app, &store, "asserting", &caller, id).await;
    assert_eq!(read, missing);
    assert_eq!(store_calls, [1; 4]);
    Ok(())
}

/// A delete removes the volume and nothing else. The volume is then the 404
/// of an unknown id for a read and for a second delete, which ends at the
/// owner check and does not reach the store's delete. The record of the
/// create stays: a retry with the same key replays the first 201 and makes
/// no volume, so the id it returns still reads 404.
async fn delete_volume_removes_the_volume_and_keeps_the_create_replay(
    kind: StoreKind,
) -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let key = "vol-delete";
    seed_key(&db, OrgId::from_uuid(SEED_ORG_ID), key, false).await?;
    let store = TestStore::new(kind, &db);
    let app = build_app(&db, EnabledOrgs::All, Some(store.clone()), false).await?;
    let (status, _, created) = post(&app, Some(key), "create-1", &[]).await;
    assert_eq!(status, StatusCode::CREATED);
    let (status, _, kept) = post(&app, Some(key), "create-2", &[]).await;
    assert_eq!(status, StatusCode::CREATED);
    let path = format!("/v1/volumes/{}", created["id"].as_str().unwrap());
    let kept_path = format!("/v1/volumes/{}", kept["id"].as_str().unwrap());
    let unknown_path = format!("/v1/volumes/{}", PublicVolumeId::new());
    let rid = [("x-request-id", "req-volume-delete")];
    let call = async |method: Method, path: &str| {
        let (status, _, body) = send(&app, method, path, Some(key), None, &rid, None).await;
        (status, body)
    };
    let missing = call(Method::GET, &unknown_path).await;
    assert_eq!(missing.0, StatusCode::NOT_FOUND);
    assert_eq!(missing.1["message"], "Resource not found.");
    assert_eq!(call(Method::DELETE, &unknown_path).await, missing);
    assert_eq!(store.delete_calls.load(Ordering::SeqCst), 0);

    assert_eq!(
        call(Method::DELETE, &path).await,
        (StatusCode::NO_CONTENT, Value::Null)
    );
    assert_eq!(store.delete_calls.load(Ordering::SeqCst), 1);
    for method in [Method::GET, Method::DELETE] {
        assert_eq!(call(method.clone(), &path).await, missing, "{method}");
    }
    assert_eq!(store.delete_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        call(Method::GET, &kept_path).await,
        (StatusCode::OK, kept.clone())
    );

    let (status, _, replay) = post(&app, Some(key), "create-1", &[]).await;
    assert_eq!((status, &replay), (StatusCode::CREATED, &created));
    assert_eq!(call(Method::GET, &path).await, missing);
    assert_eq!(
        call(Method::GET, &kept_path).await,
        (StatusCode::OK, kept.clone())
    );
    Ok(())
}

/// A delete has the owner rule of a read. Another subject of the same
/// upstream organization, a local user of the organization that holds the
/// volume, a key of another organization, and the same key with no asserted
/// owner each get the 404 of an unknown id, and so does the owner for a
/// volume of someone else. None of them reaches the store's delete. The
/// owner then deletes the volume, and the volumes of the others stay.
async fn delete_volume_hides_a_volume_from_every_caller_but_its_owner(
    kind: StoreKind,
) -> TestDbResult<()> {
    let db = pg_test_db().await?;
    seed_key(&db, OrgId::from_uuid(SEED_ORG_ID), "ka", true).await?;
    seed_key(&db, OrgId::from_uuid(Uuid::from_u128(2)), "kb", false).await?;
    let store = TestStore::new(kind, &db);
    let app = build_app(&db, EnabledOrgs::All, Some(store.clone()), true).await?;
    let upstream_org = "8a3f64c2-1f2b-4c4e-9a90-1f0d4f6f5a01";
    let fed_u1 = [
        (FEDERATED_ORG_ID_HEADER, upstream_org),
        (FEDERATED_USER_ID_HEADER, "123"),
    ];
    let fed_u2 = [
        (FEDERATED_ORG_ID_HEADER, upstream_org),
        (FEDERATED_USER_ID_HEADER, "456"),
    ];
    let local: [(&str, &str); 0] = [];
    let (status, _, of_u1) = post(&app, Some("ka"), "fed-k", &fed_u1).await;
    assert_eq!(status, StatusCode::CREATED);
    let (status, _, of_u2) = post(&app, Some("ka"), "fed-k", &fed_u2).await;
    assert_eq!(status, StatusCode::CREATED);
    let (status, _, of_local) = post(&app, Some("ka"), "local-k", &local).await;
    assert_eq!(status, StatusCode::CREATED);
    let effective =
        organizations::federated_organization_user(&db.pool, "test-issuer", upstream_org, "123")
            .await?
            .expect("federated subject was materialized");
    seed_key(&db, effective.org.id, "local-in-fed", false).await?;

    let request = async |method: Method, key: &str, headers: &[(&str, &str)], id: &str| {
        let path = format!("/v1/volumes/{id}");
        let mut headers = headers.to_vec();
        headers.push(("x-request-id", "req-volume-owner"));
        let (status, _, bytes) =
            send_raw(&app, method, &path, Some(key), None, &headers, None).await;
        (status, bytes)
    };
    let id = of_u1["id"].as_str().unwrap();
    let unknown = PublicVolumeId::new().to_string();
    let missing = request(Method::DELETE, "ka", &fed_u1, &unknown).await;
    assert_eq!(missing.0, StatusCode::NOT_FOUND);
    for (key, headers, id) in [
        ("ka", &fed_u2[..], id),
        ("local-in-fed", &local[..], id),
        ("kb", &local[..], id),
        ("ka", &local[..], id),
        ("ka", &fed_u1[..], of_u2["id"].as_str().unwrap()),
        ("ka", &fed_u1[..], of_local["id"].as_str().unwrap()),
    ] {
        assert_eq!(
            request(Method::DELETE, key, headers, id).await,
            missing,
            "{key} {headers:?} {id}"
        );
    }
    assert_eq!(store.delete_calls.load(Ordering::SeqCst), 0);

    let (status, body) = request(Method::GET, "ka", &fed_u1, id).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(serde_json::from_slice::<Value>(&body)?, of_u1);
    let (status, _) = request(Method::DELETE, "ka", &fed_u1, id).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert_eq!(store.delete_calls.load(Ordering::SeqCst), 1);
    for method in [Method::GET, Method::DELETE] {
        assert_eq!(request(method, "ka", &fed_u1, id).await, missing);
    }
    assert_eq!(store.delete_calls.load(Ordering::SeqCst), 1);
    for (headers, volume) in [(&fed_u2[..], &of_u2), (&local[..], &of_local)] {
        let (status, body) =
            request(Method::GET, "ka", headers, volume["id"].as_str().unwrap()).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(&serde_json::from_slice::<Value>(&body)?, volume);
    }
    Ok(())
}

/// A volume that was made with no asserted owner has no owner, and the
/// owner rule holds only for a volume with an owner. Any key of the
/// organization that asserts no owner may delete a volume with no owner:
/// here a second key of the organization does. A key of another
/// organization, and the key that made the volume when it asserts an
/// owner, each get the 404 of an unknown id and do not reach the store's
/// delete, and the volume stays.
///
/// A request that asserts an owner acts in the organization of that owner,
/// so the second of these is refused as a request of another organization.
/// The owner check itself refuses a caller that asserts an owner for a
/// volume with no owner in the caller's own organization. The create route
/// makes no such volume: it refuses a caller of that organization that
/// asserts no owner. So the store makes one here, for a local user of the
/// organization.
async fn delete_volume_lets_any_key_of_the_organization_delete_a_volume_with_no_owner(
    kind: StoreKind,
) -> TestDbResult<()> {
    let db = pg_test_db().await?;
    seed_key(&db, OrgId::from_uuid(SEED_ORG_ID), "ka", true).await?;
    seed_key(&db, OrgId::from_uuid(SEED_ORG_ID), "ka2", false).await?;
    seed_key(&db, OrgId::from_uuid(Uuid::from_u128(2)), "kb", false).await?;
    let store = TestStore::new(kind, &db);
    let app = build_app(&db, EnabledOrgs::All, Some(store.clone()), true).await?;
    let fed_u1 = [
        (FEDERATED_ORG_ID_HEADER, UPSTREAM_ORG_A),
        (FEDERATED_USER_ID_HEADER, "123"),
    ];
    let local: [(&str, &str); 0] = [];
    let (status, _, created) = post(&app, Some("ka"), "local-k", &local).await;
    assert_eq!(status, StatusCode::CREATED);
    let id = created["id"].as_str().unwrap();
    // A volume with no owner in the organization of the asserted owner: the
    // input of a create with that owner, under another key, for a local
    // user of that organization and with no owner.
    let (status, _, _) = post(&app, Some("ka"), "fed-k", &fed_u1).await;
    assert_eq!(status, StatusCode::CREATED);
    let mut input = store
        .inputs
        .lock()
        .expect("lock")
        .last()
        .expect("the create with the owner")
        .clone();
    assert_ne!(input.org_id, OrgId::from_uuid(SEED_ORG_ID));
    assert_ne!(input.owner, VolumeOwner::Local);
    input.owner_user_id = seed_key(&db, input.org_id, "local-in-fed", false).await?;
    input.owner = VolumeOwner::Local;
    input.created_by = None;
    input.idempotency_key = IdempotencyKey::parse("no-owner-k").expect("key");
    let in_fed = store.create_volume(input).await.expect("created");
    assert_eq!(in_fed.owner, VolumeOwner::Local);
    let in_fed = in_fed.id.to_string();

    let request = async |method: Method, key: &str, headers: &[(&str, &str)], id: &str| {
        let path = format!("/v1/volumes/{id}");
        let mut headers = headers.to_vec();
        headers.push(("x-request-id", "req-volume-no-owner"));
        let (status, _, bytes) =
            send_raw(&app, method, &path, Some(key), None, &headers, None).await;
        (status, bytes)
    };
    let unknown = PublicVolumeId::new().to_string();
    let missing = request(Method::DELETE, "ka2", &local, &unknown).await;
    assert_eq!(missing.0, StatusCode::NOT_FOUND);
    let error: Value = serde_json::from_slice(&missing.1)?;
    assert_eq!(error["message"], "Resource not found.");
    for (key, headers, id) in [
        ("kb", &local[..], id),
        ("ka", &fed_u1[..], id),
        ("ka", &fed_u1[..], in_fed.as_str()),
    ] {
        assert_eq!(
            request(Method::DELETE, key, headers, id).await,
            missing,
            "{key} {headers:?} {id}"
        );
    }
    assert_eq!(store.delete_calls.load(Ordering::SeqCst), 0);
    let (status, body) = request(Method::GET, "ka", &local, id).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(serde_json::from_slice::<Value>(&body)?, created);
    let (status, body) = request(Method::GET, "local-in-fed", &local, &in_fed).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(serde_json::from_slice::<Value>(&body)?["id"], in_fed);

    let (status, _) = request(Method::DELETE, "ka2", &local, id).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert_eq!(store.delete_calls.load(Ordering::SeqCst), 1);
    assert_eq!(request(Method::GET, "ka", &local, id).await, missing);
    assert_eq!(store.delete_calls.load(Ordering::SeqCst), 1);
    Ok(())
}

/// A store deletes a volume only for the user that the volume has. The
/// handler passes the user of the volume that it read. With another user, as
/// when the volume got one after that read, the store answers `NotFound` and
/// the volume stays as it was. With the user of the volume, the store
/// deletes it. The handler never passes another user than the one it read,
/// so the test calls the store. A row that gets another user between the
/// read and the delete of one request needs Postgres:
/// `postgres::an_http_delete_that_waits_while_the_row_gets_another_user_is_404_and_leaves_the_row`.
async fn delete_volume_leaves_a_volume_that_has_another_user_than_the_one_passed(
    kind: StoreKind,
) -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let org_id = OrgId::from_uuid(SEED_ORG_ID);
    let user = seed_key(&db, org_id, "vol-user", false).await?;
    let other = seed_key(&db, org_id, "vol-other", false).await?;
    assert_ne!(user, other);
    let store = TestStore::new(kind, &db);
    let app = build_app(&db, EnabledOrgs::All, Some(store.clone()), false).await?;
    let (status, _, created) = post(&app, Some("vol-user"), "create-for-user", &[]).await;
    assert_eq!(status, StatusCode::CREATED);
    let id: PublicVolumeId = created["id"].as_str().unwrap().parse().unwrap();
    let before = store.get_volume(org_id, id).await?;
    assert_eq!(
        before.as_ref().map(|volume| volume.owner_user_id),
        Some(user)
    );

    let refused = store.delete_available_volume(org_id, id, other).await;
    assert!(
        matches!(refused, Err(DeleteVolumeError::NotFound)),
        "{refused:?}"
    );
    assert_eq!(store.get_volume(org_id, id).await?, before);

    let deleted = store.delete_available_volume(org_id, id, user).await;
    assert!(matches!(deleted, Ok(())), "{deleted:?}");
    assert_eq!(store.get_volume(org_id, id).await?, None);
    Ok(())
}

/// A volume that is attaching, attached or failed while bound answers 409
/// with the reason `volume_in_use` and stays as it was. For another user
/// than the volume's, the store answers `NotFound` for it, not `InUse`.
/// Available again, it is deleted. Here the in-memory store holds the three
/// states of the API. On the Postgres store, where a row is available or
/// not: `postgres::an_http_delete_of_a_row_that_is_not_available_is_409_and_leaves_the_row`.
#[tokio::test]
async fn delete_volume_refuses_a_bound_volume_and_deletes_it_once_available() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let org_id = OrgId::from_uuid(SEED_ORG_ID);
    let key = "vol-bound";
    seed_key(&db, org_id, key, false).await?;
    let store = Arc::new(InMemoryVolumeStore::default());
    let app = build_app(&db, EnabledOrgs::All, Some(store.clone()), false).await?;
    let (status, _, created) = post(&app, Some(key), "create-for-bind", &[]).await;
    assert_eq!(status, StatusCode::CREATED);
    let id: PublicVolumeId = created["id"].as_str().unwrap().parse().unwrap();
    let path = format!("/v1/volumes/{id}");
    let delete = || send(&app, Method::DELETE, &path, Some(key), None, &[], None);
    let operation = OperationId::new();
    let attachments = vec![VolumeAttachment {
        sandbox_id: PublicSandboxId::new(),
        path: "/data".to_owned(),
        subpath: None,
        access: VolumeAccess::Write,
        operation_id: OperationId::new(),
    }];
    for state in [
        VolumeState::Attaching {
            latest_operation_id: operation,
            attachments: attachments.clone(),
        },
        VolumeState::Attached {
            latest_operation_id: operation,
            attachments: attachments.clone(),
        },
        VolumeState::FailedBound {
            latest_operation_id: operation,
            attachments: attachments.clone(),
            failure_reason: VolumeFailureReason::MountFailed,
        },
    ] {
        let bound = {
            let mut volumes = store.volumes.lock().unwrap();
            let volume = volumes.get_mut(&(org_id, id)).unwrap();
            volume.state = state;
            volume.clone()
        };
        let other = store
            .delete_available_volume(org_id, id, UserId::new())
            .await;
        assert!(
            matches!(other, Err(DeleteVolumeError::NotFound)),
            "{other:?}"
        );
        let calls = store.delete_calls.load(Ordering::SeqCst);
        let (status, _, error) = delete().await;
        assert_eq!(status, StatusCode::CONFLICT, "{:?}", bound.state);
        assert_eq!(error["code"], "conflict");
        assert_eq!(error["message"], "Volume is already reserved or attached.");
        assert_eq!(error["retryable"], false);
        assert_eq!(
            error["details"],
            json!([{"key": "reason", "value": "volume_in_use"}])
        );
        assert_eq!(store.delete_calls.load(Ordering::SeqCst), calls + 1);
        assert_eq!(
            store.volumes.lock().unwrap().get(&(org_id, id)),
            Some(&bound)
        );
    }

    {
        let mut volumes = store.volumes.lock().unwrap();
        volumes.get_mut(&(org_id, id)).unwrap().state = VolumeState::Available {
            latest_operation_id: Some(operation),
        };
    }
    let (status, _, body) = delete().await;
    assert_eq!((status, body), (StatusCode::NO_CONTENT, Value::Null));
    assert!(store.volumes.lock().unwrap().is_empty());
    Ok(())
}

/// What the handler answers when the store's delete does not delete, after
/// the owner check passed. The in-memory store shows the three cases on
/// request. The loser of two deletes: the volume went away between the read
/// and the delete, and the answer is the 404 of an unknown id. A storage
/// failure of the delete, and one of the read before it, are 503 and keep the
/// volume. The same race between two real requests needs Postgres:
/// `postgres::two_http_deletes_racing_on_one_volume_delete_it_once`.
#[tokio::test]
async fn delete_volume_answers_404_to_the_loser_of_a_race_and_503_to_a_storage_failure()
-> TestDbResult<()> {
    let db = pg_test_db().await?;
    let org_id = OrgId::from_uuid(SEED_ORG_ID);
    let key = "vol-outcome";
    seed_key(&db, org_id, key, false).await?;
    let store = Arc::new(InMemoryVolumeStore::default());
    let app = build_app(&db, EnabledOrgs::All, Some(store.clone()), false).await?;
    let (status, _, created) = post(&app, Some(key), "create-for-outcome", &[]).await;
    assert_eq!(status, StatusCode::CREATED);
    let id: PublicVolumeId = created["id"].as_str().unwrap().parse().unwrap();
    let path = format!("/v1/volumes/{id}");
    let rid = [("x-request-id", "req-volume-outcome")];
    let call = async |method: Method, path: &str| {
        let (status, _, body) = send(&app, method, path, Some(key), None, &rid, None).await;
        (status, body)
    };
    let missing = call(
        Method::GET,
        &format!("/v1/volumes/{}", PublicVolumeId::new()),
    )
    .await;
    assert_eq!(missing.0, StatusCode::NOT_FOUND);

    for (failing, case) in [
        (&store.fail_delete, "the delete"),
        (&store.fail_next, "the read before it"),
    ] {
        failing.store(1, Ordering::SeqCst);
        let (status, error) = call(Method::DELETE, &path).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{case}");
        assert_eq!(error["code"], "service_unavailable", "{case}");
        assert_eq!(error["message"], "Storage temporarily unavailable.");
        assert_eq!(error["retryable"], true, "{case}");
        // A failed read ends the request before the store's delete.
        assert_eq!(store.delete_calls.load(Ordering::SeqCst), 1, "{case}");
        assert_eq!(
            call(Method::GET, &path).await,
            (StatusCode::OK, created.clone())
        );
    }

    store.vanish_after_read.store(1, Ordering::SeqCst);
    assert_eq!(call(Method::DELETE, &path).await, missing);
    assert_eq!(store.delete_calls.load(Ordering::SeqCst), 2);
    assert!(store.volumes.lock().unwrap().is_empty());
    Ok(())
}

/// A key that may not assert an owner is refused with 403 before the store
/// is read, as for a read, and the volume stays. The OpenAPI contract of the
/// delete names that 403 and every other status the route answers.
#[tokio::test]
async fn delete_volume_rejects_an_untrusted_owner_assertion_before_the_store() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let key = "vol-untrusted-delete";
    seed_key(&db, OrgId::from_uuid(SEED_ORG_ID), key, false).await?;
    let store = Arc::new(InMemoryVolumeStore::default());
    let app = build_app(&db, EnabledOrgs::All, Some(store.clone()), true).await?;
    let (status, _, created) = post(&app, Some(key), "create-for-refusal", &[]).await;
    assert_eq!(status, StatusCode::CREATED);
    let path = format!("/v1/volumes/{}", created["id"].as_str().unwrap());
    let asserted = [
        (
            FEDERATED_ORG_ID_HEADER,
            "8a3f64c2-1f2b-4c4e-9a90-1f0d4f6f5a01",
        ),
        (FEDERATED_USER_ID_HEADER, "123"),
    ];
    let before = store.get_calls.load(Ordering::SeqCst);
    let (status, _, error) = send(
        &app,
        Method::DELETE,
        &path,
        Some(key),
        None,
        &asserted,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(error["code"], "forbidden");
    assert_eq!(error["message"], "this credential may not assert an owner");
    assert_eq!(store.get_calls.load(Ordering::SeqCst), before);
    assert_eq!(store.delete_calls.load(Ordering::SeqCst), 0);

    let spec = pplx_space_public_api_http::public_docs::public_openapi_value();
    let responses = &spec["paths"]["/volumes/{volume_id}"]["delete"]["responses"];
    for (status, description) in [
        ("204", "Volume deleted"),
        ("400", "Invalid volume id"),
        ("401", "Unauthorized"),
        ("403", "Owner assertion rejected"),
        ("404", "Resource not found"),
        (
            "409",
            "Volume is already reserved or attached (volume_in_use)",
        ),
        ("503", "Storage temporarily unavailable"),
    ] {
        assert_eq!(responses[status]["description"], description, "{status}");
    }

    // The refusal was for the assertion: with none, the same key deletes.
    let (status, _, body) = send(&app, Method::DELETE, &path, Some(key), None, &[], None).await;
    assert_eq!((status, body), (StatusCode::NO_CONTENT, Value::Null));
    assert_eq!(store.delete_calls.load(Ordering::SeqCst), 1);
    Ok(())
}

/// A delete with no credential is 401 and a malformed id is 400, both before
/// the store is read. With the delete mounted, a method the item does not
/// serve is 405 and names GET, HEAD and DELETE, also before the store is read.
#[tokio::test]
async fn delete_volume_rejects_a_missing_credential_a_malformed_id_and_other_methods_before_the_store()
-> TestDbResult<()> {
    let db = pg_test_db().await?;
    let key = "vol-refused";
    seed_key(&db, OrgId::from_uuid(SEED_ORG_ID), key, false).await?;
    let store = Arc::new(InMemoryVolumeStore::default());
    let app = build_app(&db, EnabledOrgs::All, Some(store.clone()), false).await?;
    let (status, _, created) = post(&app, Some(key), "create-for-refusal", &[]).await;
    assert_eq!(status, StatusCode::CREATED);
    let path = format!("/v1/volumes/{}", created["id"].as_str().unwrap());

    let (status, _, error) = send(&app, Method::DELETE, &path, None, None, &[], None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(error["code"], "unauthorized");
    for invalid in [
        "invalid".to_owned(),
        OperationId::new().to_string(),
        PublicSandboxId::new().to_string(),
        "vol_xyz".to_owned(),
    ] {
        let path = format!("/v1/volumes/{invalid}");
        let (status, _, error) =
            send(&app, Method::DELETE, &path, Some(key), None, &[], None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{invalid}");
        assert_eq!(error["code"], "invalid_request");
        assert_eq!(error["message"], "invalid volume id");
    }
    for method in [Method::PUT, Method::PATCH, Method::POST] {
        // A storage failure would replace the method error if the store were read.
        store.fail_next.store(1, Ordering::SeqCst);
        let (status, headers, _) =
            send_raw(&app, method.clone(), &path, Some(key), None, &[], None).await;
        assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED, "{method}");
        assert_eq!(headers[header::ALLOW], "GET,HEAD,DELETE", "{method}");
        store.fail_next.store(0, Ordering::SeqCst);
    }
    assert_eq!(store.get_calls.load(Ordering::SeqCst), 0);
    assert_eq!(store.delete_calls.load(Ordering::SeqCst), 0);
    assert_eq!(store.volumes.lock().unwrap().len(), 1);
    Ok(())
}
