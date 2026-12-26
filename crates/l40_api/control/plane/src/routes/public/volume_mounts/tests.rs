use std::{
    collections::{BTreeSet, HashMap},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

use axum::{
    Router,
    body::Body,
    http::{Method, Request, StatusCode, header},
};
use http_body_util::BodyExt;
use pplx_space_accounts::{
    ApiKeyId, OrgId, UpstreamIssuer, UpstreamOrgId, UpstreamSubjectId, UserId,
};
use pplx_space_accounts_store::{ApiSurface, CreateApiKey, NewUser, UserRole, api_keys, users};
use pplx_space_db_test_fixtures::{SEED_ORG_ID, TestDb, TestDbResult, pg_test_db};
use pplx_space_public_api::{
    OperationId, PublicSandboxId, PublicVolumeId, limits::MAX_VOLUME_MOUNTS_PER_SANDBOX,
};
use pplx_space_sandbox_model::SandboxLifecycle;
use serde_json::{Value, json};
use time::OffsetDateTime;
use tower::ServiceExt;
use uuid::Uuid;

use crate::{
    federated_identity::FederatedOwner,
    public_volume_mount_operations::{
        MountSlot, VolumeAccess, VolumeAttachment, VolumeMount,
        admission::{MountAdmissionStore, SandboxMountFacts, VolumeMountAdmission},
        fakes::{InMemoryMountStateStore, MountStateCalls},
    },
    routes::{
        AppState,
        hidden_operations::{EnabledOrgs, HiddenOperationsGate},
        public::volumes::{
            CreateVolumeStoreInput, DeleteVolumeError, StoredVolume, VolumeOwner, VolumeRecord,
            VolumeState, VolumeStore, VolumeStoreError, VolumeStoreFuture, VolumeUnavailable,
        },
    },
};

mod operation_store;

const KEY: &str = "mount-owner";
const OTHER_ORG_KEY: &str = "mount-other-org";

/// The volumes of a test: the record and the user of each, with the state
/// that the mount store holds for it.
struct TestVolumes {
    mounts: Arc<InMemoryMountStateStore>,
    records: Mutex<HashMap<(OrgId, PublicVolumeId), (VolumeRecord, UserId)>>,
    unavailable: AtomicBool,
}

impl VolumeStore for TestVolumes {
    fn create_volume(&self, _input: CreateVolumeStoreInput) -> VolumeStoreFuture<'_> {
        Box::pin(async { Err(VolumeStoreError::ServiceUnavailable) })
    }

    fn get_volume(
        &self,
        org_id: OrgId,
        volume_id: PublicVolumeId,
    ) -> VolumeStoreFuture<'_, Option<StoredVolume>, VolumeUnavailable> {
        Box::pin(async move {
            if self.unavailable.load(Ordering::SeqCst) {
                return Err(VolumeUnavailable);
            }
            let records = self.records.lock().expect("lock");
            Ok(records
                .get(&(org_id, volume_id))
                .zip(self.mounts.state(org_id, volume_id))
                .map(|((record, owner_user_id), state)| StoredVolume {
                    record: record.clone(),
                    owner_user_id: *owner_user_id,
                    state,
                }))
        })
    }

    /// The mount route deletes no volume.
    fn delete_available_volume(
        &self,
        _org_id: OrgId,
        _volume_id: PublicVolumeId,
        _owner_user_id: UserId,
    ) -> VolumeStoreFuture<'_, (), DeleteVolumeError> {
        Box::pin(async { Err(DeleteVolumeError::NotFound) })
    }
}

/// The public API with the mount route, one organization with a key, and the
/// stores behind the route.
struct Fixture {
    db: TestDb,
    org_id: OrgId,
    user_id: UserId,
    mounts: Arc<InMemoryMountStateStore>,
    volumes: Arc<TestVolumes>,
    app: Router,
}

/// What the deployment of a test protects.
const PROTECTED_PATHS: &[&str] = &["/workspace"];

impl Fixture {
    async fn new() -> TestDbResult<Self> {
        let db = pg_test_db().await?;
        let org_id = OrgId::from_uuid(SEED_ORG_ID);
        let user_id = seed_key(&db, org_id, KEY).await?;
        let mounts = Arc::new(InMemoryMountStateStore::new());
        let volumes = Arc::new(TestVolumes {
            mounts: mounts.clone(),
            records: Mutex::default(),
            unavailable: AtomicBool::new(false),
        });
        let mut fixture = Self {
            db,
            org_id,
            user_id,
            mounts,
            volumes,
            app: Router::new(),
        };
        fixture.app = fixture.app_with(EnabledOrgs::All, true, true).await?;
        Ok(fixture)
    }

    /// The API with the hidden routes open for `enabled`, and with or without
    /// the two stores of the route.
    async fn app_with(
        &self,
        enabled: EnabledOrgs,
        volume_store: bool,
        admission: bool,
    ) -> TestDbResult<Router> {
        let admission = admission.then(|| self.mounts.clone() as Arc<dyn MountAdmissionStore>);
        self.app_on(enabled, volume_store, admission).await
    }

    /// [`Self::app_with`], with `admission` as the store behind the route.
    async fn app_on(
        &self,
        enabled: EnabledOrgs,
        volume_store: bool,
        admission: Option<Arc<dyn MountAdmissionStore>>,
    ) -> TestDbResult<Router> {
        let mut state = AppState::from_pool(self.db.pool.clone()).await?;
        state.native_hidden_operations = HiddenOperationsGate::listing(enabled);
        if volume_store {
            state.volume_store = Some(self.volumes.clone());
        }
        if let Some(store) = admission {
            state.volume_mounts = Some(VolumeMountAdmission {
                store,
                protected_paths: PROTECTED_PATHS
                    .iter()
                    .map(|path| (*path).to_owned())
                    .collect(),
            });
        }
        Ok(Router::new()
            .nest("/v1", crate::routes::public::v1_router(state.clone()))
            .with_state(state))
    }

    /// A sandbox of `org_id` in the database and in the mount store.
    async fn sandbox_of(
        &self,
        org_id: OrgId,
        user_id: UserId,
        lifecycle: SandboxLifecycle,
        booted_slots: u16,
    ) -> TestDbResult<PublicSandboxId> {
        let sandbox_id = PublicSandboxId::from_uuid(Uuid::now_v7());
        crate::test_support::seed_sandbox(
            &self.db.pool,
            crate::test_support::SandboxSeed::new(sandbox_id.into(), user_id, org_id, lifecycle),
        )
        .await?;
        self.mounts.set_sandbox(
            org_id,
            sandbox_id,
            SandboxMountFacts {
                lifecycle,
                booted_slots,
            },
        );
        Ok(sandbox_id)
    }

    /// A started sandbox of the organization that booted with two slots.
    async fn sandbox(&self) -> TestDbResult<PublicSandboxId> {
        self.sandbox_of(self.org_id, self.user_id, SandboxLifecycle::Started, 2)
            .await
    }

    fn volume_of(&self, org_id: OrgId, owner: VolumeOwner) -> PublicVolumeId {
        let volume_id = PublicVolumeId::new();
        self.mounts.add_volume(org_id, volume_id);
        self.volumes.records.lock().expect("lock").insert(
            (org_id, volume_id),
            (
                VolumeRecord {
                    id: volume_id,
                    org_id,
                    owner,
                    tenant_id: None,
                    created_by: None,
                    limit_mib: 1024,
                    created_at: OffsetDateTime::now_utc(),
                },
                self.user_id,
            ),
        );
        volume_id
    }

    /// An `available` volume of the organization.
    fn volume(&self) -> PublicVolumeId {
        self.volume_of(self.org_id, VolumeOwner::Local)
    }

    fn state(&self, volume_id: PublicVolumeId) -> VolumeState {
        self.mounts
            .state(self.org_id, volume_id)
            .expect("the volume exists")
    }

    /// Check that a refused request left nothing: the volume is as a new
    /// one, no operation is stored and no key is recorded.
    fn nothing_changed(&self, volume_id: PublicVolumeId, admit_calls: usize, case: &str) {
        assert_eq!(
            self.state(volume_id),
            VolumeState::Available {
                latest_operation_id: None
            },
            "{case}"
        );
        assert_eq!(self.mounts.slot(self.org_id, volume_id), None, "{case}");
        assert_eq!(self.mounts.operations(), vec![], "{case}");
        assert_eq!(self.mounts.recorded_requests(), 0, "{case}");
        assert_eq!(
            self.mounts.calls(),
            MountStateCalls {
                admit: admit_calls,
                ..MountStateCalls::default()
            },
            "{case}"
        );
    }
}

async fn seed_key(db: &TestDb, org_id: OrgId, raw_key: &str) -> TestDbResult<UserId> {
    let creator = UserId::new();
    users::create_user(
        &db.pool,
        NewUser {
            id: creator,
            email: format!("mount-{creator}@space.invalid"),
            password_hash: "unused".to_owned(),
            display_name: "Mount Test".to_owned(),
            org_id,
            role: UserRole::Member,
        },
    )
    .await?;
    api_keys::create_api_key(
        &db.pool,
        CreateApiKey {
            id: ApiKeyId::from_uuid(Uuid::now_v7()),
            org_id,
            name: "volume-mounts-http-test",
            key_hash: &crate::auth::hash_token(raw_key),
            created_by: creator,
            allowed_surfaces: &[ApiSurface::Native],
        },
    )
    .await?;
    Ok(creator)
}

fn body(volume_id: PublicVolumeId, path: &str) -> Value {
    json!({
        "source": {"type": "volume", "volume_id": volume_id.to_string()},
        "path": path,
        "access": "write",
    })
}

/// POST `raw_body` to the mount route of `sandbox_id`.
async fn post_raw(
    app: &Router,
    bearer: &str,
    sandbox_id: &str,
    idempotency_key: Option<&str>,
    raw_body: &str,
) -> (StatusCode, Value) {
    let mut request = Request::builder()
        .method(Method::POST)
        .uri(format!("/v1/sandboxes/{sandbox_id}/mounts"))
        .header(header::AUTHORIZATION, format!("Bearer {bearer}"))
        .header(header::CONTENT_TYPE, "application/json");
    if let Some(key) = idempotency_key {
        request = request.header("idempotency-key", key);
    }
    let response = app
        .clone()
        .oneshot(
            request
                .body(Body::from(raw_body.to_owned()))
                .expect("a request"),
        )
        .await
        .expect("a response");
    let status = response.status();
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("a body")
        .to_bytes();
    let json = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).expect("a JSON body")
    };
    (status, json)
}

async fn post(
    fixture: &Fixture,
    sandbox_id: PublicSandboxId,
    key: &str,
    body: &Value,
) -> (StatusCode, Value) {
    post_raw(
        &fixture.app,
        KEY,
        &sandbox_id.to_string(),
        Some(key),
        &body.to_string(),
    )
    .await
}

/// The value of the detail `key` of an error body.
fn detail<'a>(error: &'a Value, key: &str) -> Option<&'a str> {
    error["details"]
        .as_array()?
        .iter()
        .find(|detail| detail["key"] == key)?["value"]
        .as_str()
}

#[tokio::test]
async fn a_mount_is_accepted_with_the_id_of_its_operation_and_reserves_the_volume()
-> TestDbResult<()> {
    let fixture = Fixture::new().await?;
    let sandbox_id = fixture.sandbox().await?;
    let volume_id = fixture.volume();
    let mut request = body(volume_id, "/data//sets/");
    request["subpath"] = json!("models/v1");

    let (status, answer) = post(&fixture, sandbox_id, "key-1", &request).await;

    assert_eq!(status, StatusCode::ACCEPTED);
    let operations = fixture.mounts.operations();
    assert_eq!(operations.len(), 1);
    let operation = &operations[0];
    assert_eq!(
        answer,
        json!({
            "operation_id": operation.operation_id.to_string(),
            "sandbox_id": sandbox_id.to_string(),
        })
    );
    assert_eq!(operation.org_id, fixture.org_id);
    assert_eq!(operation.actor_user_id, fixture.user_id);
    // The operation holds the path in the form of admission, and the slot
    // that the store chose.
    assert_eq!(
        operation.mount,
        VolumeMount {
            volume_id,
            sandbox_id,
            path: "/data/sets".to_owned(),
            subpath: Some("models/v1".to_owned()),
            access: VolumeAccess::Write,
        }
    );
    assert_eq!(operation.reserved.slot, MountSlot::new(0));
    assert_eq!(
        fixture.state(volume_id),
        VolumeState::Attaching {
            latest_operation_id: operation.operation_id,
            attachments: vec![VolumeAttachment {
                sandbox_id,
                path: "/data/sets".to_owned(),
                subpath: Some("models/v1".to_owned()),
                access: VolumeAccess::Write,
                operation_id: operation.operation_id,
            }],
        }
    );
    Ok(())
}

#[tokio::test]
async fn the_route_answers_as_an_unknown_route_until_it_is_switched_on() -> TestDbResult<()> {
    let fixture = Fixture::new().await?;
    let sandbox_id = fixture.sandbox().await?;
    let volume_id = fixture.volume();
    let other_org = OrgId::from_uuid(Uuid::from_u128(2));
    let request = body(volume_id, "/data").to_string();
    let sandbox = sandbox_id.to_string();
    let (_, unknown) = post_raw(&fixture.app, KEY, "x/unknown", Some("k"), &request).await;

    let closed = [
        (
            "the organization is not listed",
            fixture
                .app_with(EnabledOrgs::Listed(BTreeSet::from([other_org])), true, true)
                .await?,
        ),
        (
            "no organization is listed",
            fixture.app_with(EnabledOrgs::None, true, true).await?,
        ),
        (
            "no admission is configured",
            fixture.app_with(EnabledOrgs::All, true, false).await?,
        ),
        (
            "no volume store is configured",
            fixture.app_with(EnabledOrgs::All, false, true).await?,
        ),
    ];
    // A closed route does not tell what it was asked about: the sandbox of
    // the caller, one that does not exist and a name that is not an id get
    // one answer.
    let absent = PublicSandboxId::from_uuid(Uuid::now_v7()).to_string();
    let named = [
        ("the sandbox of the caller", sandbox.as_str()),
        ("a sandbox that does not exist", absent.as_str()),
        ("a name that is not an id", "not-a-sandbox-id"),
    ];
    for (closed_by, app) in closed {
        for (sandbox_named, sandbox) in named {
            let case = format!("{closed_by}, {sandbox_named}");
            let (status, answer) = post_raw(&app, KEY, sandbox, Some("key-1"), &request).await;

            assert_eq!(status, StatusCode::NOT_FOUND, "{case}");
            assert_eq!(answer["code"], "not_found", "{case}");
            assert_eq!(answer["message"], unknown["message"], "{case}");
            fixture.nothing_changed(volume_id, 0, &case);

            // The body is not read: one that is not JSON gets the same answer.
            let (status, answer) = post_raw(&app, KEY, sandbox, Some("key-1"), "{").await;
            assert_eq!(
                status,
                StatusCode::NOT_FOUND,
                "{case}: a body that is not JSON"
            );
            assert_eq!(answer["message"], unknown["message"], "{case}");
        }
    }

    // The same request is accepted where the route is on.
    let (status, _) = post_raw(&fixture.app, KEY, &sandbox, Some("key-1"), &request).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    Ok(())
}

#[tokio::test]
async fn the_same_request_under_its_key_gets_the_first_answer_and_another_one_a_conflict()
-> TestDbResult<()> {
    let fixture = Fixture::new().await?;
    let sandbox_id = fixture.sandbox().await?;
    let volume_id = fixture.volume();
    let request = body(volume_id, "/data");
    let (status, first) = post(&fixture, sandbox_id, "key-1", &request).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let stored = (fixture.state(volume_id), fixture.mounts.operations());

    // The path in another spelling is the same request.
    for same in [request.clone(), body(volume_id, "/data/")] {
        let (status, replay) = post(&fixture, sandbox_id, "key-1", &same).await;
        assert_eq!(status, StatusCode::ACCEPTED);
        assert_eq!(replay, first);
    }

    let other = fixture.volume();
    let mut with_subpath = request.clone();
    with_subpath["subpath"] = json!("inner");
    for (case, changed) in [
        ("another volume", body(other, "/data")),
        ("another path", body(volume_id, "/cache")),
        ("another subpath", with_subpath),
    ] {
        let (status, conflict) = post(&fixture, sandbox_id, "key-1", &changed).await;
        assert_eq!(status, StatusCode::CONFLICT, "{case}");
        assert_eq!(conflict["code"], "idempotency_conflict", "{case}");
    }

    assert_eq!(
        (fixture.state(volume_id), fixture.mounts.operations()),
        stored
    );
    assert_eq!(fixture.mounts.recorded_requests(), 1);
    assert_eq!(
        fixture.state(other),
        VolumeState::Available {
            latest_operation_id: None
        }
    );
    Ok(())
}

/// The route reads the sandbox and the volume before the store looks up the
/// key, so a repeat gets the first answer only while both exist.
#[tokio::test]
async fn a_repeat_after_the_sandbox_or_the_volume_is_gone_is_not_found_and_makes_nothing()
-> TestDbResult<()> {
    for (sandbox_gone, message) in [(true, "sandbox not found"), (false, "Resource not found.")] {
        let fixture = Fixture::new().await?;
        let sandbox_id = fixture.sandbox().await?;
        let volume_id = fixture.volume();
        let request = body(volume_id, "/data");
        let (status, _) = post(&fixture, sandbox_id, "key-1", &request).await;
        assert_eq!(status, StatusCode::ACCEPTED, "{message}");
        let stored = (fixture.state(volume_id), fixture.mounts.operations());
        let calls = fixture.mounts.calls();

        if sandbox_gone {
            pplx_space_sandbox_store::create::delete_failed_create(
                &fixture.db.pool,
                sandbox_id.into(),
            )
            .await?;
        } else {
            let gone = fixture
                .volumes
                .records
                .lock()
                .expect("lock")
                .remove(&(fixture.org_id, volume_id));
            assert!(gone.is_some(), "{message}");
        }
        let (status, error) = post(&fixture, sandbox_id, "key-1", &request).await;

        assert_eq!(status, StatusCode::NOT_FOUND, "{message}: {error}");
        assert_eq!(error["code"], "not_found", "{message}");
        assert_eq!(error["message"], message);
        assert_eq!(
            (fixture.state(volume_id), fixture.mounts.operations()),
            stored,
            "{message}"
        );
        assert_eq!(fixture.mounts.recorded_requests(), 1, "{message}");
        assert_eq!(fixture.mounts.calls(), calls, "{message}");
    }
    Ok(())
}

#[tokio::test]
async fn a_request_without_a_usable_idempotency_key_is_refused_before_the_store() -> TestDbResult<()>
{
    let fixture = Fixture::new().await?;
    let sandbox = fixture.sandbox().await?.to_string();
    let volume_id = fixture.volume();
    let request = body(volume_id, "/data").to_string();

    for (case, key) in [("no key", None), ("an empty key", Some(""))] {
        let (status, error) = post_raw(&fixture.app, KEY, &sandbox, key, &request).await;

        assert_eq!(status, StatusCode::BAD_REQUEST, "{case}");
        assert_eq!(error["code"], "invalid_request", "{case}");
        fixture.nothing_changed(volume_id, 0, case);
    }
    Ok(())
}

#[tokio::test]
async fn a_volume_that_is_not_available_is_a_conflict_volume_in_use() -> TestDbResult<()> {
    let fixture = Fixture::new().await?;
    let sandbox_id = fixture.sandbox().await?;
    let other_sandbox = fixture.sandbox().await?;
    let volume_id = fixture.volume();
    let (status, _) = post(&fixture, sandbox_id, "key-1", &body(volume_id, "/data")).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let stored = (fixture.state(volume_id), fixture.mounts.operations());

    for (case, sandbox) in [("the same sandbox", sandbox_id), ("another", other_sandbox)] {
        let (status, error) = post(&fixture, sandbox, case, &body(volume_id, "/other")).await;

        assert_eq!(status, StatusCode::CONFLICT, "{case}");
        assert_eq!(error["code"], "conflict", "{case}");
        assert_eq!(
            error["message"], "Volume is already reserved or attached.",
            "{case}"
        );
        assert_eq!(detail(&error, "reason"), Some("volume_in_use"), "{case}");
        assert_eq!(
            (fixture.state(volume_id), fixture.mounts.operations()),
            stored,
            "{case}"
        );
        assert_eq!(fixture.mounts.recorded_requests(), 1, "{case}");
    }
    Ok(())
}

#[tokio::test]
async fn a_sandbox_that_does_not_run_is_a_conflict_sandbox_not_running() -> TestDbResult<()> {
    let fixture = Fixture::new().await?;
    let volume_id = fixture.volume();

    for lifecycle in [
        SandboxLifecycle::Paused,
        SandboxLifecycle::Stopped,
        SandboxLifecycle::Creating,
    ] {
        let sandbox_id = fixture
            .sandbox_of(fixture.org_id, fixture.user_id, lifecycle, 2)
            .await?;
        let case = format!("{lifecycle:?}");

        let (status, error) = post(&fixture, sandbox_id, &case, &body(volume_id, "/data")).await;

        assert_eq!(status, StatusCode::CONFLICT, "{case}");
        assert_eq!(error["code"], "conflict", "{case}");
        assert_eq!(
            detail(&error, "reason"),
            Some("sandbox_not_running"),
            "{case}"
        );
        assert_eq!(fixture.mounts.operations(), vec![], "{case}");
        assert_eq!(fixture.mounts.recorded_requests(), 0, "{case}");
        assert_eq!(
            fixture.state(volume_id),
            VolumeState::Available {
                latest_operation_id: None
            },
            "{case}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn a_sandbox_that_booted_with_no_slot_is_a_failed_precondition_in_every_state()
-> TestDbResult<()> {
    let fixture = Fixture::new().await?;
    let volume_id = fixture.volume();

    for lifecycle in [SandboxLifecycle::Started, SandboxLifecycle::Paused] {
        let sandbox_id = fixture
            .sandbox_of(fixture.org_id, fixture.user_id, lifecycle, 0)
            .await?;
        let case = format!("{lifecycle:?}");

        let (status, error) = post(&fixture, sandbox_id, &case, &body(volume_id, "/data")).await;

        assert_eq!(status, StatusCode::PRECONDITION_FAILED, "{case}");
        assert_eq!(error["code"], "failed_precondition", "{case}");
        assert_eq!(
            error["message"], "Runtime does not support live mounts.",
            "{case}"
        );
        assert_eq!(
            detail(&error, "reason"),
            Some("live_attach_unsupported"),
            "{case}"
        );
        assert_eq!(fixture.mounts.operations(), vec![], "{case}");
        assert_eq!(fixture.mounts.recorded_requests(), 0, "{case}");
        assert_eq!(
            fixture.state(volume_id),
            VolumeState::Available {
                latest_operation_id: None
            },
            "{case}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn a_sandbox_with_every_slot_held_is_a_conflict_mount_limit_reached() -> TestDbResult<()> {
    let fixture = Fixture::new().await?;
    let cap = MAX_VOLUME_MOUNTS_PER_SANDBOX;
    // One sandbox is full at its two slots, the other at the cap of volumes.
    for (slots, limit) in [(2, 2), (cap + 2, cap)] {
        let sandbox_id = fixture
            .sandbox_of(
                fixture.org_id,
                fixture.user_id,
                SandboxLifecycle::Started,
                slots,
            )
            .await?;
        for index in 0..limit {
            let request = body(fixture.volume(), &format!("/m{index}"));
            let key = format!("{slots}-{index}");
            let (status, _) = post(&fixture, sandbox_id, &key, &request).await;
            assert_eq!(status, StatusCode::ACCEPTED, "{slots} slots, mount {index}");
        }
        let over = fixture.volume();
        let stored = (
            fixture.mounts.operations(),
            fixture.mounts.recorded_requests(),
        );

        let key = format!("{slots}-over");
        let (status, error) = post(&fixture, sandbox_id, &key, &body(over, "/over")).await;

        assert_eq!(status, StatusCode::CONFLICT, "{slots} slots");
        assert_eq!(error["code"], "conflict", "{slots} slots");
        assert_eq!(
            error["message"], "The sandbox has no free place for another volume.",
            "{slots} slots"
        );
        assert_eq!(
            detail(&error, "reason"),
            Some("mount_limit_reached"),
            "{slots} slots"
        );
        assert_eq!(
            (
                fixture.mounts.operations(),
                fixture.mounts.recorded_requests()
            ),
            stored,
            "{slots} slots"
        );
        assert_eq!(
            fixture.state(over),
            VolumeState::Available {
                latest_operation_id: None
            },
            "{slots} slots"
        );
        assert_eq!(fixture.mounts.slot(fixture.org_id, over), None);
    }
    Ok(())
}

#[tokio::test]
async fn a_path_that_overlaps_a_mount_of_the_sandbox_is_refused_as_volume_path_overlap()
-> TestDbResult<()> {
    let fixture = Fixture::new().await?;
    let sandbox_id = fixture.sandbox().await?;
    let (status, _) = post(
        &fixture,
        sandbox_id,
        "first",
        &body(fixture.volume(), "/data/set"),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let stored = fixture.mounts.operations();

    for path in ["/data/set", "/data", "/data/set/inner"] {
        let volume_id = fixture.volume();

        let (status, error) = post(&fixture, sandbox_id, path, &body(volume_id, path)).await;

        assert_eq!(status, StatusCode::BAD_REQUEST, "{path}");
        assert_eq!(error["code"], "invalid_request", "{path}");
        assert_eq!(
            detail(&error, "reason"),
            Some("volume_path_overlap"),
            "{path}"
        );
        assert_eq!(detail(&error, "field"), Some("path"), "{path}");
        assert_eq!(fixture.mounts.operations(), stored, "{path}");
        assert_eq!(fixture.mounts.recorded_requests(), 1, "{path}");
        assert_eq!(
            fixture.state(volume_id),
            VolumeState::Available {
                latest_operation_id: None
            },
            "{path}"
        );
    }

    // A path beside it is another mount, in the next slot.
    let sibling = body(fixture.volume(), "/data/other");
    let (status, _) = post(&fixture, sandbox_id, "sibling", &sibling).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let operations = fixture.mounts.operations();
    assert_eq!(operations[1].reserved.slot, MountSlot::new(1));
    Ok(())
}

#[tokio::test]
async fn a_body_that_admission_refuses_is_a_bad_request_before_any_store_call() -> TestDbResult<()>
{
    let fixture = Fixture::new().await?;
    let sandbox_id = fixture.sandbox().await?;
    let volume_id = fixture.volume();
    let volume = volume_id.to_string();
    let source = json!({"type": "volume", "volume_id": volume});
    // Each row changes one thing of a body that is accepted.
    let rows = [
        (
            "a local source",
            json!({"source": {"type": "local", "host_path": "/srv"}, "path": "/data", "access": "write"}),
            Some("mount_source_unsupported"),
            "source.type",
        ),
        (
            "an object store source",
            json!({
                "source": {
                    "type": "object_store",
                    "bucket": "b",
                    "prefix": "p",
                    "credential_reference_id": "c",
                },
                "path": "/data",
                "access": "write",
            }),
            Some("mount_source_unsupported"),
            "source.type",
        ),
        (
            "read access",
            json!({"source": source, "path": "/data", "access": "read"}),
            None,
            "access",
        ),
        (
            "a relative path",
            json!({"source": source, "path": "data", "access": "write"}),
            Some("volume_path_invalid"),
            "path",
        ),
        (
            "the root",
            json!({"source": source, "path": "/", "access": "write"}),
            Some("volume_path_reserved"),
            "path",
        ),
        (
            "a protected path of the deployment",
            json!({"source": source, "path": "/workspace", "access": "write"}),
            Some("volume_path_reserved"),
            "path",
        ),
        (
            "a path under a protected one",
            json!({"source": source, "path": "/workspace/data", "access": "write"}),
            Some("volume_path_reserved"),
            "path",
        ),
        (
            "a subpath that leaves the volume",
            json!({"source": source, "path": "/data", "access": "write", "subpath": "../other"}),
            Some("volume_subpath_invalid"),
            "subpath",
        ),
    ];
    for (case, request, reason, field) in rows {
        let (status, error) = post(&fixture, sandbox_id, "key-1", &request).await;

        assert_eq!(status, StatusCode::BAD_REQUEST, "{case}: {error}");
        assert_eq!(error["code"], "invalid_request", "{case}");
        assert_eq!(detail(&error, "reason"), reason, "{case}: {error}");
        assert_eq!(detail(&error, "field"), Some(field), "{case}: {error}");
        let message = error["message"].as_str().expect("a message");
        assert!(!message.contains("mounts["), "{case}: {message}");
        fixture.nothing_changed(volume_id, 0, case);
    }

    // The control: the body that the rows start from is accepted.
    let (status, _) = post(&fixture, sandbox_id, "key-1", &body(volume_id, "/data")).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    Ok(())
}

#[tokio::test]
async fn a_body_that_is_not_one_mount_object_is_refused_before_any_store_call() -> TestDbResult<()>
{
    let fixture = Fixture::new().await?;
    let sandbox = fixture.sandbox().await?.to_string();
    let volume_id = fixture.volume();
    let entry = body(volume_id, "/data");
    let rows = [
        ("a list of mounts", json!([entry]).to_string()),
        ("a list of fields", json!(["/data", "write"]).to_string()),
        (
            "no volume id",
            json!({"source": {"type": "volume"}, "path": "/data", "access": "write"}).to_string(),
        ),
        (
            "a volume id of another kind",
            json!({
                "source": {"type": "volume", "volume_id": OperationId::new().to_string()},
                "path": "/data",
                "access": "write",
            })
            .to_string(),
        ),
        (
            "no source",
            json!({"path": "/data", "access": "write"}).to_string(),
        ),
        (
            "a field that the call does not have",
            json!({"source": entry["source"], "path": "/data", "access": "write", "slot": 3})
                .to_string(),
        ),
        ("no JSON", "mount".to_owned()),
    ];
    for (case, raw) in rows {
        let (status, error) = post_raw(&fixture.app, KEY, &sandbox, Some("key-1"), &raw).await;

        assert!(
            status == StatusCode::BAD_REQUEST || status == StatusCode::UNPROCESSABLE_ENTITY,
            "{case}: {status} {error}"
        );
        assert_eq!(error["code"], "invalid_request", "{case}: {error}");
        fixture.nothing_changed(volume_id, 0, case);
    }
    Ok(())
}

#[tokio::test]
async fn a_sandbox_or_a_volume_of_another_owner_is_not_found() -> TestDbResult<()> {
    let fixture = Fixture::new().await?;
    let other_org = OrgId::from_uuid(Uuid::from_u128(2));
    let other_user = seed_key(&fixture.db, other_org, OTHER_ORG_KEY).await?;
    let sandbox_id = fixture.sandbox().await?;
    let volume_id = fixture.volume();
    let foreign_sandbox = fixture
        .sandbox_of(other_org, other_user, SandboxLifecycle::Started, 2)
        .await?;
    let foreign_volume = fixture.volume_of(other_org, VolumeOwner::Local);
    let asserted_owner_volume = fixture.volume_of(
        fixture.org_id,
        VolumeOwner::FederatedIdentity(FederatedOwner {
            issuer: UpstreamIssuer::parse("example-issuer")?,
            org_id: UpstreamOrgId::parse("8a3f64c2-1f2b-4c4e-9a90-1f0d4f6f5a01")?,
            subject_id: UpstreamSubjectId::parse("123")?,
        }),
    );
    let unknown_sandbox = PublicSandboxId::from_uuid(Uuid::now_v7());
    let unknown_volume = PublicVolumeId::new();

    let rows = [
        (
            "a sandbox of another organization",
            KEY,
            foreign_sandbox,
            volume_id,
            "sandbox not found",
        ),
        (
            "a sandbox that does not exist",
            KEY,
            unknown_sandbox,
            volume_id,
            "sandbox not found",
        ),
        (
            "a volume of another organization",
            KEY,
            sandbox_id,
            foreign_volume,
            "Resource not found.",
        ),
        (
            "a volume that does not exist",
            KEY,
            sandbox_id,
            unknown_volume,
            "Resource not found.",
        ),
        (
            "a volume of an asserted owner, read without one",
            KEY,
            sandbox_id,
            asserted_owner_volume,
            "Resource not found.",
        ),
        (
            "the sandbox and the volume, with the key of another organization",
            OTHER_ORG_KEY,
            sandbox_id,
            volume_id,
            "sandbox not found",
        ),
        (
            "its own sandbox and a volume of another organization",
            OTHER_ORG_KEY,
            foreign_sandbox,
            volume_id,
            "Resource not found.",
        ),
    ];
    for (case, bearer, sandbox, volume, message) in rows {
        let request = body(volume, "/data").to_string();

        let (status, error) = post_raw(
            &fixture.app,
            bearer,
            &sandbox.to_string(),
            Some(case),
            &request,
        )
        .await;

        assert_eq!(status, StatusCode::NOT_FOUND, "{case}: {error}");
        assert_eq!(error["code"], "not_found", "{case}");
        assert_eq!(error["message"], message, "{case}");
        fixture.nothing_changed(volume_id, 0, case);
        for other in [foreign_volume, asserted_owner_volume] {
            assert_eq!(fixture.mounts.slot(fixture.org_id, other), None, "{case}");
            assert_eq!(fixture.mounts.slot(other_org, other), None, "{case}");
        }
    }

    // The control: the caller's own pair is accepted.
    let (status, _) = post(&fixture, sandbox_id, "own", &body(volume_id, "/data")).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    Ok(())
}

#[tokio::test]
async fn a_store_that_does_not_answer_is_service_unavailable_and_the_retry_is_accepted()
-> TestDbResult<()> {
    let fixture = Fixture::new().await?;
    let sandbox_id = fixture.sandbox().await?;
    let volume_id = fixture.volume();
    let request = body(volume_id, "/data");

    fixture.volumes.unavailable.store(true, Ordering::SeqCst);
    let (status, error) = post(&fixture, sandbox_id, "key-1", &request).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(error["code"], "service_unavailable");
    assert_eq!(error["message"], "Storage temporarily unavailable.");
    fixture.nothing_changed(volume_id, 0, "the volume store");
    fixture.volumes.unavailable.store(false, Ordering::SeqCst);

    fixture.mounts.set_unavailable(true);
    let (status, error) = post(&fixture, sandbox_id, "key-1", &request).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(error["code"], "service_unavailable");
    assert_eq!(error["message"], "Storage temporarily unavailable.");
    assert_eq!(error["retryable"], true);
    fixture.mounts.set_unavailable(false);
    fixture.nothing_changed(volume_id, 1, "the mount store");

    let (status, _) = post(&fixture, sandbox_id, "key-1", &request).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    Ok(())
}
