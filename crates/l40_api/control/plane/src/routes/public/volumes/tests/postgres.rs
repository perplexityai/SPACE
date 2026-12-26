//! Tests of the Postgres volume store alone. The tests of `on_both_stores!`
//! in the parent module run against it too.

use super::*;
use pplx_space_db_test_fixtures::SEED_USER_ID;
use pplx_space_public_operation_store::idempotency::{self, IdempotencyKeyRef};
use pplx_space_tenant_http::TenantId;
use sqlx::{PgPool, types::Json};

type VolumeRow = (
    Uuid,
    Uuid,
    Option<Uuid>,
    Option<String>,
    i64,
    OffsetDateTime,
);

/// Every volume the store holds, read from both tables. Each replay record
/// has a `volumes` row with the same values, and no row lacks a record.
pub(super) async fn stored(pool: &PgPool) -> Vec<Stored> {
    let records: Vec<(OrgId, String, String, Option<Json<Value>>)> = sqlx::query_as(sql!(
        "SELECT org_id, idempotency_key, request_fingerprint, response_json
         FROM public_idempotency_records
         WHERE api_product = 'native' AND method = 'POST' AND path_template = '/v1/volumes'"
    ))
    .fetch_all(pool)
    .await
    .expect("replay records");
    let mut stored = Vec::new();
    for (key_org, idempotency_key, fingerprint, replay) in records {
        let record = super::super::postgres::Replay::read(replay.map(|json| json.0))
            .expect("a replay this release can read");
        let row: VolumeRow = sqlx::query_as(sql!(
            "SELECT id, org_id, tenant_id, created_by, limit_mib, created_at
             FROM volumes WHERE id = $1"
        ))
        .bind(record.id.as_uuid())
        .fetch_one(pool)
        .await
        .expect("the volume row of a replay record");
        let size = i64::try_from(record.limit_mib).expect("size");
        assert_eq!(
            row,
            (
                record.id.as_uuid(),
                record.org_id.as_uuid(),
                record.tenant_id,
                record.created_by.clone(),
                size,
                record.created_at,
            )
        );
        assert_eq!(record.org_id, key_org);
        stored.push(Stored {
            key_org,
            idempotency_key,
            fingerprint,
            record,
        });
    }
    assert_eq!(counts(pool).await, (stored.len(), stored.len()));
    stored
}

/// The number of `volumes` rows and of replay records under the create route.
async fn counts(pool: &PgPool) -> (usize, usize) {
    let (volumes, records): (i64, i64) = sqlx::query_as(sql!(
        "SELECT (SELECT COUNT(*) FROM volumes),
                (SELECT COUNT(*) FROM public_idempotency_records
                 WHERE path_template = '/v1/volumes')"
    ))
    .fetch_one(pool)
    .await
    .expect("counts");
    (
        usize::try_from(volumes).expect("count"),
        usize::try_from(records).expect("count"),
    )
}

fn store(db: &TestDb) -> PostgresVolumeStore {
    PostgresVolumeStore::new(Db::from(db.pool.clone()))
}

fn body_fingerprint(limit_mib: u64) -> String {
    hex::encode(sha2::Sha256::digest(format!(
        r#"{{"limit_mib":{limit_mib}}}"#
    )))
}

/// A create by the seed user, a local owner, as the handler would pass it.
fn local_input(key: &str, limit_mib: u64) -> CreateVolumeStoreInput {
    CreateVolumeStoreInput {
        org_id: OrgId::from_uuid(SEED_ORG_ID),
        owner_user_id: UserId::from_uuid(SEED_USER_ID),
        owner: VolumeOwner::Local,
        tenant: Tenant::Unset,
        method: "POST",
        path: "/v1/volumes",
        idempotency_key: IdempotencyKey::parse(key).expect("key"),
        request_fingerprint: RequestFingerprint::parse(body_fingerprint(limit_mib))
            .expect("fingerprint"),
        created_by: None,
        limit_mib,
    }
}

const TENANT: Uuid = Uuid::from_u128(0x0193_0000_0000_7000_8000_0000_0000_00aa);

/// The same create with every optional field set.
fn federated_input(key: &str, limit_mib: u64) -> CreateVolumeStoreInput {
    CreateVolumeStoreInput {
        owner: VolumeOwner::FederatedIdentity(FederatedOwner {
            issuer: "test-issuer".parse().expect("issuer"),
            org_id: "upstream-org".parse().expect("org"),
            subject_id: "subject-7".parse().expect("subject"),
        }),
        tenant: Tenant::Named(TenantId::try_from(TENANT).expect("tenant")),
        created_by: Some("subject-7".to_owned()),
        ..local_input(key, limit_mib)
    }
}

/// The store keeps every field of the input: the `volumes` row holds the ids,
/// the tags and the size, and the replay record holds the whole volume record
/// under the key, with a pinned layout.
#[tokio::test]
async fn a_create_persists_every_field() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let store = store(&db);
    let federated = store
        .create_volume(federated_input("persist-1", 51_200))
        .await
        .expect("created");
    let local = store
        .create_volume(local_input("persist-2", 1))
        .await
        .expect("created");
    assert_eq!(
        federated,
        VolumeRecord {
            id: federated.id,
            org_id: OrgId::from_uuid(SEED_ORG_ID),
            owner: federated_input("persist-1", 51_200).owner,
            tenant_id: Some(TENANT),
            created_by: Some("subject-7".to_owned()),
            limit_mib: 51_200,
            created_at: federated.created_at,
        }
    );
    assert_eq!(
        (&local.owner, local.tenant_id, &local.created_by),
        (&VolumeOwner::Local, None, &None)
    );

    let rows: Vec<(Uuid, VolumeRow)> = sqlx::query_as(sql!(
        "SELECT user_id, (id, org_id, tenant_id, created_by, limit_mib, created_at)
         FROM volumes ORDER BY limit_mib DESC"
    ))
    .fetch_all(&db.pool)
    .await?;
    let subject = Some("subject-7".to_owned());
    let (f, l) = (&federated, &local);
    let row = |r: &VolumeRecord, tenant, by, size| {
        let volume = (r.id.as_uuid(), SEED_ORG_ID, tenant, by, size, r.created_at);
        (SEED_USER_ID, volume)
    };
    assert_eq!(
        rows,
        [row(f, Some(TENANT), subject, 51_200), row(l, None, None, 1)]
    );

    type Record = (
        String,
        String,
        String,
        String,
        Option<Uuid>,
        Json<Value>,
        bool,
    );
    let records: Vec<Record> = sqlx::query_as(sql!(
        "SELECT api_product, method || ' ' || path_template, idempotency_key,
                request_fingerprint, operation_id, response_json,
                expires_at = created_at + INTERVAL '24 hours'
         FROM public_idempotency_records WHERE org_id = $1 ORDER BY idempotency_key"
    ))
    .bind(SEED_ORG_ID)
    .fetch_all(&db.pool)
    .await?;
    let record = |key: &str, size: u64, replay: Value| {
        let route = "POST /v1/volumes".to_owned();
        let fingerprint = body_fingerprint(size);
        let native = "native".to_owned();
        (
            native,
            route,
            key.to_owned(),
            fingerprint,
            None,
            Json(replay),
            true,
        )
    };
    let federated_replay = json!({
        "version": 1,
        "volume_id": f.id.as_uuid(),
        "org_id": SEED_ORG_ID,
        "federated_owner": {
            "issuer": "test-issuer",
            "org_id": "upstream-org",
            "subject_id": "subject-7",
        },
        "tenant_id": TENANT,
        "created_by": "subject-7",
        "limit_mib": 51_200,
        "created_at": f.created_at.format(&Rfc3339)?,
    });
    let local_replay = json!({
        "version": 1,
        "volume_id": l.id.as_uuid(),
        "org_id": SEED_ORG_ID,
        "federated_owner": null,
        "tenant_id": null,
        "created_by": null,
        "limit_mib": 1,
        "created_at": l.created_at.format(&Rfc3339)?,
    });
    assert_eq!(
        records,
        [
            record("persist-1", 51_200, federated_replay),
            record("persist-2", 1, local_replay),
        ]
    );
    Ok(())
}

/// A store value built later, on its own pool, replays the whole record of a
/// key, and the record wins over what the retry carries beside the body.
#[tokio::test]
async fn a_rebuilt_store_replays_the_whole_record() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let first = store(&db)
        .create_volume(federated_input("rebuild-1", 4096))
        .await
        .expect("created");
    let rebuilt = PostgresVolumeStore::new(Db::from(PgPool::connect(&db.database_url).await?));
    let retry = CreateVolumeStoreInput {
        tenant: Tenant::Unset,
        ..federated_input("rebuild-1", 4096)
    };
    assert_eq!(rebuilt.create_volume(retry).await, Ok(first.clone()));
    assert_eq!(first.tenant_id, Some(TENANT));
    assert_eq!(counts(&db.pool).await, (1, 1));
    Ok(())
}

/// The same key with another body is a conflict, and it changes nothing.
#[tokio::test]
async fn the_same_key_with_another_body_conflicts() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let store = store(&db);
    let first = store.create_volume(local_input("conflict-1", 1024)).await;
    assert_eq!(
        store.create_volume(local_input("conflict-1", 2048)).await,
        Err(VolumeStoreError::IdempotencyConflict)
    );
    assert_eq!(counts(&db.pool).await, (1, 1));
    assert_eq!(
        store.create_volume(local_input("conflict-1", 1024)).await,
        first
    );
    assert_eq!(first.expect("created").limit_mib, 1024);
    Ok(())
}

/// A record is scoped to its org. The same key in a second org creates that
/// org's own volume: it neither replays the first org's volume nor conflicts
/// with its body, and a retry in each org gets that org's volume back.
#[tokio::test]
async fn the_same_key_in_another_org_makes_its_own_volume() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let store = store(&db);
    let owner = FederatedOwner {
        issuer: "test-issuer".parse()?,
        org_id: "8a3f64c2-1f2b-4c4e-9a90-1f0d4f6f5a01".parse()?,
        subject_id: "123".parse()?,
    };
    let subject =
        crate::federated_identity::materialize_owner(&Db::from(db.pool.clone()), &owner).await?;
    let in_subject_org = |limit_mib| CreateVolumeStoreInput {
        org_id: subject.org_id,
        owner_user_id: subject.user_id,
        owner: VolumeOwner::FederatedIdentity(owner.clone()),
        ..local_input("shared-1", limit_mib)
    };

    let first = store.create_volume(local_input("shared-1", 4096)).await;
    // Another body under the same key: a conflict in the first org only.
    let second = store.create_volume(in_subject_org(2048)).await;
    let created = [&first, &second].map(|volume| {
        let volume = volume.as_ref().expect("created");
        (volume.org_id, volume.limit_mib)
    });
    assert_eq!(
        created,
        [
            (OrgId::from_uuid(SEED_ORG_ID), 4096),
            (subject.org_id, 2048)
        ]
    );
    assert_eq!(
        store.create_volume(local_input("shared-1", 2048)).await,
        Err(VolumeStoreError::IdempotencyConflict)
    );
    assert_eq!(
        store.create_volume(local_input("shared-1", 4096)).await,
        first
    );
    assert_eq!(store.create_volume(in_subject_org(2048)).await, second);

    let rows: Vec<(Uuid, Uuid, Uuid)> = sqlx::query_as(sql!(
        "SELECT v.id, v.org_id, v.user_id
         FROM volumes v JOIN public_idempotency_records r ON r.org_id = v.org_id
         WHERE r.idempotency_key = 'shared-1' ORDER BY v.limit_mib DESC"
    ))
    .fetch_all(&db.pool)
    .await?;
    let (first, second) = (first.expect("created"), second.expect("created"));
    assert_eq!(
        rows,
        [
            (first.id.as_uuid(), SEED_ORG_ID, SEED_USER_ID),
            (
                second.id.as_uuid(),
                subject.org_id.as_uuid(),
                subject.user_id.as_uuid()
            ),
        ]
    );
    assert_eq!(counts(&db.pool).await, (2, 2));
    Ok(())
}

/// Two store values, each on its own pool, that create under one key at the
/// same time return one volume, and one row is stored. The test holds the
/// advisory lock of the key until the database shows both creates waiting for
/// it, so each create is in its transaction while the other one runs.
#[tokio::test]
async fn two_stores_racing_on_one_key_store_one_volume() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let one = store(&db);
    let other = PostgresVolumeStore::new(Db::from(PgPool::connect(&db.database_url).await?));
    for round in 0..8 {
        let key = format!("race-{round}");
        let input = local_input(&key, 4096);
        let lock = idempotency::advisory_lock_key(
            "native",
            &IdempotencyKeyRef {
                org_id: input.org_id,
                method: input.method,
                path_template: input.path,
                idempotency_key: &key,
            },
        );
        let mut holder = db.pool.begin().await?;
        sqlx::query(sql!("SELECT pg_advisory_xact_lock($1)"))
            .bind(lock)
            .execute(&mut *holder)
            .await?;
        let release = async {
            // A bigint advisory lock shows its high half in `classid` and its
            // low half in `objid`. A create that never asks for the lock ends
            // the wait at its bound, and the test fails there.
            let both_wait = async {
                while sqlx::query_scalar::<_, i64>(sql!(
                    "SELECT count(DISTINCT pid) FROM pg_locks
                     WHERE locktype = 'advisory' AND NOT granted AND objsubid = 1
                       AND ((classid::bigint << 32) | objid::bigint) = $1
                       AND database =
                           (SELECT oid FROM pg_database WHERE datname = current_database())"
                ))
                .bind(lock)
                .fetch_one(&mut *holder)
                .await?
                    != 2
                {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
                Ok::<_, sqlx::Error>(())
            };
            tokio::time::timeout(std::time::Duration::from_secs(10), both_wait)
                .await
                .expect("both creates wait for the advisory lock of the key")?;
            holder.rollback().await
        };
        let (first, second, released) = tokio::join!(
            one.create_volume(input.clone()),
            other.create_volume(input.clone()),
            release,
        );
        released?;
        assert_eq!(first.as_ref().map(|volume| volume.limit_mib), Ok(4096));
        assert_eq!(first, second, "{key}");
    }
    assert_eq!(counts(&db.pool).await, (8, 8));
    Ok(())
}

/// A replay over HTTP is the first 201 body, byte for byte as JSON, also
/// after the volume row is gone: a replay reads the record only. The body
/// names no org, user or tenant.
#[tokio::test]
async fn an_http_replay_is_the_first_body_and_reads_no_volume_row() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let org_id = OrgId::from_uuid(SEED_ORG_ID);
    seed_key(&db, org_id, "replay-key", true).await?;
    let store = TestStore::new(StoreKind::Postgres, &db);
    let app = build_app(&db, EnabledOrgs::All, Some(store.clone()), true).await?;

    let tenant = Uuid::now_v7().to_string();
    let upstream_org = "8a3f64c2-1f2b-4c4e-9a90-1f0d4f6f5a01";
    let callers = [
        vec![("x-tenant-id", tenant.as_str())],
        vec![
            ("x-tenant-id", tenant.as_str()),
            (FEDERATED_ORG_ID_HEADER, upstream_org),
            (FEDERATED_USER_ID_HEADER, "123"),
        ],
    ];
    let mut firsts = Vec::new();
    for headers in &callers {
        let (status, _, first) = post(&app, Some("replay-key"), "replay-1", headers).await;
        assert_eq!(status, StatusCode::CREATED);
        let (status, _, replay) = post(&app, Some("replay-key"), "replay-1", headers).await;
        assert_eq!((status, &replay), (StatusCode::CREATED, &first));
        firsts.push(first);
    }
    assert_ne!(firsts[0]["id"], firsts[1]["id"]);

    // The rows hold the ids that the bodies must not.
    let mut private: Vec<String> = sqlx::query_scalar(sql!(
        "SELECT DISTINCT ids.private_id::TEXT FROM volumes,
                LATERAL (VALUES (org_id), (user_id), (tenant_id)) AS ids (private_id)"
    ))
    .fetch_all(&db.pool)
    .await?;
    private.sort();
    let subject =
        organizations::federated_organization_user(&db.pool, "test-issuer", upstream_org, "123")
            .await?
            .expect("federated subject was materialized");
    let mut expected = vec![
        org_id.as_uuid().to_string(),
        subject.org.id.as_uuid().to_string(),
        subject.user.id.as_uuid().to_string(),
        store.inputs.lock().expect("lock")[0]
            .owner_user_id
            .as_uuid()
            .to_string(),
        tenant.clone(),
    ];
    expected.sort();
    assert_eq!(private, expected);

    let deleted = sqlx::query(sql!("DELETE FROM volumes"))
        .execute(&db.pool)
        .await?;
    assert_eq!(deleted.rows_affected(), 2);
    for (headers, first) in callers.iter().zip(&firsts) {
        let (status, _, replay) = post(&app, Some("replay-key"), "replay-1", headers).await;
        assert_eq!((status, &replay), (StatusCode::CREATED, first));
        assert_eq!(first.as_object().expect("volume object").len(), 9);
        let text = first.to_string();
        for id in &private {
            assert!(!text.contains(id), "{id} in {text}");
        }
    }
    assert_eq!(counts(&db.pool).await, (0, 2));
    assert_eq!(store.create_calls.load(Ordering::SeqCst), 6);
    Ok(())
}

/// The lost-201 case: the create commits, the client never reads the
/// response, and its retry gets the volume that the first request made.
#[tokio::test]
async fn a_retry_after_a_lost_response_replays_the_volume() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    seed_key(&db, OrgId::from_uuid(SEED_ORG_ID), "lost-key", false).await?;
    let store = TestStore::new(StoreKind::Postgres, &db);
    let app = build_app(&db, EnabledOrgs::All, Some(store.clone()), false).await?;
    let request = Request::builder()
        .method(Method::POST)
        .uri("/v1/volumes")
        .header(header::AUTHORIZATION, "Bearer lost-key")
        .header("idempotency-key", "lost-1")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(r#"{"limit_mib":51200}"#))?;
    drop(app.oneshot(request).await);
    let created: Vec<Uuid> = sqlx::query_scalar(sql!("SELECT id FROM volumes"))
        .fetch_all(&db.pool)
        .await?;
    assert_eq!(created.len(), 1);
    // The record that the create committed holds what the lost response said.
    let Stored { record, .. } = store.find(OrgId::from_uuid(SEED_ORG_ID), "lost-1").await;
    assert_eq!(record.id.as_uuid(), created[0]);

    // The retry reaches a service that was rebuilt since.
    let store = TestStore::new(StoreKind::Postgres, &db);
    let app = build_app(&db, EnabledOrgs::All, Some(store.clone()), false).await?;
    let (status, _, retry) = post(&app, Some("lost-key"), "lost-1", &[]).await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(
        retry,
        json!({
            "id": record.id.to_string(),
            "created_by": record.created_by,
            "limit_mib": record.limit_mib,
            "lifetime": "sandbox",
            "state": "available",
            "failure_reason": null,
            "latest_operation_id": null,
            "attachments": [],
            "created_at": record.created_at.format(&Rfc3339).expect("rfc3339"),
        })
    );
    assert_eq!(store.create_calls.load(Ordering::SeqCst), 1);
    assert_eq!(counts(&db.pool).await, (1, 1));
    Ok(())
}

/// The advisory lock that a create over HTTP waits for, for the seed org and
/// the key `lock-1`. Do not update the literal: a changed value splits one
/// key's writers across locks during a deploy.
#[tokio::test]
async fn a_create_waits_for_the_pinned_advisory_lock() -> TestDbResult<()> {
    const LOCK_KEY: i64 = 2_558_539_452_018_062_183;
    let db = pg_test_db().await?;
    seed_key(&db, OrgId::from_uuid(SEED_ORG_ID), "lock-key", false).await?;
    let store = TestStore::new(StoreKind::Postgres, &db);
    let app = build_app(&db, EnabledOrgs::All, Some(store.clone()), false).await?;

    // The holder and the polls stay off the pool that the create uses.
    let side = PgPool::connect(&db.database_url).await?;
    let mut holder = side.begin().await?;
    sqlx::query(sql!("SELECT pg_advisory_xact_lock($1)"))
        .bind(LOCK_KEY)
        .execute(&mut *holder)
        .await?;
    let create = tokio::spawn(async move { post(&app, Some("lock-key"), "lock-1", &[]).await });
    // A request for the lock that is not granted. pg_locks shows a bigint key
    // as its high half, its low half and the number 1.
    let waiting = sql!(
        "SELECT COUNT(*) FROM pg_locks
         WHERE locktype = 'advisory' AND NOT granted AND objsubid = 1
           AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
           AND classid::BIGINT = ($1::BIGINT >> 32) & 4294967295
           AND objid::BIGINT = $1::BIGINT & 4294967295"
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    let seen = loop {
        if create.is_finished() {
            break Err("the create finished without waiting for the lock".to_owned());
        }
        let requests = sqlx::query_scalar::<_, i64>(waiting).bind(LOCK_KEY);
        match requests.fetch_one(&side).await {
            Ok(1) => break Ok(()),
            Ok(_) if std::time::Instant::now() < deadline => {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            Ok(_) => break Err("no waiting request for the lock was seen".to_owned()),
            Err(error) => break Err(error.to_string()),
        }
    };
    // The holder ends before any assert, so a failure leaves no blocked request.
    holder.rollback().await?;
    let (status, _, _) = create.await.expect("create task");
    assert_eq!(seen, Ok(()), "lock key {LOCK_KEY}");
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(store.create_calls.load(Ordering::SeqCst), 1);
    assert_eq!(counts(&db.pool).await, (1, 1));
    Ok(())
}

/// The two inserts are one transaction: when the second fails after the first
/// ran, neither table keeps a row, and a retry with the same key creates.
#[tokio::test]
async fn a_failure_between_the_two_inserts_leaves_no_rows() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    // A sequence keeps its value through a rollback, so it shows that the
    // volume insert ran before the record insert failed.
    sqlx::raw_sql(sql!(
        "CREATE SEQUENCE volume_inserts;
         CREATE FUNCTION count_volume_insert() RETURNS trigger LANGUAGE plpgsql AS
             $$ BEGIN PERFORM nextval('volume_inserts'); RETURN NEW; END $$;
         CREATE TRIGGER count_volume_insert AFTER INSERT ON volumes
             FOR EACH ROW EXECUTE FUNCTION count_volume_insert();
         CREATE FUNCTION refuse_record() RETURNS trigger LANGUAGE plpgsql AS
             $$ BEGIN RAISE EXCEPTION 'injected failure'; END $$;
         CREATE TRIGGER refuse_record BEFORE INSERT ON public_idempotency_records
             FOR EACH ROW EXECUTE FUNCTION refuse_record();"
    ))
    .execute(&db.pool)
    .await?;
    let store = store(&db);
    assert_eq!(
        store.create_volume(local_input("between-1", 4096)).await,
        Err(VolumeStoreError::ServiceUnavailable)
    );
    let volume_inserts = sql!("SELECT last_value, is_called FROM volume_inserts");
    let ran: (i64, bool) = sqlx::query_as(volume_inserts).fetch_one(&db.pool).await?;
    assert_eq!(ran, (1, true));
    assert_eq!(counts(&db.pool).await, (0, 0));

    sqlx::raw_sql(sql!(
        "DROP TRIGGER refuse_record ON public_idempotency_records"
    ))
    .execute(&db.pool)
    .await?;
    let retry = store.create_volume(local_input("between-1", 4096)).await;
    assert_eq!(retry.map(|volume| volume.limit_mib), Ok(4096));
    assert_eq!(counts(&db.pool).await, (1, 1));
    Ok(())
}

/// A record expires exactly 24 hours after its create. One minute before
/// that it still replays; at 24 hours the same request creates a new volume,
/// and the first volume stays.
#[tokio::test]
async fn a_key_replays_until_exactly_24_hours_after_the_create() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let store = store(&db);
    let first = store
        .create_volume(local_input("expiry-1", 4096))
        .await
        .expect("created");
    // Move the record into the past, as if that much time had gone by.
    let age = async |by: &str| {
        sqlx::query(sql!(
            "UPDATE public_idempotency_records
             SET created_at = created_at - $1::INTERVAL, expires_at = expires_at - $1::INTERVAL"
        ))
        .bind(by)
        .execute(&db.pool)
        .await
    };
    let expiry = sql!(
        "SELECT r.expires_at - v.created_at = $2::INTERVAL
         FROM public_idempotency_records r, volumes v WHERE v.id = $1"
    );
    let expires_after = async |volume: &VolumeRecord, after: &str| {
        sqlx::query_scalar::<_, bool>(expiry)
            .bind(volume.id.as_uuid())
            .bind(after)
            .fetch_one(&db.pool)
            .await
    };
    assert!(expires_after(&first, "24 hours").await?);

    age("23 hours 59 minutes").await?;
    assert!(expires_after(&first, "1 minute").await?);
    let replay = store.create_volume(local_input("expiry-1", 4096)).await;
    assert_eq!(replay, Ok(first.clone()));
    assert_eq!(counts(&db.pool).await, (1, 1));

    age("1 minute").await?;
    assert!(expires_after(&first, "0 seconds").await?);
    let second = store
        .create_volume(local_input("expiry-1", 4096))
        .await
        .expect("created");
    assert_ne!(second.id, first.id);
    assert!(expires_after(&second, "24 hours").await?);
    assert_eq!(counts(&db.pool).await, (2, 1));
    Ok(())
}

/// A record that this release cannot read, and a size that the table cannot
/// hold, are refused as unavailable. Neither stores anything.
#[tokio::test]
async fn an_unreadable_record_or_an_unusable_size_is_unavailable() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let store = store(&db);
    let unavailable = Err(VolumeStoreError::ServiceUnavailable);
    assert_eq!(
        store.create_volume(local_input("size-1", u64::MAX)).await,
        unavailable
    );
    assert_eq!(counts(&db.pool).await, (0, 0));

    let first = store.create_volume(local_input("version-1", 4096)).await;
    assert_eq!(first.map(|volume| volume.limit_mib), Ok(4096));
    let newer = sqlx::query(sql!(
        "UPDATE public_idempotency_records
         SET response_json = jsonb_set(response_json, '{version}', '2')"
    ))
    .execute(&db.pool)
    .await?;
    assert_eq!(newer.rows_affected(), 1);
    assert_eq!(
        store.create_volume(local_input("version-1", 4096)).await,
        unavailable
    );
    assert_eq!(counts(&db.pool).await, (1, 1));
    Ok(())
}

/// A size outside `1..=MAX_VOLUME_MIB` is refused by the volume insert, as
/// unavailable. It stores no volume and no record, so the same key then
/// creates with a size in the range.
#[tokio::test]
async fn a_size_outside_the_range_is_unavailable_and_stores_nothing() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let store = store(&db);
    for (key, limit_mib) in [("range-zero", 0), ("range-over", MAX_VOLUME_MIB + 1)] {
        assert_eq!(
            store.create_volume(local_input(key, limit_mib)).await,
            Err(VolumeStoreError::ServiceUnavailable),
            "{limit_mib} MiB"
        );
        assert_eq!(counts(&db.pool).await, (0, 0), "{limit_mib} MiB");
    }
    for (key, limit_mib) in [("range-zero", 1), ("range-over", MAX_VOLUME_MIB)] {
        let created = store.create_volume(local_input(key, limit_mib)).await;
        assert_eq!(created.map(|volume| volume.limit_mib), Ok(limit_mib));
    }
    assert_eq!(counts(&db.pool).await, (2, 2));
    Ok(())
}

/// A volume insert that the database refuses is unavailable, not a conflict,
/// and stores nothing. The user has no row; only that insert reads the user.
#[tokio::test]
async fn a_refused_volume_insert_is_unavailable_and_stores_nothing() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let mut input = local_input("refused-1", 4096);
    input.owner_user_id = UserId::from_uuid(Uuid::now_v7());
    assert_eq!(
        store(&db).create_volume(input).await,
        Err(VolumeStoreError::ServiceUnavailable)
    );
    assert_eq!(counts(&db.pool).await, (0, 0));
    Ok(())
}

/// What a read of a volume that the store just created for a user must
/// return.
fn available(record: VolumeRecord, owner_user_id: UserId) -> Option<StoredVolume> {
    Some(StoredVolume {
        record,
        owner_user_id,
        state: VolumeState::Available {
            latest_operation_id: None,
        },
    })
}

/// A row whose owner cannot be told is unavailable, not a volume of a local
/// owner: a federated user in an organization that has no upstream id.
#[tokio::test]
async fn a_read_of_a_federated_user_in_a_local_organization_is_unavailable() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let store = store(&db);
    let org_id = OrgId::from_uuid(SEED_ORG_ID);
    let user = users::upsert_federated_user(
        &db.pool,
        users::FederatedUser {
            proposed_id: UserId::new(),
            proposed_email: "misplaced@space.invalid",
            display_name: "Misplaced",
            org_id,
            upstream_issuer: "test-issuer",
            upstream_subject_id: "subject-7",
        },
    )
    .await?;
    let mut input = local_input("read-misplaced", 4096);
    input.owner_user_id = user.id;
    let created = store.create_volume(input).await.expect("created");
    store.get_volume(org_id, created.id).await.unwrap_err();

    // The same organization still reads the volume of its local user.
    let local = store.create_volume(local_input("read-placed", 4096)).await;
    let local = local.expect("created");
    let read = store.get_volume(org_id, local.id).await;
    let seed_user = UserId::from_uuid(SEED_USER_ID);
    assert_eq!(read.expect("read"), available(local, seed_user));
    Ok(())
}

/// A federated owner that the owner types refuse is unavailable too. An
/// insert takes any text of 1 to 128 characters; the types also refuse a
/// control character. Each case but the first has one such column.
#[tokio::test]
async fn a_read_of_an_owner_that_its_types_refuse_is_unavailable() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let store = store(&db);
    for (issuer, upstream_org, subject, reads) in [
        ("issuer", "org-0", "subject", true),
        ("a\tb", "org-1", "subject", false),
        ("issuer", "a\tb", "subject", false),
        ("issuer", "org-3", "a\tb", false),
    ] {
        let (org, user) = (Uuid::now_v7(), Uuid::now_v7());
        let insert = sqlx::query(sql!(
            "WITH org AS (
                 INSERT INTO organizations (id, name, slug, owner_source, upstream_issuer,
                                            upstream_org_id)
                 VALUES ($1, 'refused', $1::text, 'federated_identity', 'issuer', $4))
             INSERT INTO users (id, email, password_hash, display_name, org_id, role,
                                owner_source, upstream_issuer, upstream_subject_id)
             VALUES ($2, $2::text, 'unused', 'refused', $1, 'member', 'federated_identity', $3, $5)"
        ));
        let insert = insert.bind(org).bind(user).bind(issuer).bind(upstream_org);
        insert.bind(subject).execute(&db.pool).await?;
        let mut input = local_input(upstream_org, 4096);
        (input.org_id, input.owner_user_id) = (OrgId::from_uuid(org), UserId::from_uuid(user));
        let created = store.create_volume(input).await.expect("created");
        let read = store.get_volume(created.org_id, created.id).await;
        assert_eq!(read.is_ok(), reads, "{upstream_org:?}");
    }
    Ok(())
}

/// A local user in an organization that has an upstream id is a local owner:
/// the source is the user's, not the organization's. The first case of the
/// test above is the control, a federated user in such an organization.
#[tokio::test]
async fn a_read_of_a_local_user_in_a_federated_organization_is_a_local_owner() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let store = store(&db);
    let (org, user) = (Uuid::now_v7(), Uuid::now_v7());
    let insert = sqlx::query(sql!(
        "WITH org AS (
             INSERT INTO organizations (id, name, slug, owner_source, upstream_issuer,
                                        upstream_org_id)
             VALUES ($1, 'federated', $1::text, 'federated_identity', 'issuer', 'upstream-org'))
         INSERT INTO users (id, email, password_hash, display_name, org_id, role)
         VALUES ($2, $2::text, 'unused', 'local', $1, 'member')"
    ));
    insert.bind(org).bind(user).execute(&db.pool).await?;
    let mut input = local_input("read-local", 4096);
    (input.org_id, input.owner_user_id) = (OrgId::from_uuid(org), UserId::from_uuid(user));
    let created = store.create_volume(input).await.expect("created");
    assert_eq!(created.owner, VolumeOwner::Local);
    let read = store.get_volume(created.org_id, created.id).await;
    assert_eq!(
        read.expect("read"),
        available(created, UserId::from_uuid(user))
    );
    Ok(())
}

/// A read over HTTP on the real store: the store hides a volume from 720
/// hours by the database clock, and the handler adds no rule. One minute
/// short of 720 hours the volume reads 200. At exactly 720 hours it reads the
/// 404 of an unknown id, while its row is still in the table. The exact
/// second is the store's test, `every_verb_expires_a_volume_at_exactly_720_hours`
/// in `pplx-space-volume-store`: one transaction there seeds and reads, which
/// a read over HTTP cannot do.
#[tokio::test]
async fn an_http_read_hides_a_volume_from_720_hours_by_the_database_clock() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    seed_key(&db, OrgId::from_uuid(SEED_ORG_ID), "age-key", false).await?;
    let store = TestStore::new(StoreKind::Postgres, &db);
    let app = build_app(&db, EnabledOrgs::All, Some(store.clone()), false).await?;
    let (status, _, created) = post(&app, Some("age-key"), "age-1", &[]).await;
    assert_eq!(status, StatusCode::CREATED);
    let id: PublicVolumeId = created["id"].as_str().unwrap().parse().unwrap();
    let rid = [("x-request-id", "req-volume-age")];
    let read = async |id: PublicVolumeId| {
        let path = format!("/v1/volumes/{id}");
        let (status, _, body) =
            send(&app, Method::GET, &path, Some("age-key"), None, &rid, None).await;
        (status, body)
    };
    let missing = read(PublicVolumeId::new()).await;
    assert_eq!(missing.0, StatusCode::NOT_FOUND);
    // Give the row an age of 720 hours less `short_by`, by the database clock.
    let age = async |short_by: &str| {
        sqlx::query(sql!(
            "UPDATE volumes SET created_at = now() - INTERVAL '720 hours' + $1::INTERVAL"
        ))
        .bind(short_by)
        .execute(&db.pool)
        .await
    };

    assert_eq!(age("1 minute").await?.rows_affected(), 1);
    let (status, body) = read(id).await;
    assert_eq!(status, StatusCode::OK);
    let mut expected = created.clone();
    expected["created_at"] = body["created_at"].clone();
    assert_eq!(body, expected);
    assert_ne!(body["created_at"], created["created_at"]);

    assert_eq!(age("0 seconds").await?.rows_affected(), 1);
    assert_eq!(read(id).await, missing);
    assert_eq!(counts(&db.pool).await, (1, 1));
    Ok(())
}

/// Give a volume row another user and leave its organization as it is. No
/// create writes a row whose user is of another organization, and the table
/// does not forbid one.
async fn set_user_of_row(
    db: &TestDb,
    volume: &Value,
    from: UserId,
    to: UserId,
) -> TestDbResult<()> {
    let id: PublicVolumeId = volume["id"].as_str().unwrap().parse().unwrap();
    let update = sqlx::query(sql!(
        "UPDATE volumes SET user_id = $1 WHERE id = $2 AND user_id = $3"
    ));
    let update = update.bind(to).bind(id.as_uuid()).bind(from);
    assert_eq!(update.execute(&db.pool).await?.rows_affected(), 1);
    Ok(())
}

/// The user of the `volumes` row of a volume.
async fn user_of_row(pool: &PgPool, id: PublicVolumeId) -> TestDbResult<UserId> {
    let user = sqlx::query_scalar(sql!("SELECT user_id FROM volumes WHERE id = $1"));
    Ok(user.bind(id.as_uuid()).fetch_one(pool).await?)
}

/// The route's answer for a row with the organization of the user in A and
/// with the user in B: the user in A reads it as the 404 of an unknown id,
/// on GET and HEAD under both prefixes. The store's `volume_by_id` returns
/// no row whose user is of another organization, so the store alone gives
/// this answer on the Postgres store. The route's own check of the row's
/// user has its test on the in-memory store, in the parent module:
/// `a_read_with_an_asserted_owner_hides_a_row_of_another_user_that_the_store_returns`.
/// Each read calls the store once.
#[tokio::test]
async fn a_federated_read_of_a_row_of_the_same_subject_in_another_organization_reads_as_an_unknown_id()
-> TestDbResult<()> {
    let db = pg_test_db().await?;
    let (store, app) = app_under_both_prefixes(&db, StoreKind::Postgres).await?;
    let (volume, user_a, user_b) = one_subject_in_two_organizations(&db, &app).await?;
    let caller = subject_of(UPSTREAM_ORG_A);
    let unknown = PublicVolumeId::new().to_string();
    let (missing, store_calls) = read_each_way(&app, &store, "asserting", &caller, &unknown).await;
    for (status, _) in &missing {
        assert_eq!(*status, StatusCode::NOT_FOUND);
    }
    assert_eq!(store_calls, [1; 4]);

    set_user_of_row(&db, &volume, user_a, user_b).await?;
    let id = volume["id"].as_str().unwrap();
    let (read, store_calls) = read_each_way(&app, &store, "asserting", &caller, id).await;
    assert_eq!(read, missing);
    assert_eq!(store_calls, [1; 4]);
    Ok(())
}

/// The control of the test above, with the row as the create wrote it: the
/// asserted owner that created a volume reads it, on GET and HEAD under both
/// prefixes, with one store call for each read.
#[tokio::test]
async fn a_federated_read_by_the_asserted_owner_that_created_the_volume_is_200() -> TestDbResult<()>
{
    let db = pg_test_db().await?;
    let (store, app) = app_under_both_prefixes(&db, StoreKind::Postgres).await?;
    let (volume, _, _) = one_subject_in_two_organizations(&db, &app).await?;
    let caller = subject_of(UPSTREAM_ORG_A);
    let id = volume["id"].as_str().unwrap();
    let (read, store_calls) = read_each_way(&app, &store, "asserting", &caller, id).await;
    assert_eq!(read, shown_each_way(&volume));
    assert_eq!(store_calls, [1; 4]);
    Ok(())
}

/// The key of a local user creates a volume in the seed organization, and
/// the key of a second local user of that organization is made. Returns the
/// volume, as created.
async fn a_volume_of_another_local_user(db: &TestDb, app: &Router) -> TestDbResult<Value> {
    let org = OrgId::from_uuid(SEED_ORG_ID);
    let first = seed_key(db, org, "first", false).await?;
    let second = seed_key(db, org, "second", false).await?;
    assert_ne!(first, second);
    let (status, _, volume) = post(app, Some("first"), "of-first", &[]).await;
    assert_eq!(status, StatusCode::CREATED);
    let id: PublicVolumeId = volume["id"].as_str().unwrap().parse().unwrap();
    let user: UserId = sqlx::query_scalar(sql!("SELECT user_id FROM volumes WHERE id = $1"))
        .bind(id.as_uuid())
        .fetch_one(&db.pool)
        .await?;
    assert_eq!(user, first);
    Ok(volume)
}

/// A read with no asserted owner is scoped to the organization and not to
/// the user. A local user reads the volume of another local user of its
/// organization, and a local user of another organization reads it as the
/// 404 of an unknown id, on GET and HEAD under both prefixes. Each read calls
/// the store once.
#[tokio::test]
async fn a_local_read_shows_a_volume_to_another_user_of_its_organization_and_to_no_other_organization()
-> TestDbResult<()> {
    let db = pg_test_db().await?;
    let (store, app) = app_under_both_prefixes(&db, StoreKind::Postgres).await?;
    let volume = a_volume_of_another_local_user(&db, &app).await?;
    let other_org = OrgId::from_uuid(Uuid::from_u128(2));
    seed_key(&db, other_org, "outside", false).await?;
    let rid = [("x-request-id", "req-volume-local")];
    let id = volume["id"].as_str().unwrap();
    let (read, store_calls) = read_each_way(&app, &store, "second", &rid, id).await;
    assert_eq!(read, shown_each_way(&volume));
    assert_eq!(store_calls, [1; 4]);

    let unknown = PublicVolumeId::new().to_string();
    let (missing, store_calls) = read_each_way(&app, &store, "outside", &rid, &unknown).await;
    for (status, _) in &missing {
        assert_eq!(*status, StatusCode::NOT_FOUND);
    }
    assert_eq!(store_calls, [1; 4]);
    let (read, store_calls) = read_each_way(&app, &store, "outside", &rid, id).await;
    assert_eq!(read, missing);
    assert_eq!(store_calls, [1; 4]);
    Ok(())
}

/// Wait until `count` sessions of this database wait for a lock, seen from
/// `side`. At the bound of 30 s, `Err` says how many waited.
async fn lock_waiters(side: &PgPool, count: i64) -> Result<(), String> {
    let waiting = sql!(
        "SELECT COUNT(*) FROM pg_stat_activity
         WHERE datname = current_database() AND wait_event_type = 'Lock'"
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        match sqlx::query_scalar::<_, i64>(waiting).fetch_one(side).await {
            Ok(seen) if seen == count => return Ok(()),
            Ok(seen) if std::time::Instant::now() >= deadline => {
                return Err(format!("{seen} sessions waited for a lock, not {count}"));
            }
            Ok(_) => tokio::time::sleep(std::time::Duration::from_millis(10)).await,
            Err(error) => return Err(error.to_string()),
        }
    }
}

/// An app on the Postgres store with one volume of the key `key`: the store,
/// the app, the 201 body of the create and the id of the volume. Four
/// connections: a request that waits for a lock keeps one.
async fn app_with_a_volume(
    db: &TestDb,
    key: &str,
    idempotency_key: &str,
) -> TestDbResult<(Arc<TestStore>, Router, Value, PublicVolumeId)> {
    seed_key(db, OrgId::from_uuid(SEED_ORG_ID), key, false).await?;
    let store = TestStore::new(StoreKind::Postgres, db);
    let app = build_app(db, EnabledOrgs::All, Some(store.clone()), false).await?;
    let (status, _, created) = post(&app, Some(key), idempotency_key, &[]).await;
    assert_eq!(status, StatusCode::CREATED);
    let id = created["id"].as_str().unwrap().parse().unwrap();
    Ok((store, app, created, id))
}

/// A request on the item of a volume with a fixed request id, so that two
/// error bodies can be compared whole.
async fn item(app: &Router, method: Method, key: &str, id: PublicVolumeId) -> (StatusCode, Value) {
    let path = format!("/v1/volumes/{id}");
    let rid = [("x-request-id", "req-volume-delete")];
    let (status, _, body) = send(app, method, &path, Some(key), None, &rid, None).await;
    (status, body)
}

/// A delete over HTTP deletes the `volumes` row and keeps the record of the
/// create in its table. Until the record is 24 hours old, a retry with the
/// same key answers the first 201 and inserts nothing. After that, the key
/// creates a new volume.
#[tokio::test]
async fn an_http_delete_removes_the_row_and_keeps_the_record_of_the_create() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let key = "delete-key";
    let (store, app, created, id) = app_with_a_volume(&db, key, "delete-1").await?;
    let missing = item(&app, Method::GET, key, PublicVolumeId::new()).await;
    assert_eq!(missing.0, StatusCode::NOT_FOUND);
    assert_eq!(counts(&db.pool).await, (1, 1));

    assert_eq!(
        item(&app, Method::DELETE, key, id).await,
        (StatusCode::NO_CONTENT, Value::Null)
    );
    assert_eq!(store.delete_calls.load(Ordering::SeqCst), 1);
    assert_eq!(counts(&db.pool).await, (0, 1));

    let (status, _, replay) = post(&app, Some(key), "delete-1", &[]).await;
    assert_eq!((status, &replay), (StatusCode::CREATED, &created));
    assert_eq!(counts(&db.pool).await, (0, 1));
    assert_eq!(item(&app, Method::GET, key, id).await, missing);

    // Move the record into the past, as if 24 hours had gone by.
    let aged = sqlx::query(sql!(
        "UPDATE public_idempotency_records
         SET created_at = created_at - $1::INTERVAL, expires_at = expires_at - $1::INTERVAL"
    ))
    .bind("24 hours")
    .execute(&db.pool)
    .await?;
    assert_eq!(aged.rows_affected(), 1);
    let (status, _, second) = post(&app, Some(key), "delete-1", &[]).await;
    assert_eq!(status, StatusCode::CREATED);
    assert_ne!(second["id"], created["id"]);
    assert_eq!(counts(&db.pool).await, (1, 1));
    assert_eq!(item(&app, Method::GET, key, id).await, missing);
    Ok(())
}

/// A volume that is 720 hours old by the database clock and not yet pruned
/// is the 404 of an unknown id for a delete, and its row stays. The handler
/// ends at the read; the store's delete, called alone, refuses the row too.
/// One minute short of 720 hours, the delete deletes.
#[tokio::test]
async fn an_http_delete_of_an_expired_row_is_404_and_leaves_the_row() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let key = "expired-key";
    let (http, app, _, id) = app_with_a_volume(&db, key, "expired-1").await?;
    let missing = item(&app, Method::DELETE, key, PublicVolumeId::new()).await;
    assert_eq!(missing.0, StatusCode::NOT_FOUND);
    // Give the row an age of 720 hours less `short_by`, by the database clock.
    let age = async |short_by: &str| {
        sqlx::query(sql!(
            "UPDATE volumes SET created_at = now() - INTERVAL '720 hours' + $1::INTERVAL"
        ))
        .bind(short_by)
        .execute(&db.pool)
        .await
    };

    assert_eq!(age("0 seconds").await?.rows_affected(), 1);
    assert_eq!(item(&app, Method::DELETE, key, id).await, missing);
    assert_eq!(http.delete_calls.load(Ordering::SeqCst), 0);
    let user = user_of_row(&db.pool, id).await?;
    let direct = store(&db)
        .delete_available_volume(OrgId::from_uuid(SEED_ORG_ID), id, user)
        .await;
    assert!(
        matches!(direct, Err(DeleteVolumeError::NotFound)),
        "{direct:?}"
    );
    assert_eq!(counts(&db.pool).await, (1, 1));

    assert_eq!(age("1 minute").await?.rows_affected(), 1);
    assert_eq!(
        item(&app, Method::DELETE, key, id).await,
        (StatusCode::NO_CONTENT, Value::Null)
    );
    assert_eq!(http.delete_calls.load(Ordering::SeqCst), 1);
    assert_eq!(counts(&db.pool).await, (0, 1));
    Ok(())
}

/// Two deletes of one volume that overlap: both pass the read, then both
/// wait for the row, which another session holds. When it lets go, one
/// deletes and answers 204. The other finds no row and answers the 404 of an
/// unknown id. The in-memory store cannot overlap two requests.
#[tokio::test]
async fn two_http_deletes_racing_on_one_volume_delete_it_once() -> TestDbResult<()> {
    let db = pplx_space_db_test_fixtures::pg_test_db_with_max_connections(4).await?;
    let key = "race-key";
    let (store, app, _, id) = app_with_a_volume(&db, key, "race-1").await?;
    let missing = item(&app, Method::DELETE, key, PublicVolumeId::new()).await;
    assert_eq!(missing.0, StatusCode::NOT_FOUND);

    // The holder and the polls stay off the pool that the requests use.
    let side = PgPool::connect(&db.database_url).await?;
    let mut holder = side.begin().await?;
    sqlx::query(sql!("SELECT id FROM volumes WHERE id = $1 FOR UPDATE"))
        .bind(id.as_uuid())
        .execute(&mut *holder)
        .await?;
    // The holder ends before any assert, so a failure leaves no blocked request.
    let release = async {
        let seen = lock_waiters(&side, 2).await;
        (seen, holder.rollback().await)
    };
    let (first, second, (seen, released)) = tokio::join!(
        item(&app, Method::DELETE, key, id),
        item(&app, Method::DELETE, key, id),
        release,
    );
    released?;
    assert_eq!(seen, Ok(()));
    let (won, lost) = if first.0 == StatusCode::NO_CONTENT {
        (first, second)
    } else {
        (second, first)
    };
    assert_eq!(won, (StatusCode::NO_CONTENT, Value::Null));
    assert_eq!(lost, missing);
    assert_eq!(store.delete_calls.load(Ordering::SeqCst), 2);
    assert_eq!(counts(&db.pool).await, (0, 1));
    Ok(())
}

/// A delete that passes the read and then waits for the row, while another
/// session changes the `created_at` of the row to 720 hours ago and commits.
/// The delete applies the expiry rule to the row it gets: it deletes nothing
/// and answers the 404 of an unknown id. Only the database clock and a real
/// row lock show this.
///
/// The concurrent change of `created_at` is what expires the row here. The
/// rule compares `created_at` with the database's `now()`, which is the
/// start time of the delete's transaction and stays the same while the
/// delete waits. So this test does not show a row that gets 720 hours old
/// only by the time that passes during the wait.
#[tokio::test]
async fn an_http_delete_that_waits_while_a_concurrent_change_of_created_at_expires_the_row_is_404_and_leaves_the_row()
-> TestDbResult<()> {
    let db = pplx_space_db_test_fixtures::pg_test_db_with_max_connections(4).await?;
    let key = "late-key";
    let (store, app, _, id) = app_with_a_volume(&db, key, "late-1").await?;
    let missing = item(&app, Method::DELETE, key, PublicVolumeId::new()).await;
    assert_eq!(missing.0, StatusCode::NOT_FOUND);

    let side = PgPool::connect(&db.database_url).await?;
    let mut holder = side.begin().await?;
    sqlx::query(sql!("SELECT id FROM volumes WHERE id = $1 FOR UPDATE"))
        .bind(id.as_uuid())
        .execute(&mut *holder)
        .await?;
    // The holder ends before any assert, so a failure leaves no blocked request.
    let expire = async {
        let seen = lock_waiters(&side, 1).await;
        let aged = sqlx::query(sql!(
            "UPDATE volumes SET created_at = now() - INTERVAL '720 hours' WHERE id = $1"
        ))
        .bind(id.as_uuid())
        .execute(&mut *holder)
        .await;
        (seen, aged, holder.commit().await)
    };
    let (late, (seen, aged, committed)) = tokio::join!(item(&app, Method::DELETE, key, id), expire);
    committed?;
    assert_eq!(seen, Ok(()));
    assert_eq!(aged?.rows_affected(), 1);
    assert_eq!(late, missing);
    assert_eq!(store.delete_calls.load(Ordering::SeqCst), 1);
    assert_eq!(counts(&db.pool).await, (1, 1));
    Ok(())
}

/// A delete that passes the read and then waits for the row, while another
/// session gives the row another user of the organization and commits. The
/// delete reads the user of the row again under its lock on the row. The row
/// is not the one that the request was authorized against: the delete
/// deletes nothing and answers the 404 of an unknown id. A second delete
/// reads the row as it is now and deletes it: the volume has no owner, so
/// any key of the organization may. No production path changes the user of
/// a row, so the test does it in SQL.
#[tokio::test]
async fn an_http_delete_that_waits_while_the_row_gets_another_user_is_404_and_leaves_the_row()
-> TestDbResult<()> {
    let db = pplx_space_db_test_fixtures::pg_test_db_with_max_connections(4).await?;
    let key = "moved-key";
    let (store, app, _, id) = app_with_a_volume(&db, key, "moved-1").await?;
    let other = seed_key(&db, OrgId::from_uuid(SEED_ORG_ID), "moved-other", false).await?;
    assert_ne!(user_of_row(&db.pool, id).await?, other);
    let missing = item(&app, Method::DELETE, key, PublicVolumeId::new()).await;
    assert_eq!(missing.0, StatusCode::NOT_FOUND);

    let side = PgPool::connect(&db.database_url).await?;
    let mut holder = side.begin().await?;
    sqlx::query(sql!("SELECT id FROM volumes WHERE id = $1 FOR UPDATE"))
        .bind(id.as_uuid())
        .execute(&mut *holder)
        .await?;
    // The holder ends before any assert, so a failure leaves no blocked request.
    let hand_over = async {
        let seen = lock_waiters(&side, 1).await;
        let moved = sqlx::query(sql!("UPDATE volumes SET user_id = $2 WHERE id = $1"))
            .bind(id.as_uuid())
            .bind(other)
            .execute(&mut *holder)
            .await;
        (seen, moved, holder.commit().await)
    };
    let (late, (seen, moved, committed)) =
        tokio::join!(item(&app, Method::DELETE, key, id), hand_over);
    committed?;
    assert_eq!(seen, Ok(()));
    assert_eq!(moved?.rows_affected(), 1);
    assert_eq!(late, missing);
    assert_eq!(store.delete_calls.load(Ordering::SeqCst), 1);
    assert_eq!(counts(&db.pool).await, (1, 1));
    assert_eq!(user_of_row(&db.pool, id).await?, other);

    assert_eq!(
        item(&app, Method::DELETE, key, id).await,
        (StatusCode::NO_CONTENT, Value::Null)
    );
    assert_eq!(store.delete_calls.load(Ordering::SeqCst), 2);
    assert_eq!(counts(&db.pool).await, (0, 1));
    Ok(())
}

/// The bind state, the sandbox and the failure reason of the `volumes` row
/// of a volume.
async fn bind_of_row(
    pool: &PgPool,
    id: PublicVolumeId,
) -> TestDbResult<(String, Option<Uuid>, Option<String>)> {
    let bind = sqlx::query_as(sql!(
        "SELECT bind_state, bound_sandbox_id, failure_reason FROM volumes WHERE id = $1"
    ));
    Ok(bind.bind(id.as_uuid()).fetch_one(pool).await?)
}

/// Give the `volumes` row of a volume a bind state, a sandbox and a failure
/// reason, and return the number of rows it changed. No production path
/// writes a bind state yet, so the tests do it in SQL.
async fn set_bind_of_row(
    executor: impl sqlx::PgExecutor<'_>,
    id: PublicVolumeId,
    state: &str,
    sandbox: Option<Uuid>,
    reason: Option<&str>,
) -> Result<u64, sqlx::Error> {
    let update = sqlx::query(sql!(
        "UPDATE volumes SET bind_state = $2, bound_sandbox_id = $3, failure_reason = $4
          WHERE id = $1"
    ));
    let update = update.bind(id.as_uuid()).bind(state);
    let done = update.bind(sandbox).bind(reason).execute(executor).await?;
    Ok(done.rows_affected())
}

/// A started sandbox of the user of a volume, with its row, and its id. A
/// bound volume names a sandbox that has its row.
async fn a_sandbox_with_its_row(pool: &PgPool, user: UserId, org_id: OrgId) -> TestDbResult<Uuid> {
    let sandbox = pplx_space_sandbox_model::SandboxId::new();
    let started = pplx_space_sandbox_model::SandboxLifecycle::Started;
    let seed = crate::test_support::SandboxSeed::new(sandbox, user, org_id, started);
    crate::test_support::seed_sandbox(pool, seed).await?;
    Ok(sandbox.as_uuid())
}

/// A row that is not available is the 409 of a volume in use for a delete,
/// with the reason `volume_in_use`, and the row stays as it was. To the
/// database a row is `available` or it is not, so each of the three states
/// of the API and a word that the API does not have answer the same. The
/// store reads the user first: for another user than the row's, it answers
/// `NotFound` for the same row, not `InUse`. Available again, the row is
/// deleted.
#[tokio::test]
async fn an_http_delete_of_a_row_that_is_not_available_is_409_and_leaves_the_row()
-> TestDbResult<()> {
    let db = pg_test_db().await?;
    let key = "bound-key";
    let (http, app, _, id) = app_with_a_volume(&db, key, "bound-1").await?;
    let org_id = OrgId::from_uuid(SEED_ORG_ID);
    let user = user_of_row(&db.pool, id).await?;
    let sandbox = Some(a_sandbox_with_its_row(&db.pool, user, org_id).await?);

    for (state, reason) in [
        ("attaching", None),
        ("attached", None),
        ("failed_bound", Some("mount_failed")),
        ("a_later_word", None),
    ] {
        let set = set_bind_of_row(&db.pool, id, state, sandbox, reason).await?;
        assert_eq!(set, 1, "{state}");
        let bound = bind_of_row(&db.pool, id).await?;
        assert_eq!(bound.0, state);
        let other = store(&db)
            .delete_available_volume(org_id, id, UserId::new())
            .await;
        assert!(
            matches!(other, Err(DeleteVolumeError::NotFound)),
            "{state} {other:?}"
        );
        let direct = store(&db).delete_available_volume(org_id, id, user).await;
        assert!(
            matches!(direct, Err(DeleteVolumeError::InUse)),
            "{state} {direct:?}"
        );
        let calls = http.delete_calls.load(Ordering::SeqCst);
        let (status, error) = item(&app, Method::DELETE, key, id).await;
        assert_eq!(status, StatusCode::CONFLICT, "{state}");
        assert_eq!(error["code"], "conflict");
        assert_eq!(error["message"], "Volume is already reserved or attached.");
        assert_eq!(error["retryable"], false);
        assert_eq!(
            error["details"],
            json!([{"key": "reason", "value": "volume_in_use"}])
        );
        assert_eq!(http.delete_calls.load(Ordering::SeqCst), calls + 1);
        assert_eq!(counts(&db.pool).await, (1, 1));
        assert_eq!(bind_of_row(&db.pool, id).await?, bound, "{state}");
        assert_eq!(user_of_row(&db.pool, id).await?, user);
    }

    let set = set_bind_of_row(&db.pool, id, "available", None, None).await?;
    assert_eq!(set, 1);
    assert_eq!(
        item(&app, Method::DELETE, key, id).await,
        (StatusCode::NO_CONTENT, Value::Null)
    );
    assert_eq!(counts(&db.pool).await, (0, 1));
    Ok(())
}

/// A delete that passes the read and then waits for the row, while another
/// session binds the row to a sandbox and commits. The delete reads the
/// state of the row again under its lock on the row: the volume is in use
/// now, so the delete deletes nothing and answers 409. A check of the state
/// before the lock, or none, would delete a volume that a sandbox has. No
/// production path writes a bind state yet, so the test does it in SQL.
#[tokio::test]
async fn an_http_delete_that_waits_while_the_row_is_bound_is_409_and_leaves_the_row()
-> TestDbResult<()> {
    let db = pplx_space_db_test_fixtures::pg_test_db_with_max_connections(4).await?;
    let key = "late-bound-key";
    let (store, app, _, id) = app_with_a_volume(&db, key, "late-bound-1").await?;
    let org_id = OrgId::from_uuid(SEED_ORG_ID);
    let user = user_of_row(&db.pool, id).await?;
    let sandbox = a_sandbox_with_its_row(&db.pool, user, org_id).await?;

    let side = PgPool::connect(&db.database_url).await?;
    let mut holder = side.begin().await?;
    sqlx::query(sql!("SELECT id FROM volumes WHERE id = $1 FOR UPDATE"))
        .bind(id.as_uuid())
        .execute(&mut *holder)
        .await?;
    // The holder ends before any assert, so a failure leaves no blocked request.
    let hand_over = async {
        let seen = lock_waiters(&side, 1).await;
        let bound = set_bind_of_row(&mut *holder, id, "attaching", Some(sandbox), None).await;
        (seen, bound, holder.commit().await)
    };
    let (late, (seen, bound, committed)) =
        tokio::join!(item(&app, Method::DELETE, key, id), hand_over);
    committed?;
    assert_eq!(seen, Ok(()));
    assert_eq!(bound?, 1);
    assert_eq!(late.0, StatusCode::CONFLICT);
    assert_eq!(
        late.1["details"],
        json!([{"key": "reason", "value": "volume_in_use"}])
    );
    assert_eq!(store.delete_calls.load(Ordering::SeqCst), 1);
    assert_eq!(counts(&db.pool).await, (1, 1));
    assert_eq!(
        bind_of_row(&db.pool, id).await?,
        ("attaching".to_owned(), Some(sandbox), None)
    );
    Ok(())
}

/// The store's delete leaves a row only in a case in which a read finds no
/// volume. So when it removes no row of a volume that the lock read as the
/// caller's and free, the answer is the 404 of an unknown id, with the same
/// body, not the 409 of a volume in use, and the row stays. The store's
/// delete leaves no locked row today, so a trigger of the test's database
/// stands in for one that does: it makes every DELETE on the table remove
/// no row. Without the trigger the same delete removes the row.
#[tokio::test]
async fn an_http_delete_whose_statement_removes_no_row_is_404_and_leaves_the_row()
-> TestDbResult<()> {
    let db = pg_test_db().await?;
    let key = "kept-key";
    let (http, app, _, id) = app_with_a_volume(&db, key, "kept-1").await?;
    let org_id = OrgId::from_uuid(SEED_ORG_ID);
    let user = user_of_row(&db.pool, id).await?;
    let missing = item(&app, Method::DELETE, key, PublicVolumeId::new()).await;
    assert_eq!(missing.0, StatusCode::NOT_FOUND);
    for statement in [
        sql!(
            "CREATE FUNCTION keep_the_row() RETURNS trigger LANGUAGE plpgsql
                 AS 'BEGIN RETURN NULL; END'"
        ),
        sql!(
            "CREATE TRIGGER keep_the_row BEFORE DELETE ON volumes
                FOR EACH ROW EXECUTE FUNCTION keep_the_row()"
        ),
    ] {
        sqlx::query(statement).execute(&db.pool).await?;
    }

    let direct = store(&db).delete_available_volume(org_id, id, user).await;
    assert!(
        matches!(direct, Err(DeleteVolumeError::NotFound)),
        "the store's answer for a free row that its delete left: {direct:?}"
    );
    let other = store(&db)
        .delete_available_volume(org_id, id, UserId::new())
        .await;
    assert!(
        matches!(other, Err(DeleteVolumeError::NotFound)),
        "{other:?}"
    );
    let kept = item(&app, Method::DELETE, key, id).await;
    assert_eq!(
        kept, missing,
        "the HTTP answer for a free row that the delete left"
    );
    assert_eq!(http.delete_calls.load(Ordering::SeqCst), 1);
    assert_eq!(counts(&db.pool).await, (1, 1));
    assert_eq!(
        bind_of_row(&db.pool, id).await?,
        ("available".to_owned(), None, None)
    );

    sqlx::query(sql!("DROP TRIGGER keep_the_row ON volumes"))
        .execute(&db.pool)
        .await?;
    assert_eq!(
        item(&app, Method::DELETE, key, id).await,
        (StatusCode::NO_CONTENT, Value::Null)
    );
    assert_eq!(counts(&db.pool).await, (0, 1));
    Ok(())
}

/// A delete does not take the lock of the idempotency key of the create. A
/// retry of the create waits for that lock while the delete runs and ends.
/// The retry then answers the first 201 from the record, inserts no row, and
/// the volume it names reads 404.
#[tokio::test]
async fn an_http_delete_does_not_wait_for_a_retry_of_the_create() -> TestDbResult<()> {
    let db = pplx_space_db_test_fixtures::pg_test_db_with_max_connections(4).await?;
    let key = "retry-key";
    let (store, app, created, id) = app_with_a_volume(&db, key, "retry-1").await?;
    let missing = item(&app, Method::GET, key, PublicVolumeId::new()).await;
    assert_eq!(missing.0, StatusCode::NOT_FOUND);
    let lock = idempotency::advisory_lock_key(
        "native",
        &IdempotencyKeyRef {
            org_id: OrgId::from_uuid(SEED_ORG_ID),
            method: "POST",
            path_template: "/v1/volumes",
            idempotency_key: "retry-1",
        },
    );

    let side = PgPool::connect(&db.database_url).await?;
    let mut holder = side.begin().await?;
    sqlx::query(sql!("SELECT pg_advisory_xact_lock($1)"))
        .bind(lock)
        .execute(&mut *holder)
        .await?;
    let retry_app = app.clone();
    let retry =
        tokio::spawn(async move { post(&retry_app, Some("retry-key"), "retry-1", &[]).await });
    let seen = lock_waiters(&side, 1).await;
    let deleted = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        item(&app, Method::DELETE, key, id),
    )
    .await;
    let rows = counts(&db.pool).await;
    // The holder ends before any assert, so a failure leaves no blocked request.
    holder.rollback().await?;
    let (status, _, replay) = retry.await.expect("retry task");
    assert_eq!(seen, Ok(()));
    assert_eq!(deleted, Ok((StatusCode::NO_CONTENT, Value::Null)));
    assert_eq!(rows, (0, 1));
    assert_eq!((status, &replay), (StatusCode::CREATED, &created));
    assert_eq!(store.create_calls.load(Ordering::SeqCst), 2);
    assert_eq!(counts(&db.pool).await, (0, 1));
    assert_eq!(item(&app, Method::GET, key, id).await, missing);
    Ok(())
}

/// A delete that fails in the database: a trigger refuses the delete of a
/// `volumes` row. The request reads the volume, calls the store's delete
/// once, and answers the 503 that a client may retry. No row changes, and a
/// read still answers 200. With the trigger dropped, the same delete answers
/// 204 and the row is gone. The in-memory store has this answer through a
/// hook; only here does the statement of the Postgres store fail.
#[tokio::test]
async fn an_http_delete_that_the_database_refuses_is_503_and_leaves_the_row() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let key = "refusal-key";
    let (store, app, created, id) = app_with_a_volume(&db, key, "refusal-1").await?;
    // Each test has its own database, so the trigger refuses no other test.
    sqlx::raw_sql(sql!(
        "CREATE FUNCTION refuse_volume_delete() RETURNS trigger LANGUAGE plpgsql AS
             $$ BEGIN RAISE EXCEPTION 'injected failure'; END $$;
         CREATE TRIGGER refuse_volume_delete BEFORE DELETE ON volumes
             FOR EACH ROW EXECUTE FUNCTION refuse_volume_delete();"
    ))
    .execute(&db.pool)
    .await?;
    assert_eq!(counts(&db.pool).await, (1, 1));
    let reads = store.get_calls.load(Ordering::SeqCst);

    let (status, error) = item(&app, Method::DELETE, key, id).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(error["code"], "service_unavailable");
    assert_eq!(error["message"], "Storage temporarily unavailable.");
    assert_eq!(error["retryable"], true);
    assert_eq!(store.get_calls.load(Ordering::SeqCst), reads + 1);
    assert_eq!(store.delete_calls.load(Ordering::SeqCst), 1);
    assert_eq!(counts(&db.pool).await, (1, 1));
    assert_eq!(
        item(&app, Method::GET, key, id).await,
        (StatusCode::OK, created)
    );

    sqlx::raw_sql(sql!("DROP TRIGGER refuse_volume_delete ON volumes"))
        .execute(&db.pool)
        .await?;
    assert_eq!(
        item(&app, Method::DELETE, key, id).await,
        (StatusCode::NO_CONTENT, Value::Null)
    );
    assert_eq!(store.delete_calls.load(Ordering::SeqCst), 2);
    assert_eq!(counts(&db.pool).await, (0, 1));
    Ok(())
}

/// The service does not use the Postgres store yet: the state it builds for
/// production has no volume store, so the route stays absent.
#[tokio::test]
async fn the_service_state_has_no_volume_store() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let state = AppState::from_pool(db.pool.clone()).await?;
    assert!(state.volume_store.is_none());
    Ok(())
}

/// Attach the volume of the row `id` to `sandbox`, and leave it attached.
async fn attach_row(
    executor: impl sqlx::PgExecutor<'_>,
    id: PublicVolumeId,
    sandbox: Uuid,
) -> Result<(), sqlx::Error> {
    let insert = sqlx::query(sql!(
        "INSERT INTO volume_attachments (id, volume_id, sandbox_id, access, slot)
         VALUES ($1, $2, $3, 'write', 0)"
    ));
    let insert = insert.bind(Uuid::now_v7()).bind(id.as_uuid());
    insert.bind(sandbox).execute(executor).await.map(|_| ())
}

/// The attachment form of the test above: the row also has an open
/// attachment, and it is deleted once that row is gone.
#[tokio::test]
async fn an_http_delete_of_an_attached_volume_is_409_until_the_attachment_row_is_gone()
-> TestDbResult<()> {
    let db = pg_test_db().await?;
    let key = "bound-key";
    let (http, app, _, id) = app_with_a_volume(&db, key, "bound-1").await?;
    let org_id = OrgId::from_uuid(SEED_ORG_ID);
    let user = user_of_row(&db.pool, id).await?;
    let sandbox_id = a_sandbox_with_its_row(&db.pool, user, org_id).await?;
    attach_row(&db.pool, id, sandbox_id).await?;
    let sandbox = Some(sandbox_id);

    for (state, reason) in [
        ("attaching", None),
        ("attached", None),
        ("failed_bound", Some("mount_failed")),
        ("a_later_word", None),
    ] {
        let set = set_bind_of_row(&db.pool, id, state, sandbox, reason).await?;
        assert_eq!(set, 1, "{state}");
        let bound = bind_of_row(&db.pool, id).await?;
        assert_eq!(bound.0, state);
        let other = store(&db)
            .delete_available_volume(org_id, id, UserId::new())
            .await;
        assert!(
            matches!(other, Err(DeleteVolumeError::NotFound)),
            "{state} {other:?}"
        );
        let direct = store(&db).delete_available_volume(org_id, id, user).await;
        assert!(
            matches!(direct, Err(DeleteVolumeError::InUse)),
            "{state} {direct:?}"
        );
        let calls = http.delete_calls.load(Ordering::SeqCst);
        let (status, error) = item(&app, Method::DELETE, key, id).await;
        assert_eq!(status, StatusCode::CONFLICT, "{state}");
        assert_eq!(error["code"], "conflict");
        assert_eq!(error["message"], "Volume is already reserved or attached.");
        assert_eq!(error["retryable"], false);
        assert_eq!(
            error["details"],
            json!([{"key": "reason", "value": "volume_in_use"}])
        );
        assert_eq!(http.delete_calls.load(Ordering::SeqCst), calls + 1);
        assert_eq!(counts(&db.pool).await, (1, 1));
        assert_eq!(bind_of_row(&db.pool, id).await?, bound, "{state}");
        assert_eq!(user_of_row(&db.pool, id).await?, user);
    }

    let set = set_bind_of_row(&db.pool, id, "available", None, None).await?;
    assert_eq!(set, 1);
    // A closed attachment would still refer to the row and stop its delete.
    sqlx::query(sql!("DELETE FROM volume_attachments WHERE volume_id = $1"))
        .bind(id.as_uuid())
        .execute(&db.pool)
        .await?;
    assert_eq!(
        item(&app, Method::DELETE, key, id).await,
        (StatusCode::NO_CONTENT, Value::Null)
    );
    assert_eq!(counts(&db.pool).await, (0, 1));
    Ok(())
}

/// The attachment form of the waiting delete: the other session also writes
/// an open attachment.
#[tokio::test]
async fn an_http_delete_that_waits_while_the_volume_is_attached_is_409_and_leaves_the_row()
-> TestDbResult<()> {
    let db = pplx_space_db_test_fixtures::pg_test_db_with_max_connections(4).await?;
    let key = "late-bound-key";
    let (store, app, _, id) = app_with_a_volume(&db, key, "late-bound-1").await?;
    let org_id = OrgId::from_uuid(SEED_ORG_ID);
    let user = user_of_row(&db.pool, id).await?;
    let sandbox = a_sandbox_with_its_row(&db.pool, user, org_id).await?;

    let side = PgPool::connect(&db.database_url).await?;
    let mut holder = side.begin().await?;
    sqlx::query(sql!("SELECT id FROM volumes WHERE id = $1 FOR UPDATE"))
        .bind(id.as_uuid())
        .execute(&mut *holder)
        .await?;
    // The holder ends before any assert, so a failure leaves no blocked request.
    let hand_over = async {
        let seen = lock_waiters(&side, 1).await;
        let bound = set_bind_of_row(&mut *holder, id, "attaching", Some(sandbox), None).await;
        let attached = attach_row(&mut *holder, id, sandbox).await;
        (seen, bound, attached, holder.commit().await)
    };
    let (late, (seen, bound, attached, committed)) =
        tokio::join!(item(&app, Method::DELETE, key, id), hand_over);
    committed?;
    assert_eq!(seen, Ok(()));
    assert_eq!(bound?, 1);
    attached?;
    assert_eq!(late.0, StatusCode::CONFLICT);
    assert_eq!(
        late.1["details"],
        json!([{"key": "reason", "value": "volume_in_use"}])
    );
    assert_eq!(store.delete_calls.load(Ordering::SeqCst), 1);
    assert_eq!(counts(&db.pool).await, (1, 1));
    assert_eq!(
        bind_of_row(&db.pool, id).await?,
        ("attaching".to_owned(), Some(sandbox), None)
    );
    Ok(())
}

/// A mount that has ended leaves its row, and that row refers to the volume:
/// the delete answers 409 and does not fail on the reference.
#[tokio::test]
async fn an_http_delete_of_an_old_volume_whose_mount_ended_is_409_and_leaves_the_row()
-> TestDbResult<()> {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let key = "ended-mount-key";
    let (_, app, _, id) = app_with_a_volume(&db, key, "ended-mount-1").await?;
    let org_id = OrgId::from_uuid(SEED_ORG_ID);
    let user = user_of_row(&db.pool, id).await?;
    let sandbox = a_sandbox_with_its_row(&db.pool, user, org_id).await?;
    let insert = sqlx::query(sql!(
        "INSERT INTO sandbox_mounts (id, sandbox_id, path, source_type, volume_id,
                access, operation_id, mounted_at, unmounted_at)
         VALUES ($1, $2, '/data', 'volume', $3, 'write', $4, now(), now())"
    ));
    let insert = insert.bind(Uuid::now_v7()).bind(sandbox).bind(id.as_uuid());
    insert.bind(Uuid::now_v7()).execute(&db.pool).await?;
    sqlx::query(sql!(
        "UPDATE volumes SET created_at = now() - INTERVAL '3650 days' WHERE id = $1"
    ))
    .bind(id.as_uuid())
    .execute(&db.pool)
    .await?;

    let answer = item(&app, Method::DELETE, key, id).await;
    assert_eq!(answer.0, StatusCode::CONFLICT);
    assert_eq!(counts(&db.pool).await, (1, 1));
    Ok(())
}
