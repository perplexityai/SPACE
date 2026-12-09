use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use futures_util::FutureExt;
use futures_util::future::BoxFuture;
use pplx_space_artifact_model::{SnapshotArtifact as SnapshotFile, StorageUri};
use pplx_space_cpu_arch::Arch;
use pplx_space_db_test_fixtures::{
    SEED_ORG_ID, SEED_USER_ID, try_pg_test_db, try_pg_test_db_with_max_connections,
};
use pplx_space_execution_spec::{ExecutionMetadata, HostCpu, SnapshotExecutionMetadata};
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_store::memory_drop::{
    self, CandidateRead, MemoryDropCandidate, MemoryDropRefusal,
};
use pplx_space_snapshot_model::{ArtifactKind, ArtifactOrigin, LocalArtifactId, SnapshotId};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use serde_json::{Value, json};
use sqlx::PgPool;
use time::OffsetDateTime;
use uuid::Uuid;

use super::{
    CommitDisk, CommitOutcome, CopyPlan, MemoryDrop, MemoryDropIneligible, MemoryDropObjects,
    MemoryDropObjectsError, MemoryDropOutcome, Sealed, StoredObject, WrittenDisk, object_key,
    project_disk_metadata,
};

pub(super) const BUCKET: &str = "test-bucket";
pub(super) const PARENT: &str = "suspend_snapshots/00";

fn candidate_at(storage_connection_string: String) -> MemoryDropCandidate {
    MemoryDropCandidate {
        org_id: pplx_space_accounts::OrgId::from_uuid(SEED_ORG_ID),
        pinned_artifact_id: LocalArtifactId::from_uuid(Uuid::now_v7()),
        full_snapshot_id: SnapshotId::from_uuid(Uuid::now_v7()),
        storage_connection_string,
        volume_encryption: false,
        sandbox_content_hash: None,
        snapshot_content_hash: None,
    }
}

/// A candidate whose location is `<parent>/<sandbox>/<snapshot>`, with
/// `parent` empty for a bare prefix.
fn candidate_under(sandbox_id: SandboxId, parent: &str) -> MemoryDropCandidate {
    let mut candidate = candidate_at(String::new());
    let suffix = format!("{sandbox_id}/{}", candidate.full_snapshot_id);
    let key = if parent.is_empty() {
        suffix
    } else {
        format!("{parent}/{suffix}")
    };
    candidate.storage_connection_string = format!("s3://{BUCKET}/{key}?region=us-east-1");
    candidate
}

#[test]
fn the_disk_prefix_replaces_the_attempt_segment_and_keeps_the_rest() {
    let sandbox_id = SandboxId::new();
    for parent in [PARENT, ""] {
        let candidate = candidate_under(sandbox_id, parent);
        let plan = CopyPlan::new(sandbox_id, &candidate).expect("per-attempt prefix");

        let dest = plan.dest.parsed();
        let source = plan.source.parsed();
        assert_eq!(dest.bucket, source.bucket);
        assert_eq!(dest.region, source.region);
        let disk_suffix = format!("{sandbox_id}/{}", plan.disk_snapshot_id);
        let expected = if parent.is_empty() {
            disk_suffix
        } else {
            format!("{parent}/{disk_suffix}")
        };
        assert_eq!(dest.key_prefix, expected);
        assert_ne!(plan.disk_snapshot_id, candidate.full_snapshot_id);
    }
}

#[test]
fn a_location_of_another_shape_has_no_plan() {
    let sandbox_id = SandboxId::new();
    let mut candidate = candidate_under(sandbox_id, PARENT);
    for key in [
        format!("{PARENT}/{sandbox_id}"),
        format!("{PARENT}/{}", candidate.full_snapshot_id),
        format!(
            "{PARENT}/{}/{}",
            SandboxId::new(),
            candidate.full_snapshot_id
        ),
        format!("{PARENT}x{sandbox_id}/{}", candidate.full_snapshot_id),
    ] {
        candidate.storage_connection_string = format!("s3://{BUCKET}/{key}?region=us-east-1");
        assert_eq!(CopyPlan::new(sandbox_id, &candidate), None, "{key}");
    }
    candidate.storage_connection_string = "not a uri".to_string();
    assert_eq!(CopyPlan::new(sandbox_id, &candidate), None);
}

#[test]
fn the_disk_ids_are_fixed_by_the_pinned_artifact() {
    let sandbox_id = SandboxId::new();
    let candidate = candidate_under(sandbox_id, PARENT);
    let first = CopyPlan::new(sandbox_id, &candidate).expect("plan");
    let again = CopyPlan::new(sandbox_id, &candidate).expect("plan");
    assert_eq!(first, again);
    assert_ne!(
        first.disk_snapshot_id.as_uuid(),
        first.disk_artifact_id.as_uuid()
    );

    let mut repinned = candidate.clone();
    repinned.pinned_artifact_id = LocalArtifactId::from_uuid(Uuid::now_v7());
    let next = CopyPlan::new(sandbox_id, &repinned).expect("plan");
    assert_ne!(next.disk_snapshot_id, first.disk_snapshot_id);
    assert_ne!(next.disk_artifact_id, first.disk_artifact_id);

    // A newer backup of the same pin lands on the same prefix, so an attempt
    // that read the older backup leaves no stray copy.
    let mut newer_backup = candidate.clone();
    newer_backup.full_snapshot_id = SnapshotId::from_uuid(Uuid::now_v7());
    newer_backup.storage_connection_string = format!(
        "s3://{BUCKET}/{PARENT}/{sandbox_id}/{}?region=us-east-1",
        newer_backup.full_snapshot_id
    );
    let reread = CopyPlan::new(sandbox_id, &newer_backup).expect("plan");
    assert_ne!(reread.source, first.source);
    assert_eq!(reread.dest, first.dest);
    assert_eq!(reread.disk_snapshot_id, first.disk_snapshot_id);
    assert_eq!(reread.disk_artifact_id, first.disk_artifact_id);
}

fn execution() -> SnapshotExecutionMetadata {
    SnapshotExecutionMetadata::new(ExecutionMetadata::initial_firecracker(
        Arch::Aarch64,
        vec![],
    ))
    .expect("snapshot execution metadata")
}

/// A version 2 `metadata.json` of the full artifact `candidate` pins.
fn full_metadata(sandbox_id: SandboxId, candidate: &MemoryDropCandidate) -> Value {
    let execution = execution().with_host_cpu(Some(HostCpu::parse("cpu-a").expect("host cpu")));
    json!({
        "version": 2,
        "execution": execution,
        "sandbox_id": sandbox_id.to_string(),
        "size_bytes": 9000,
        "rootfs_size_bytes": 4,
        "created_at": "2026-11-20T00:00:00Z",
        "source": {"runtime": "fc", "template_id": "seed"},
        "rootfs_diff_format": "btrfs-send-v1",
        "rootfs_send_source_id": Uuid::now_v7().to_string(),
        "local_artifact_id": candidate.pinned_artifact_id.to_string(),
        "artifact_kind": "full",
        "artifact_origin": "suspend",
        "artifact_snapshot_name": "snap-1",
        "field_from_a_newer_node": "kept",
    })
}

fn project(
    metadata: &Value,
    sandbox_id: SandboxId,
    candidate: &MemoryDropCandidate,
) -> Result<(Value, SnapshotFile, WrittenDisk), &'static str> {
    let disk = LocalArtifactId::from_uuid(Uuid::now_v7());
    let bytes = serde_json::to_vec(metadata).map_err(|_| "unserializable test metadata")?;
    let projection = project_disk_metadata(&bytes, sandbox_id, candidate, disk)?;
    let projected: Value = serde_json::from_slice(&projection.metadata)
        .map_err(|_| "projected metadata isn't JSON")?;
    assert_eq!(projected["local_artifact_id"], disk.to_string());
    Ok((projected, projection.rootfs, projection.written))
}

#[test]
fn a_full_artifact_projects_to_a_stop_disk() {
    let sandbox_id = SandboxId::new();
    let candidate = candidate_under(sandbox_id, PARENT);
    let metadata = full_metadata(sandbox_id, &candidate);

    let (projected, rootfs, written) =
        project(&metadata, sandbox_id, &candidate).expect("projects");

    assert_eq!(rootfs, SnapshotFile::RootfsBtrfsSend);
    assert_eq!(
        written,
        WrittenDisk {
            rootfs_size: Some(4),
            content_hash: None,
        }
    );
    assert_eq!(projected["artifact_kind"], "disk");
    assert_eq!(projected["artifact_origin"], "stop");
    assert_eq!(projected["size_bytes"], 4);
    assert_eq!(projected["rootfs_size_bytes"], 4);
    assert_eq!(projected["rootfs_diff_format"], "btrfs-send-v1");
    assert_eq!(projected["field_from_a_newer_node"], "kept");
    assert_eq!(projected["source"], metadata["source"]);
    assert!(projected.get("rootfs_send_source_id").is_none());
    assert!(projected.get("artifact_snapshot_name").is_none());
    let execution: SnapshotExecutionMetadata =
        serde_json::from_value(projected["execution"].clone()).expect("execution");
    assert_eq!(execution, self::execution());
}

#[test]
fn a_full_rootfs_artifact_projects_to_the_rootfs_object() {
    let sandbox_id = SandboxId::new();
    let candidate = candidate_under(sandbox_id, PARENT);
    let mut metadata = full_metadata(sandbox_id, &candidate);
    metadata
        .as_object_mut()
        .expect("object")
        .remove("rootfs_diff_format");

    let (_, rootfs, _) = project(&metadata, sandbox_id, &candidate).expect("projects");

    assert_eq!(rootfs, SnapshotFile::Rootfs);
}

#[test]
fn an_artifact_the_projection_cant_vouch_for_is_refused() {
    let sandbox_id = SandboxId::new();
    let candidate = candidate_under(sandbox_id, PARENT);
    let edits: [(&str, Value); 9] = [
        ("version", json!(0)),
        ("version", json!(3)),
        ("sandbox_id", json!(SandboxId::new().to_string())),
        ("encrypted", json!(true)),
        ("artifact_kind", json!("disk")),
        ("local_artifact_id", json!(Uuid::now_v7().to_string())),
        ("rootfs_size_bytes", Value::Null),
        ("rootfs_diff_format", json!("zfs-send-v9")),
        ("execution", Value::Null),
    ];
    for (field, value) in edits {
        let mut metadata = full_metadata(sandbox_id, &candidate);
        metadata[field] = value;
        assert!(
            project(&metadata, sandbox_id, &candidate).is_err(),
            "{field} should refuse"
        );
    }
    // Encrypted metadata with a valid template digest still fails the
    // encryption-mismatch guard on a plaintext candidate rather than falling
    // through to the encrypted branch.
    let mut encrypted_on_plaintext = full_metadata(sandbox_id, &candidate);
    encrypted_on_plaintext["encrypted"] = json!(true);
    encrypted_on_plaintext["source"]["content_hash"] =
        json!("sha256:5e0f1d2c3b4a59687766554433221100ffeeddccbbaa99887766554433221100");
    assert_eq!(
        project(&encrypted_on_plaintext, sandbox_id, &candidate),
        Err("encryption mismatch")
    );
    // Un-normalized v1 metadata lacks `execution` and is refused; v1 metadata
    // normalized on upload carries `execution` and projects to v2.
    let mut v1 = full_metadata(sandbox_id, &candidate);
    v1["version"] = json!(1);
    let (projected_v1, _, _) = project(&v1, sandbox_id, &candidate).expect("normalized v1");
    assert_eq!(projected_v1["version"], 2);
    v1.as_object_mut().expect("object").remove("execution");
    project(&v1, sandbox_id, &candidate).unwrap_err();

    project_disk_metadata(b"not json", sandbox_id, &candidate, LocalArtifactId::new())
        .expect_err("not JSON should refuse");
}

/// Objects in a map keyed by `bucket/key`. `on_write` runs before the
/// metadata write lands, standing in for whatever happens to the row while
/// the copy runs.
#[derive(Default)]
pub(super) struct MapObjects {
    pub(super) objects: Mutex<HashMap<String, Vec<u8>>>,
    /// How many object copies the drops made.
    pub(super) copies: AtomicUsize,
    /// How many object-store calls of any kind the drops made.
    pub(super) calls: AtomicUsize,
    pub(super) on_write: Option<Box<dyn Fn() -> BoxFuture<'static, ()> + Send + Sync>>,
}

impl MapObjects {
    pub(super) fn path(prefix: &StorageUri, file: SnapshotFile) -> String {
        format!("{}/{}", prefix.bucket, object_key(prefix, file))
    }

    pub(super) fn put(&self, prefix: &StorageUri, file: SnapshotFile, body: Vec<u8>) {
        self.objects
            .lock()
            .expect("objects")
            .insert(Self::path(prefix, file), body);
    }

    pub(super) fn get(&self, prefix: &StorageUri, file: SnapshotFile) -> Option<Vec<u8>> {
        self.objects
            .lock()
            .expect("objects")
            .get(&Self::path(prefix, file))
            .cloned()
    }
}

impl MemoryDropObjects for MapObjects {
    fn head<'a>(
        &'a self,
        prefix: &'a StorageUri,
        file: SnapshotFile,
    ) -> BoxFuture<'a, Result<Option<StoredObject>, MemoryDropObjectsError>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let stored = self.get(prefix, file).map(|body| StoredObject {
            size: body.len() as u64,
            etag: None,
        });
        async move { Ok(stored) }.boxed()
    }

    fn read<'a>(
        &'a self,
        prefix: &'a StorageUri,
        file: SnapshotFile,
    ) -> BoxFuture<'a, Result<Vec<u8>, MemoryDropObjectsError>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let body = self
            .get(prefix, file)
            .ok_or_else(|| MemoryDropObjectsError(format!("no {file}")));
        async move { body }.boxed()
    }

    fn copy<'a>(
        &'a self,
        source: &'a StorageUri,
        dest: &'a StorageUri,
        file: SnapshotFile,
        stored: &'a StoredObject,
    ) -> BoxFuture<'a, Result<(), MemoryDropObjectsError>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        async move {
            let body = self
                .get(source, file)
                .ok_or_else(|| MemoryDropObjectsError(format!("no {file}")))?;
            assert_eq!(body.len() as u64, stored.size);
            self.copies.fetch_add(1, Ordering::SeqCst);
            self.put(dest, file, body);
            Ok(())
        }
        .boxed()
    }

    fn write<'a>(
        &'a self,
        prefix: &'a StorageUri,
        file: SnapshotFile,
        body: Vec<u8>,
    ) -> BoxFuture<'a, Result<(), MemoryDropObjectsError>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        async move {
            if let Some(on_write) = &self.on_write {
                on_write().await;
            }
            self.put(prefix, file, body);
            Ok(())
        }
        .boxed()
    }
}

/// An eligible row: a Kubernetes sandbox suspended off a node that's gone,
/// pinned to a full suspend artifact whose objects are in the map.
pub(super) struct Fixture {
    pub(super) sandbox_id: SandboxId,
    pub(super) artifact_id: LocalArtifactId,
    pub(super) snapshot_id: SnapshotId,
}

impl Fixture {
    pub(super) async fn insert(pool: &PgPool, objects: &MapObjects) -> TestResult<Self> {
        let sandbox_id = SandboxId::new();
        let artifact_id = LocalArtifactId::from_uuid(Uuid::now_v7());
        // Its last run's node, `worker-gone`, has no `node_k8s` mapping: gone.
        crate::test_support::seed_suspended_off_a_gone_node(
            pool,
            sandbox_id,
            pplx_space_accounts::UserId::from_uuid(SEED_USER_ID),
            pplx_space_accounts::OrgId::from_uuid(SEED_ORG_ID),
            artifact_id,
        )
        .await?;
        let snapshot_id = insert_full_snapshot(pool, sandbox_id, artifact_id, "1 hour").await?;
        let fixture = Self {
            sandbox_id,
            artifact_id,
            snapshot_id,
        };
        let source = fixture.source();
        let candidate = MemoryDropCandidate {
            org_id: pplx_space_accounts::OrgId::from_uuid(SEED_ORG_ID),
            pinned_artifact_id: artifact_id,
            full_snapshot_id: snapshot_id,
            storage_connection_string: String::new(),
            volume_encryption: false,
            sandbox_content_hash: None,
            snapshot_content_hash: None,
        };
        let metadata = full_metadata(sandbox_id, &candidate);
        objects.put(
            &source,
            SnapshotFile::Metadata,
            serde_json::to_vec(&metadata)?,
        );
        objects.put(&source, SnapshotFile::RootfsBtrfsSend, b"disk".to_vec());
        objects.put(&source, SnapshotFile::Memory, b"memory".to_vec());
        Ok(fixture)
    }

    /// Point the full snapshot's location at `endpoint`. The objects stay
    /// where they are: the fake store keys them by bucket and key alone.
    pub(super) async fn set_endpoint(&self, pool: &PgPool, endpoint: &str) -> TestResult {
        sqlx::query(sql!(
            "UPDATE snapshot_storage_locations SET storage_connection_string = $2
              WHERE snapshot_id = $1"
        ))
        .bind(self.snapshot_id.as_uuid())
        .bind(format!(
            "{}&endpoint={endpoint}",
            storage_uri(self.sandbox_id, self.snapshot_id)
        ))
        .execute(pool)
        .await?;
        Ok(())
    }

    pub(super) fn source(&self) -> StorageUri {
        StorageUri::parse(&storage_uri(self.sandbox_id, self.snapshot_id)).expect("uri")
    }

    pub(super) async fn lifecycle(
        &self,
        pool: &PgPool,
    ) -> TestResult<(String, LocalArtifactId, String)> {
        Ok(sqlx::query_as(sql!(
            "SELECT lifecycle, current_local_artifact_id, current_local_artifact_kind
               FROM sandboxes WHERE id = $1"
        ))
        .bind(self.sandbox_id)
        .fetch_one(pool)
        .await?)
    }

    pub(super) async fn lifecycle_changed_at(&self, pool: &PgPool) -> TestResult<OffsetDateTime> {
        Ok(sqlx::query_scalar(sql!(
            "SELECT lifecycle_changed_at FROM sandboxes WHERE id = $1"
        ))
        .bind(self.sandbox_id)
        .fetch_one(pool)
        .await?)
    }

    /// The owning snapshot id (`None` for an orphan) of each owned or orphaned
    /// location of this sandbox's snapshots, by connection string. Unowned,
    /// un-orphaned staged prefixes aren't included.
    pub(super) async fn locations(
        &self,
        pool: &PgPool,
    ) -> TestResult<HashMap<String, Option<SnapshotId>>> {
        let rows: Vec<(String, Option<SnapshotId>)> = sqlx::query_as(sql!(
            "SELECT storage_connection_string, snapshot_id
               FROM snapshot_storage_locations
              WHERE storage_connection_string LIKE '%' || $1::TEXT || '%'
                AND (snapshot_id IS NOT NULL OR orphaned_at IS NOT NULL)"
        ))
        .bind(self.sandbox_id.to_string())
        .fetch_all(pool)
        .await?;
        Ok(rows.into_iter().collect())
    }
}

async fn insert_full_snapshot(
    pool: &PgPool,
    sandbox_id: SandboxId,
    artifact_id: LocalArtifactId,
    age: &str,
) -> TestResult<SnapshotId> {
    let mut conn = pool.acquire().await?;
    insert_full_snapshot_in(&mut conn, sandbox_id, artifact_id, age).await
}

/// [`insert_full_snapshot`] on `conn`, which may hold an open transaction.
async fn insert_full_snapshot_in(
    conn: &mut sqlx::PgConnection,
    sandbox_id: SandboxId,
    artifact_id: LocalArtifactId,
    age: &str,
) -> TestResult<SnapshotId> {
    let snapshot_id = SnapshotId::from_uuid(Uuid::now_v7());
    sqlx::query(sql!(
        "INSERT INTO snapshots
            (id, sandbox_id, type, state, timestamp, local_artifact_id,
             artifact_kind, artifact_origin, org_id, vcpu, memory_mib)
         VALUES ($1, $2, 'full', 'ready', NOW() - $3::INTERVAL, $4, 'full',
                 'suspend', $5::UUID, 2, 512)"
    ))
    .bind(snapshot_id)
    .bind(sandbox_id)
    .bind(age)
    .bind(artifact_id)
    .bind(SEED_ORG_ID)
    .execute(&mut *conn)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO snapshot_storage_locations
            (snapshot_id, storage_connection_string, org_id)
         VALUES ($1, $2, $3::UUID)"
    ))
    .bind(snapshot_id)
    .bind(storage_uri(sandbox_id, snapshot_id))
    .bind(SEED_ORG_ID)
    .execute(&mut *conn)
    .await?;
    Ok(snapshot_id)
}

pub(super) fn storage_uri(sandbox_id: SandboxId, snapshot_id: SnapshotId) -> String {
    format!("s3://{BUCKET}/{PARENT}/{sandbox_id}/{snapshot_id}?region=us-east-1")
}

#[tokio::test]
async fn a_suspended_sandbox_off_a_gone_node_keeps_its_disk_and_retains_its_full_artifact()
-> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let objects = Arc::new(MapObjects::default());
    let fixture = Fixture::insert(&db.pool, &objects).await?;
    let before = fixture.lifecycle_changed_at(&db.pool).await?;
    let drop = MemoryDrop::new(objects.clone());
    assert_eq!(
        MemoryDrop::eligibility(&Db::from(db.pool.clone()), fixture.sandbox_id).await?,
        None
    );

    let outcome = drop
        .drop_memory(&Db::from(db.pool.clone()), fixture.sandbox_id)
        .await?;

    let MemoryDropOutcome::Dropped(dropped) = outcome else {
        panic!("expected a drop, got {outcome:?}");
    };
    assert_eq!(dropped.retained_snapshot_id, fixture.snapshot_id);
    assert_eq!(dropped.retained_artifact_id, fixture.artifact_id);
    let (lifecycle, pin, kind) = fixture.lifecycle(&db.pool).await?;
    assert_eq!(
        (lifecycle.as_str(), pin, kind.as_str()),
        ("suspended", dropped.disk_artifact_id, "disk")
    );
    assert_eq!(
        fixture.lifecycle_changed_at(&db.pool).await?,
        before,
        "the drop doesn't move the lifecycle clock"
    );
    let lease: Option<Uuid> = sqlx::query_scalar(sql!(
        "SELECT restore_lease_token FROM sandboxes WHERE id = $1"
    ))
    .bind(fixture.sandbox_id)
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(lease, None, "the commit lifted the seal");

    type DiskRow = (
        SnapshotId,
        String,
        String,
        String,
        Option<i64>,
        Option<i32>,
        bool,
    );
    let (disk_id, kind, origin, state, size, vcpu, written_off_node): DiskRow =
        sqlx::query_as(sql!(
            "SELECT id, artifact_kind, artifact_origin, state, size_bytes, vcpu, written_off_node
               FROM snapshots
              WHERE sandbox_id = $1 AND local_artifact_id = $2"
        ))
        .bind(fixture.sandbox_id)
        .bind(pin)
        .fetch_one(&db.pool)
        .await?;
    assert_eq!(disk_id, dropped.disk_snapshot_id);
    assert_eq!(
        (kind.as_str(), origin.as_str(), state.as_str()),
        ("disk", "stop", "ready")
    );
    assert_eq!((size, vcpu), (Some(4), Some(2)));
    assert!(written_off_node, "the control plane wrote this disk");
    // The disk carries its source full snapshot's timestamp: the same bytes,
    // so the rows order together.
    let (disk_at, full_at): (OffsetDateTime, OffsetDateTime) = sqlx::query_as(sql!(
        "SELECT d.timestamp, f.timestamp
           FROM snapshots d, snapshots f
          WHERE d.id = $1 AND f.id = $2"
    ))
    .bind(disk_id)
    .bind(fixture.snapshot_id)
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(disk_at, full_at);

    // The full artifact is retained: its row still ready, its prefix still
    // attached, nothing handed to the sweeper.
    let full_state: String = sqlx::query_scalar(sql!("SELECT state FROM snapshots WHERE id = $1"))
        .bind(fixture.snapshot_id)
        .fetch_one(&db.pool)
        .await?;
    assert_eq!(full_state, "ready");
    let disk_uri = storage_uri(fixture.sandbox_id, disk_id);
    let locations = fixture.locations(&db.pool).await?;
    assert_eq!(locations.get(&disk_uri), Some(&Some(disk_id)));
    assert_eq!(
        locations.get(&storage_uri(fixture.sandbox_id, fixture.snapshot_id)),
        Some(&Some(fixture.snapshot_id))
    );
    assert_eq!(locations.len(), 2, "no orphan was registered");
    assert_eq!(
        objects.get(&fixture.source(), SnapshotFile::Memory),
        Some(b"memory".to_vec()),
        "the full artifact's memory is untouched"
    );

    let dest = StorageUri::parse(&disk_uri)?;
    assert_eq!(
        objects.get(&dest, SnapshotFile::RootfsBtrfsSend),
        Some(b"disk".to_vec())
    );
    assert_eq!(objects.get(&dest, SnapshotFile::Memory), None);
    let metadata: Value = serde_json::from_slice(
        &objects
            .get(&dest, SnapshotFile::Metadata)
            .expect("disk metadata"),
    )?;
    assert_eq!(metadata["local_artifact_id"], pin.to_string());
    assert_eq!(metadata["artifact_kind"], "disk");
    assert!(
        metadata["execution"].is_object(),
        "the producer stays recorded"
    );
    Ok(())
}

#[tokio::test]
async fn a_retry_after_the_commit_reports_the_drop_already_done() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let objects = Arc::new(MapObjects::default());
    let fixture = Fixture::insert(&db.pool, &objects).await?;
    let drop = MemoryDrop::new(objects.clone());
    assert!(matches!(
        drop.drop_memory(&Db::from(db.pool.clone()), fixture.sandbox_id)
            .await?,
        MemoryDropOutcome::Dropped(_)
    ));
    let after_first = fixture.lifecycle(&db.pool).await?;
    let object_count = objects.objects.lock().expect("objects").len();

    assert_eq!(
        drop.drop_memory(&Db::from(db.pool.clone()), fixture.sandbox_id)
            .await?,
        MemoryDropOutcome::AlreadyDropped
    );
    assert_eq!(fixture.lifecycle(&db.pool).await?, after_first);
    assert_eq!(objects.objects.lock().expect("objects").len(), object_count);
    assert_eq!(
        MemoryDrop::eligibility(&Db::from(db.pool.clone()), fixture.sandbox_id).await?,
        Some(MemoryDropIneligible::Row(MemoryDropRefusal::AlreadyDropped))
    );
    Ok(())
}

/// An operator repoints a dropped row back to its retained full artifact,
/// retention starts deleting the now-unpinned disk, and the operator drops
/// again. The ids are derived from the pin, so the second drop finds the
/// first one's disk row: it must not re-pin to bytes being deleted.
#[tokio::test]
async fn a_redrop_onto_a_disk_retention_is_deleting_is_retryable() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let objects = Arc::new(MapObjects::default());
    let fixture = Fixture::insert(&db.pool, &objects).await?;
    let drop = MemoryDrop::new(objects.clone());
    let MemoryDropOutcome::Dropped(dropped) = drop
        .drop_memory(&Db::from(db.pool.clone()), fixture.sandbox_id)
        .await?
    else {
        panic!("the first drop commits");
    };
    repoint_to_full(&db.pool, &fixture).await?;
    sqlx::query(sql!(
        "UPDATE snapshots SET state = 'deleting' WHERE id = $1"
    ))
    .bind(dropped.disk_snapshot_id.as_uuid())
    .execute(&db.pool)
    .await?;

    let copies = objects.copies.load(Ordering::SeqCst);

    let error = drop
        .drop_memory(&Db::from(db.pool.clone()), fixture.sandbox_id)
        .await
        .expect_err("a disk being deleted isn't re-pinned");
    assert_eq!(
        objects.copies.load(Ordering::SeqCst),
        copies,
        "nothing is copied into a prefix retention is deleting"
    );
    assert_eq!(
        error.status(),
        axum::http::StatusCode::SERVICE_UNAVAILABLE,
        "{error}"
    );
    let (lifecycle, pin, kind): (String, Uuid, String) = sqlx::query_as(sql!(
        "SELECT lifecycle, current_local_artifact_id, current_local_artifact_kind
         FROM sandboxes WHERE id = $1"
    ))
    .bind(fixture.sandbox_id)
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(
        (lifecycle.as_str(), pin, kind.as_str()),
        ("suspended", fixture.artifact_id.as_uuid(), "full")
    );
    assert!(
        !pplx_space_sandbox_store::memory_drop::sealed(&db.pool, fixture.sandbox_id).await?,
        "the refused drop lifts its seal"
    );
    Ok(())
}

/// Point a dropped row back at its retained full artifact, as an operator
/// does before a rollback. The marker setter writes the same three columns
/// the operator's repoint does.
async fn repoint_to_full(pool: &PgPool, fixture: &Fixture) -> TestResult {
    pplx_space_sandbox_store::artifact_marker::set_current_local_artifact(
        &mut *pool.acquire().await?,
        fixture.sandbox_id,
        Some((fixture.artifact_id, ArtifactKind::Full)),
        ArtifactOrigin::Suspend,
    )
    .await?;
    Ok(())
}

/// The sandbox's `(lifecycle, pin, pin kind)`.
async fn pin_of(pool: &PgPool, fixture: &Fixture) -> TestResult<(String, Uuid, String)> {
    Ok(sqlx::query_as(sql!(
        "SELECT lifecycle, current_local_artifact_id, current_local_artifact_kind
         FROM sandboxes WHERE id = $1"
    ))
    .bind(fixture.sandbox_id)
    .fetch_one(pool)
    .await?)
}

/// After a repoint, the first drop's disk is unpinned and retention may claim
/// it at any time: it carries the full snapshot's timestamp, so the age gate
/// doesn't hold it. A re-drop that copied into the same prefix could have
/// objects deleted under it. The second drop re-pins to the registered disk
/// and copies nothing.
#[tokio::test]
async fn a_redrop_onto_a_ready_earlier_disk_reuses_it_without_copying() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let objects = Arc::new(MapObjects::default());
    let fixture = Fixture::insert(&db.pool, &objects).await?;
    let drop = MemoryDrop::new(objects.clone());
    let MemoryDropOutcome::Dropped(first) = drop
        .drop_memory(&Db::from(db.pool.clone()), fixture.sandbox_id)
        .await?
    else {
        panic!("the first drop commits");
    };
    repoint_to_full(&db.pool, &fixture).await?;
    let copies = objects.copies.load(Ordering::SeqCst);

    let MemoryDropOutcome::Dropped(second) = drop
        .drop_memory(&Db::from(db.pool.clone()), fixture.sandbox_id)
        .await?
    else {
        panic!("the re-drop commits");
    };
    assert_eq!(second, first);
    assert_eq!(objects.copies.load(Ordering::SeqCst), copies);
    assert_eq!(
        pin_of(&db.pool, &fixture).await?,
        (
            "suspended".to_string(),
            first.disk_artifact_id.as_uuid(),
            "disk".to_string()
        )
    );
    assert!(!memory_drop::sealed(&db.pool, fixture.sandbox_id).await?);
    Ok(())
}

/// Once retention has deleted the first drop's disk, its rows are gone too
/// (it deletes the prefix before the rows), so the prefix is free and the
/// re-drop copies again.
#[tokio::test]
async fn a_redrop_after_retention_deleted_the_earlier_disk_copies_again() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let objects = Arc::new(MapObjects::default());
    let fixture = Fixture::insert(&db.pool, &objects).await?;
    let drop = MemoryDrop::new(objects.clone());
    let MemoryDropOutcome::Dropped(first) = drop
        .drop_memory(&Db::from(db.pool.clone()), fixture.sandbox_id)
        .await?
    else {
        panic!("the first drop commits");
    };
    repoint_to_full(&db.pool, &fixture).await?;
    sqlx::query(sql!(
        "DELETE FROM snapshot_storage_locations WHERE snapshot_id = $1"
    ))
    .bind(first.disk_snapshot_id.as_uuid())
    .execute(&db.pool)
    .await?;
    sqlx::query(sql!("DELETE FROM snapshots WHERE id = $1"))
        .bind(first.disk_snapshot_id.as_uuid())
        .execute(&db.pool)
        .await?;
    let copies = objects.copies.load(Ordering::SeqCst);

    let MemoryDropOutcome::Dropped(second) = drop
        .drop_memory(&Db::from(db.pool.clone()), fixture.sandbox_id)
        .await?
    else {
        panic!("the re-drop commits");
    };
    assert_eq!(second, first);
    assert_eq!(objects.copies.load(Ordering::SeqCst), copies + 1);
    Ok(())
}

/// A drop that lost after its pin moved handed the prefix to the storage
/// sweeper. If the row is pointed back at that artifact, a re-drop derives
/// the same prefix, so it waits for the sweeper rather than copy into bytes
/// being deleted.
#[tokio::test]
async fn a_redrop_onto_an_unswept_orphan_prefix_is_retryable() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let objects = Arc::new(MapObjects::default());
    let fixture = Fixture::insert(&db.pool, &objects).await?;
    let drop = MemoryDrop::new(objects.clone());
    let candidate = memory_drop::candidate(&db.pool, fixture.sandbox_id, CandidateRead::Plain)
        .await?
        .expect("eligible");
    let plan = CopyPlan::new(fixture.sandbox_id, &candidate).expect("plan");
    assert!(
        pplx_space_snapshot_store::orphan_locations::orphan_unowned_location(
            &db.pool,
            plan.disk_snapshot_id,
            &plan.dest,
            candidate.org_id,
        )
        .await?
    );

    let error = drop
        .drop_memory(&Db::from(db.pool.clone()), fixture.sandbox_id)
        .await
        .expect_err("an unswept prefix isn't copied into");
    assert_eq!(
        error.status(),
        axum::http::StatusCode::SERVICE_UNAVAILABLE,
        "{error}"
    );
    assert_eq!(objects.copies.load(Ordering::SeqCst), 0);
    assert_eq!(
        pin_of(&db.pool, &fixture).await?,
        (
            "suspended".to_string(),
            fixture.artifact_id.as_uuid(),
            "full".to_string()
        )
    );
    assert!(!memory_drop::sealed(&db.pool, fixture.sandbox_id).await?);
    Ok(())
}

/// The commit re-checks the earlier disk under the fork-source lock, which
/// retention's claim also takes: a claim that lands after the drop decided to
/// reuse the disk, and before it commits, still stops the re-pin.
#[tokio::test]
async fn the_commit_refuses_a_disk_retention_claimed_after_the_drop_read_it() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let objects = Arc::new(MapObjects::default());
    let fixture = Fixture::insert(&db.pool, &objects).await?;
    let drop = MemoryDrop::new(objects.clone());
    let MemoryDropOutcome::Dropped(first) = drop
        .drop_memory(&Db::from(db.pool.clone()), fixture.sandbox_id)
        .await?
    else {
        panic!("the first drop commits");
    };
    repoint_to_full(&db.pool, &fixture).await?;
    let token = Uuid::now_v7();
    let Sealed::Candidate(candidate) = drop
        .seal(&Db::from(db.pool.clone()), fixture.sandbox_id, token)
        .await?
    else {
        panic!("the repointed row seals");
    };
    let plan = CopyPlan::new(fixture.sandbox_id, &candidate).expect("plan");
    sqlx::query(sql!(
        "UPDATE snapshots SET state = 'deleting' WHERE id = $1"
    ))
    .bind(first.disk_snapshot_id.as_uuid())
    .execute(&db.pool)
    .await?;

    assert_eq!(
        drop.commit(
            &Db::from(db.pool.clone()),
            fixture.sandbox_id,
            token,
            &candidate,
            &plan,
            CommitDisk::Reused
        )
        .await?,
        CommitOutcome::DiskRetiring
    );
    assert_eq!(
        pin_of(&db.pool, &fixture).await?,
        (
            "suspended".to_string(),
            fixture.artifact_id.as_uuid(),
            "full".to_string()
        )
    );
    Ok(())
}

/// Retention deletes a claimed disk's rows once its prefix is gone. If that
/// finishes after the drop decided to reuse the disk, the commit must not
/// register a fresh row over the emptied prefix and pin the sandbox to it.
#[tokio::test]
async fn the_commit_refuses_a_reused_disk_retention_deleted_after_the_drop_read_it() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let objects = Arc::new(MapObjects::default());
    let fixture = Fixture::insert(&db.pool, &objects).await?;
    let drop = MemoryDrop::new(objects.clone());
    let MemoryDropOutcome::Dropped(first) = drop
        .drop_memory(&Db::from(db.pool.clone()), fixture.sandbox_id)
        .await?
    else {
        panic!("the first drop commits");
    };
    repoint_to_full(&db.pool, &fixture).await?;
    let token = Uuid::now_v7();
    let Sealed::Candidate(candidate) = drop
        .seal(&Db::from(db.pool.clone()), fixture.sandbox_id, token)
        .await?
    else {
        panic!("the repointed row seals");
    };
    let plan = CopyPlan::new(fixture.sandbox_id, &candidate).expect("plan");
    sqlx::query(sql!(
        "DELETE FROM snapshot_storage_locations WHERE snapshot_id = $1"
    ))
    .bind(first.disk_snapshot_id.as_uuid())
    .execute(&db.pool)
    .await?;
    sqlx::query(sql!("DELETE FROM snapshots WHERE id = $1"))
        .bind(first.disk_snapshot_id.as_uuid())
        .execute(&db.pool)
        .await?;

    assert_eq!(
        drop.commit(
            &Db::from(db.pool.clone()),
            fixture.sandbox_id,
            token,
            &candidate,
            &plan,
            CommitDisk::Reused
        )
        .await?,
        CommitOutcome::DiskRetiring
    );
    assert_eq!(
        pin_of(&db.pool, &fixture).await?,
        (
            "suspended".to_string(),
            fixture.artifact_id.as_uuid(),
            "full".to_string()
        )
    );
    let disk_rows: i64 = sqlx::query_scalar(sql!(
        "SELECT COUNT(*) FROM snapshots WHERE sandbox_id = $1 AND type = 'disk'"
    ))
    .bind(fixture.sandbox_id)
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(disk_rows, 0, "no row is registered over the emptied prefix");
    Ok(())
}

/// A drop that lost its pin hands the prefix to the sweeper under the
/// fork-source lock. If that lands after another drop of the same pin
/// sealed and copied, the commit sees the orphan and doesn't publish bytes
/// the sweeper will delete.
#[tokio::test]
async fn the_commit_refuses_a_copied_prefix_handed_to_the_sweeper() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let objects = Arc::new(MapObjects::default());
    let fixture = Fixture::insert(&db.pool, &objects).await?;
    let drop = MemoryDrop::new(objects.clone());
    let token = Uuid::now_v7();
    let Sealed::Candidate(candidate) = drop
        .seal(&Db::from(db.pool.clone()), fixture.sandbox_id, token)
        .await?
    else {
        panic!("the row seals");
    };
    let plan = CopyPlan::new(fixture.sandbox_id, &candidate).expect("plan");
    let stage = pplx_space_snapshot_store::orphan_locations::stage_unowned_location(
        &db.pool,
        plan.disk_snapshot_id,
        &plan.dest,
        candidate.org_id,
    )
    .await?
    .expect("staged");
    assert!(
        pplx_space_snapshot_store::orphan_locations::orphan_staged_unowned_location(
            &db.pool,
            plan.disk_snapshot_id,
            stage,
        )
        .await?
    );

    assert_eq!(
        drop.commit(
            &Db::from(db.pool.clone()),
            fixture.sandbox_id,
            token,
            &candidate,
            &plan,
            CommitDisk::Copied {
                written: WrittenDisk {
                    rootfs_size: Some(4),
                    content_hash: None,
                },
                stage,
            }
        )
        .await?,
        CommitOutcome::DiskRetiring
    );
    assert_eq!(
        pin_of(&db.pool, &fixture).await?,
        (
            "suspended".to_string(),
            fixture.artifact_id.as_uuid(),
            "full".to_string()
        )
    );
    Ok(())
}

/// A node chose the suspend artifact's location, and the drop signs its
/// object requests with the controller's credentials, so a location that
/// names its own endpoint is copied only when overrides are allowed.
#[tokio::test]
async fn a_location_that_overrides_the_endpoint_is_refused_unless_allowed() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let objects = Arc::new(MapObjects::default());
    let fixture = Fixture::insert(&db.pool, &objects).await?;
    fixture
        .set_endpoint(&db.pool, "https://objects.example.test")
        .await?;

    let refused = MemoryDrop::new(objects.clone())
        .drop_memory(&Db::from(db.pool.clone()), fixture.sandbox_id)
        .await?;

    assert_eq!(
        refused,
        MemoryDropOutcome::NotEligible(MemoryDropIneligible::EndpointOverride)
    );
    assert_eq!(
        objects.calls.load(Ordering::SeqCst),
        0,
        "a refused endpoint gets no object-store call"
    );
    assert!(
        !memory_drop::sealed(&db.pool, fixture.sandbox_id).await?,
        "the refused drop lifts its seal"
    );
    assert_eq!(fixture.lifecycle(&db.pool).await?.2, "full");

    let allowed = MemoryDrop::new(objects.clone())
        .allowing_endpoint_overrides()
        .drop_memory(&Db::from(db.pool.clone()), fixture.sandbox_id)
        .await?;

    assert!(
        matches!(allowed, MemoryDropOutcome::Dropped(_)),
        "{allowed:?}"
    );
    Ok(())
}

/// A plain `http://` endpoint would carry the controller's signed requests
/// without TLS, so it needs its own switch: allowing overrides isn't enough.
#[tokio::test]
async fn a_plaintext_endpoint_is_refused_unless_plaintext_is_allowed() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let objects = Arc::new(MapObjects::default());
    let fixture = Fixture::insert(&db.pool, &objects).await?;
    // An endpoint without a scheme fails closed as plaintext too.
    for endpoint in [
        "HTTP://objects.example.test:9000",
        "objects.example.test:9000",
    ] {
        fixture.set_endpoint(&db.pool, endpoint).await?;
        for drop in [
            MemoryDrop::new(objects.clone()),
            MemoryDrop::new(objects.clone()).allowing_endpoint_overrides(),
        ] {
            assert_eq!(
                drop.drop_memory(&Db::from(db.pool.clone()), fixture.sandbox_id)
                    .await?,
                MemoryDropOutcome::NotEligible(MemoryDropIneligible::PlaintextEndpoint),
                "{endpoint}"
            );
        }
    }
    fixture
        .set_endpoint(&db.pool, "HTTP://objects.example.test:9000")
        .await?;
    assert_eq!(
        objects.calls.load(Ordering::SeqCst),
        0,
        "a refused endpoint gets no object-store call"
    );
    assert!(!memory_drop::sealed(&db.pool, fixture.sandbox_id).await?);

    let allowed = MemoryDrop::new(objects.clone())
        .allowing_plaintext_endpoints()
        .drop_memory(&Db::from(db.pool.clone()), fixture.sandbox_id)
        .await?;

    assert!(
        matches!(allowed, MemoryDropOutcome::Dropped(_)),
        "{allowed:?}"
    );
    Ok(())
}

/// A database error at the commit rolls the catalog back. The drop lifts its
/// seal on the way out, so a retry doesn't meet it, and the row keeps its
/// full pin.
#[tokio::test]
async fn a_commit_that_errors_lifts_the_seal_and_keeps_the_full_pin() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let objects = Arc::new(MapObjects::default());
    let fixture = Fixture::insert(&db.pool, &objects).await?;
    // Fail the disk snapshot's insert, which only the commit does, for this
    // sandbox alone.
    sqlx::query("CREATE TABLE IF NOT EXISTS memory_drop_test_fail (sandbox_id UUID)")
        .execute(&db.pool)
        .await?;
    sqlx::query("INSERT INTO memory_drop_test_fail (sandbox_id) VALUES ($1)")
        .bind(fixture.sandbox_id)
        .execute(&db.pool)
        .await?;
    sqlx::query(
        "CREATE OR REPLACE FUNCTION memory_drop_test_fail() RETURNS trigger
           LANGUAGE plpgsql AS $$
         BEGIN
           IF NEW.type = 'disk'
              AND NEW.sandbox_id IN (SELECT sandbox_id FROM memory_drop_test_fail) THEN
             RAISE EXCEPTION 'injected commit failure';
           END IF;
           RETURN NEW;
         END $$",
    )
    .execute(&db.pool)
    .await?;
    sqlx::query(
        "CREATE OR REPLACE TRIGGER memory_drop_test_fail BEFORE INSERT ON snapshots
           FOR EACH ROW EXECUTE FUNCTION memory_drop_test_fail()",
    )
    .execute(&db.pool)
    .await?;

    let failed = MemoryDrop::new(objects.clone())
        .drop_memory(&Db::from(db.pool.clone()), fixture.sandbox_id)
        .await;

    sqlx::query("DELETE FROM memory_drop_test_fail WHERE sandbox_id = $1")
        .bind(fixture.sandbox_id)
        .execute(&db.pool)
        .await?;
    assert!(failed.is_err(), "{failed:?}");
    assert!(
        !memory_drop::sealed(&db.pool, fixture.sandbox_id).await?,
        "the failed commit lifted its seal"
    );
    assert_eq!(
        pin_of(&db.pool, &fixture).await?,
        (
            "suspended".to_string(),
            fixture.artifact_id.as_uuid(),
            "full".to_string()
        )
    );
    let retried = MemoryDrop::new(objects.clone())
        .drop_memory(&Db::from(db.pool.clone()), fixture.sandbox_id)
        .await?;
    assert!(
        matches!(retried, MemoryDropOutcome::Dropped(_)),
        "{retried:?}"
    );
    Ok(())
}

#[tokio::test]
async fn a_row_whose_node_still_has_a_mapping_is_refused() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let objects = Arc::new(MapObjects::default());
    let fixture = Fixture::insert(&db.pool, &objects).await?;
    // The node may still hold a local copy, which its restore would prefer
    // over any URI, memory included.
    sqlx::query(sql!(
        "INSERT INTO nodes (id, address, role, managed_by, state)
         SELECT target_node_id, '10.0.0.41'::INET, 'worker', 'k8s', 'ready'
           FROM sandboxes WHERE id = $1"
    ))
    .bind(fixture.sandbox_id)
    .execute(&db.pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO node_k8s (node_id, k8s_node_name)
         SELECT target_node_id, 'worker-live' FROM sandboxes WHERE id = $1"
    ))
    .bind(fixture.sandbox_id)
    .execute(&db.pool)
    .await?;
    let before = objects.objects.lock().expect("objects").len();

    let outcome = MemoryDrop::new(objects.clone())
        .drop_memory(&Db::from(db.pool.clone()), fixture.sandbox_id)
        .await?;

    let refused = MemoryDropIneligible::Row(MemoryDropRefusal::NodeNotGone);
    assert_eq!(outcome, MemoryDropOutcome::NotEligible(refused));
    assert_eq!(
        MemoryDrop::eligibility(&Db::from(db.pool.clone()), fixture.sandbox_id).await?,
        Some(refused)
    );
    assert_eq!(fixture.lifecycle(&db.pool).await?.0, "suspended");
    assert_eq!(objects.objects.lock().expect("objects").len(), before);
    Ok(())
}

/// A drop that loses its commit to `race`, which runs while the disk's
/// metadata is being written. Returns the fixture and the disk prefix's
/// location row as `(owning snapshot, orphaned)`: `None` when there's none,
/// `Some((None, true))` for an orphan the sweeper will take.
async fn lose_the_commit(
    pool: &PgPool,
    race: impl Fn(PgPool, SandboxId, LocalArtifactId) -> BoxFuture<'static, ()> + Send + Sync + 'static,
) -> TestResult<(Fixture, Option<(Option<SnapshotId>, bool)>)> {
    // The fixture's ids exist only after the insert, and the hook needs them,
    // so the hook reads them from a slot filled in afterwards.
    let slot: Arc<Mutex<Option<(SandboxId, LocalArtifactId)>>> = Arc::default();
    let hook_slot = slot.clone();
    let hook_pool = pool.clone();
    let race = Arc::new(race);
    let objects = Arc::new(MapObjects {
        objects: Mutex::default(),
        copies: AtomicUsize::new(0),
        calls: AtomicUsize::new(0),
        on_write: Some(Box::new(move || {
            let (sandbox_id, artifact_id) = hook_slot.lock().expect("slot").expect("filled");
            race(hook_pool.clone(), sandbox_id, artifact_id)
        })),
    });
    let fixture = Fixture::insert(pool, &objects).await?;
    *slot.lock().expect("slot") = Some((fixture.sandbox_id, fixture.artifact_id));
    let candidate = memory_drop::candidate(pool, fixture.sandbox_id, CandidateRead::Plain)
        .await?
        .expect("eligible");
    let dest = CopyPlan::new(fixture.sandbox_id, &candidate)
        .expect("plan")
        .dest;

    let lost = MemoryDrop::new(objects.clone())
        .drop_memory(&Db::from(pool.clone()), fixture.sandbox_id)
        .await;

    let error = lost.expect_err("the commit loses");
    assert_eq!(error.status(), axum::http::StatusCode::SERVICE_UNAVAILABLE);
    // The metadata write lands only after `race` returns, so the drop got
    // past the copy to its commit rather than failing before it.
    assert!(
        objects.get(dest.parsed(), SnapshotFile::Metadata).is_some(),
        "the copy finished before the commit was lost"
    );
    let (lifecycle, _, kind) = fixture.lifecycle(pool).await?;
    assert_eq!((lifecycle.as_str(), kind.as_str()), ("suspended", "full"));
    assert!(
        !memory_drop::sealed(pool, fixture.sandbox_id).await?,
        "the loser left no seal"
    );
    let disk_rows: i64 = sqlx::query_scalar(sql!(
        "SELECT COUNT(*) FROM snapshots WHERE sandbox_id = $1 AND type = 'disk'"
    ))
    .bind(fixture.sandbox_id)
    .fetch_one(pool)
    .await?;
    assert_eq!(disk_rows, 0);
    let disk: Option<(Option<SnapshotId>, bool)> = sqlx::query_as(sql!(
        "SELECT snapshot_id, orphaned_at IS NOT NULL
           FROM snapshot_storage_locations
          WHERE storage_connection_string = $1"
    ))
    .bind(dest.as_wire())
    .fetch_optional(pool)
    .await?;
    Ok((fixture, disk))
}

#[tokio::test]
async fn a_drop_whose_pin_moved_hands_its_prefix_to_the_sweeper() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    // Something re-pinned the row while it stayed `suspended`, so the seal
    // survived and the commit's pin check is what refuses: a node's report
    // of another full suspend artifact, which the marker setter records.
    let (_, disk) = lose_the_commit(&db.pool, |pool, sandbox_id, _| {
        async move {
            pplx_space_sandbox_store::artifact_marker::set_current_local_artifact(
                &mut *pool.acquire().await.expect("a connection"),
                sandbox_id,
                Some((
                    LocalArtifactId::from_uuid(Uuid::now_v7()),
                    ArtifactKind::Full,
                )),
                ArtifactOrigin::Suspend,
            )
            .await
            .expect("re-pin the row");
        }
        .boxed()
    })
    .await?;

    assert_eq!(
        disk,
        Some((None, true)),
        "the disk prefix is an orphan the sweeper takes"
    );
    Ok(())
}

#[tokio::test]
async fn a_drop_that_lost_its_seal_on_the_same_pin_keeps_its_prefix() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    // The seal lapsed, a wake claimed the row and a failed restore put it
    // back on the same pin: leaving `restoring` cleared the wake's lease.
    let (fixture, disk) = lose_the_commit(&db.pool, |pool, sandbox_id, _| {
        async move {
            use pplx_space_sandbox_store::restore_lease;
            pplx_space_sandbox_test_fixtures::aged::restore_lease_lapsed(&pool, sandbox_id)
                .await
                .expect("the seal lapses");
            restore_lease::claim_user_restore(&pool, sandbox_id, 60, Uuid::now_v7(), 60, None)
                .await
                .expect("claim the row")
                .expect("the wake claims the row");
            restore_lease::revert_restore_claim_lifecycle(
                &mut *pool.acquire().await.expect("a connection"),
                sandbox_id,
            )
            .await
            .expect("revert the claim");
        }
        .boxed()
    })
    .await?;

    // A retry derives the same prefix, so the staged row stays unowned and
    // un-orphaned (`snapshot_id = NULL, orphaned_at = NULL`).
    assert_eq!(disk, Some((None, false)));
    assert_eq!(
        MemoryDrop::eligibility(&Db::from(db.pool.clone()), fixture.sandbox_id).await?,
        None
    );
    Ok(())
}

#[tokio::test]
async fn a_newer_backup_of_the_pin_during_the_copy_doesnt_stop_the_commit() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let slot: Arc<Mutex<Option<(SandboxId, LocalArtifactId)>>> = Arc::default();
    let newer: Arc<Mutex<Option<SnapshotId>>> = Arc::default();
    let hook_slot = slot.clone();
    let hook_newer = newer.clone();
    let hook_pool = db.pool.clone();
    let objects = Arc::new(MapObjects {
        objects: Mutex::default(),
        copies: AtomicUsize::new(0),
        calls: AtomicUsize::new(0),
        on_write: Some(Box::new(move || {
            let (sandbox_id, artifact_id) = hook_slot.lock().expect("slot").expect("filled");
            let pool = hook_pool.clone();
            let newer = hook_newer.clone();
            async move {
                let id = insert_full_snapshot(&pool, sandbox_id, artifact_id, "0 seconds")
                    .await
                    .expect("newer snapshot");
                *newer.lock().expect("newer") = Some(id);
            }
            .boxed()
        })),
    });
    let fixture = Fixture::insert(&db.pool, &objects).await?;
    *slot.lock().expect("slot") = Some((fixture.sandbox_id, fixture.artifact_id));

    let outcome = MemoryDrop::new(objects.clone())
        .drop_memory(&Db::from(db.pool.clone()), fixture.sandbox_id)
        .await?;

    // The same artifact's bytes, so the commit's pin check still holds.
    let MemoryDropOutcome::Dropped(dropped) = outcome else {
        panic!("{outcome:?}");
    };
    // Retention keeps the newer row and may prune the one the seal read, so
    // the drop reports the newer one for an operator to point back at.
    assert_eq!(
        Some(dropped.retained_snapshot_id),
        *newer.lock().expect("newer")
    );
    assert_ne!(dropped.retained_snapshot_id, fixture.snapshot_id);
    Ok(())
}

/// A full snapshot of another artifact registered during the copy outranks
/// the pinned one. Once the row is on its disk, retention would rank the
/// newer sibling first and could prune the artifact the drop retains, so the
/// commit rolls back and refuses, lifting the seal and keeping the full pin.
#[tokio::test]
async fn a_newer_full_snapshot_of_another_artifact_during_the_copy_refuses_the_commit() -> TestResult
{
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let slot: Arc<Mutex<Option<SandboxId>>> = Arc::default();
    let hook_slot = slot.clone();
    let hook_pool = db.pool.clone();
    let objects = Arc::new(MapObjects {
        objects: Mutex::default(),
        copies: AtomicUsize::new(0),
        calls: AtomicUsize::new(0),
        on_write: Some(Box::new(move || {
            let sandbox_id = hook_slot.lock().expect("slot").expect("filled");
            let pool = hook_pool.clone();
            async move {
                insert_full_snapshot(
                    &pool,
                    sandbox_id,
                    LocalArtifactId::from_uuid(Uuid::now_v7()),
                    "0 seconds",
                )
                .await
                .expect("newer snapshot");
            }
            .boxed()
        })),
    });
    let fixture = Fixture::insert(&db.pool, &objects).await?;
    *slot.lock().expect("slot") = Some(fixture.sandbox_id);

    let outcome = MemoryDrop::new(objects.clone())
        .drop_memory(&Db::from(db.pool.clone()), fixture.sandbox_id)
        .await?;

    assert_eq!(
        outcome,
        MemoryDropOutcome::NotEligible(MemoryDropIneligible::Row(
            MemoryDropRefusal::NewerFullSnapshot
        ))
    );
    let (lifecycle, pinned, kind) = fixture.lifecycle(&db.pool).await?;
    assert_eq!(
        (lifecycle.as_str(), pinned, kind.as_str()),
        ("suspended", fixture.artifact_id, "full")
    );
    assert!(!memory_drop::sealed(&db.pool, fixture.sandbox_id).await?);
    Ok(())
}

/// A full snapshot of another artifact whose registration is still in flight
/// when the drop commits: its insert holds `FOR KEY SHARE` on the sandbox row,
/// so the commit waits on it, then sees it and refuses, rather than
/// committing a drop that the snapshot outranks once it lands.
#[tokio::test]
async fn a_full_snapshot_of_another_artifact_registering_at_the_commit_refuses_it() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(3).await? else {
        return Ok(());
    };
    let slot: Arc<Mutex<Option<SandboxId>>> = Arc::default();
    let registration: Arc<Mutex<Option<tokio::task::JoinHandle<TestResult<bool>>>>> =
        Arc::default();
    let hook_slot = slot.clone();
    let hook_pool = db.pool.clone();
    let hook_registration = registration.clone();
    let objects = Arc::new(MapObjects {
        objects: Mutex::default(),
        copies: AtomicUsize::new(0),
        calls: AtomicUsize::new(0),
        on_write: Some(Box::new(move || {
            let sandbox_id = hook_slot.lock().expect("slot").expect("filled");
            let pool = hook_pool.clone();
            let registration = hook_registration.clone();
            async move {
                let mut tx = pool.begin().await.expect("begin the registration");
                insert_full_snapshot_in(
                    &mut tx,
                    sandbox_id,
                    LocalArtifactId::from_uuid(Uuid::now_v7()),
                    "0 seconds",
                )
                .await
                .expect("newer snapshot");
                let pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
                    .fetch_one(&mut *tx)
                    .await
                    .expect("registration pid");
                // Keep the registration open until the commit waits on it,
                // or give up after 10 seconds and let the commit decide.
                let task = tokio::spawn(async move {
                    let give_up = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
                    let mut waited_on = false;
                    while tokio::time::Instant::now() < give_up {
                        waited_on = sqlx::query_scalar(sql!(
                            "SELECT EXISTS (
                                 SELECT 1 FROM pg_locks
                                  WHERE NOT granted AND $1 = ANY (pg_blocking_pids(pid))
                             )"
                        ))
                        .bind(pid)
                        .fetch_one(&mut *tx)
                        .await?;
                        if waited_on {
                            break;
                        }
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    }
                    tx.commit().await?;
                    Ok(waited_on)
                });
                *registration.lock().expect("registration") = Some(task);
            }
            .boxed()
        })),
    });
    let fixture = Fixture::insert(&db.pool, &objects).await?;
    *slot.lock().expect("slot") = Some(fixture.sandbox_id);

    let outcome = MemoryDrop::new(objects.clone())
        .drop_memory(&Db::from(db.pool.clone()), fixture.sandbox_id)
        .await?;
    let task = registration
        .lock()
        .expect("registration")
        .take()
        .expect("the copy started the registration");
    let waited_on = task.await??;

    assert!(waited_on, "the commit waited on the in-flight registration");
    assert_eq!(
        outcome,
        MemoryDropOutcome::NotEligible(MemoryDropIneligible::Row(
            MemoryDropRefusal::NewerFullSnapshot
        ))
    );
    let (lifecycle, pinned, kind) = fixture.lifecycle(&db.pool).await?;
    assert_eq!(
        (lifecycle.as_str(), pinned, kind.as_str()),
        ("suspended", fixture.artifact_id, "full")
    );
    assert!(!memory_drop::sealed(&db.pool, fixture.sandbox_id).await?);
    Ok(())
}

/// Objects whose metadata write runs `during`, then never finishes, so only
/// a cancellation ends it.
fn slow_objects(
    pool: PgPool,
    slot: Arc<Mutex<Option<SandboxId>>>,
    during: impl Fn(PgPool, SandboxId) -> BoxFuture<'static, ()> + Send + Sync + 'static,
) -> Arc<MapObjects> {
    let during = Arc::new(during);
    Arc::new(MapObjects {
        objects: Mutex::default(),
        copies: AtomicUsize::new(0),
        calls: AtomicUsize::new(0),
        on_write: Some(Box::new(move || {
            let sandbox_id = slot.lock().expect("slot").expect("filled");
            let pool = pool.clone();
            let during = during.clone();
            async move {
                during(pool.clone(), sandbox_id).await;
                std::future::pending::<()>().await
            }
            .boxed()
        })),
    })
}

const COPY_SEAL_TTL: std::time::Duration = std::time::Duration::from_secs(1);

/// Run a drop with a [`COPY_SEAL_TTL`] seal renewed every `renew_every`,
/// whose metadata write stays pending until the seal's state settles the
/// question, read by the database clock every 20 ms (one clock reading per
/// read, so a read can't find the seal both live and past its expiry): it
/// ends when a read finds the seal lapsed, or, with the seal live at every
/// read, once the database clock passes the expiry the first read saw, so
/// the copy has outlived a seal that nothing renewed. Returns the drop's
/// outcome and whether the seal was live at every read, or `None` if
/// neither happened within 30 seconds.
async fn copy_past_the_seal_ttl(
    pool: &PgPool,
    renew_every: std::time::Duration,
) -> TestResult<(MemoryDropOutcome, Option<bool>)> {
    let slot: Arc<Mutex<Option<SandboxId>>> = Arc::default();
    let sealed_throughout: Arc<Mutex<Option<bool>>> = Arc::default();
    let hook_slot = slot.clone();
    let hook_pool = pool.clone();
    let hook_sealed = sealed_throughout.clone();
    let objects = Arc::new(MapObjects {
        objects: Mutex::default(),
        copies: AtomicUsize::new(0),
        calls: AtomicUsize::new(0),
        on_write: Some(Box::new(move || {
            let sandbox_id = hook_slot.lock().expect("slot").expect("filled");
            let pool = hook_pool.clone();
            let sealed_throughout = hook_sealed.clone();
            async move {
                let give_up = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
                let mut first_expiry: Option<f64> = None;
                while tokio::time::Instant::now() < give_up {
                    let (live, expiry, now): (bool, f64, f64) = sqlx::query_as(sql!(
                        "SELECT restore_lease_token IS NOT NULL
                                    AND restore_lease_expires_at > read.at,
                                EXTRACT(EPOCH FROM restore_lease_expires_at)::float8,
                                EXTRACT(EPOCH FROM read.at)::float8
                           FROM sandboxes, (SELECT clock_timestamp() AS at) AS read
                          WHERE id = $1"
                    ))
                    .bind(sandbox_id)
                    .fetch_one(&pool)
                    .await
                    .expect("read the seal");
                    if !live {
                        *sealed_throughout.lock().expect("sealed") = Some(false);
                        return;
                    }
                    if now > *first_expiry.get_or_insert(expiry) {
                        *sealed_throughout.lock().expect("sealed") = Some(true);
                        return;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                }
            }
            .boxed()
        })),
    });
    let fixture = Fixture::insert(pool, &objects).await?;
    *slot.lock().expect("slot") = Some(fixture.sandbox_id);

    let outcome = MemoryDrop::new(objects.clone())
        .with_seal_timing(COPY_SEAL_TTL, renew_every)
        .drop_memory(&Db::from(pool.clone()), fixture.sandbox_id)
        .await?;

    let sealed = *sealed_throughout.lock().expect("sealed");
    Ok((outcome, sealed))
}

/// The seal never lapses during a copy that outlasts its TTL: every read
/// finds it live until the copy has outlived the expiry it first saw, so no
/// restore claim or other drop could take the row.
#[tokio::test]
async fn a_copy_longer_than_the_seal_ttl_keeps_its_seal_by_renewing_it() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };

    let (outcome, sealed) =
        copy_past_the_seal_ttl(&db.pool, std::time::Duration::from_millis(50)).await?;

    assert!(
        matches!(outcome, MemoryDropOutcome::Dropped(_)),
        "{outcome:?}"
    );
    assert_eq!(sealed, Some(true), "the seal was live at every read");
    Ok(())
}

/// The same copy without renewals sees the seal lapse, so the reads above
/// can catch a lapse. The renewal interval's first tick fires at once and
/// the next only after a minute, past the copy.
#[tokio::test]
async fn a_copy_longer_than_the_seal_ttl_without_renewals_lets_it_lapse() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };

    let (_, sealed) = copy_past_the_seal_ttl(&db.pool, std::time::Duration::from_secs(60)).await?;

    assert_eq!(sealed, Some(false), "a read found the seal lapsed");
    Ok(())
}

#[tokio::test]
async fn a_copy_whose_seal_was_taken_stops_at_the_next_renewal() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let slot: Arc<Mutex<Option<SandboxId>>> = Arc::default();
    // Another holder replaced the token mid-copy, as a retry does once a seal
    // lapses. The metadata write never finishes on its own, so the drop
    // returns only if a renewal finds the token gone and cancels the copy.
    let objects = slow_objects(db.pool.clone(), slot.clone(), |pool, sandbox_id| {
        async move {
            pplx_space_sandbox_test_fixtures::aged::restore_lease_taken_over(
                &pool,
                sandbox_id,
                Uuid::now_v7(),
            )
            .await
            .expect("take the seal");
        }
        .boxed()
    });
    let fixture = Fixture::insert(&db.pool, &objects).await?;
    *slot.lock().expect("slot") = Some(fixture.sandbox_id);
    let dest = CopyPlan::new(
        fixture.sandbox_id,
        &memory_drop::candidate(&db.pool, fixture.sandbox_id, CandidateRead::Plain)
            .await?
            .expect("eligible"),
    )
    .expect("plan")
    .dest;

    let drop = MemoryDrop::new(objects.clone()).with_seal_timing(
        std::time::Duration::from_secs(60),
        std::time::Duration::from_millis(50),
    );
    let error = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        drop.drop_memory(&Db::from(db.pool.clone()), fixture.sandbox_id),
    )
    .await
    .expect("a renewal cancels the copy")
    .expect_err("the seal was lost");

    assert_eq!(error.status(), axum::http::StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        objects.get(dest.parsed(), SnapshotFile::Metadata),
        None,
        "no publication marker"
    );
    let (lifecycle, pin, kind) = fixture.lifecycle(&db.pool).await?;
    assert_eq!(
        (lifecycle.as_str(), pin, kind.as_str()),
        ("suspended", fixture.artifact_id, "full")
    );
    // Still on the same pin, so the staged row stays present, unowned and
    // non-orphaned (`snapshot_id = NULL, orphaned_at = NULL`) for a retry.
    let staged: Option<(Option<SnapshotId>, bool)> = sqlx::query_as(sql!(
        "SELECT snapshot_id, orphaned_at IS NOT NULL
           FROM snapshot_storage_locations
          WHERE storage_connection_string = $1"
    ))
    .bind(dest.as_wire())
    .fetch_optional(&db.pool)
    .await?;
    assert_eq!(staged, Some((None, false)));
    Ok(())
}

#[tokio::test]
async fn a_copy_whose_staged_location_was_orphaned_stops_and_lifts_its_seal() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let slot: Arc<Mutex<Option<SandboxId>>> = Arc::default();
    // Staged location is marked orphaned mid-copy while this drop still holds
    // its seal: renewal extends the seal first, then `refresh_staged_on_renew`
    // sees the stage gone and aborts, so `copy_disk` must lift its own seal.
    let objects = slow_objects(db.pool.clone(), slot.clone(), |pool, sandbox_id| {
        async move {
            sqlx::query(sql!(
                "UPDATE snapshot_storage_locations
                    SET orphaned_at = NOW()
                  WHERE snapshot_id IS NULL
                    AND storage_connection_string LIKE '%' || $1::TEXT || '%'"
            ))
            .bind(sandbox_id.to_string())
            .execute(&pool)
            .await
            .expect("orphan staged location");
        }
        .boxed()
    });
    let fixture = Fixture::insert(&db.pool, &objects).await?;
    *slot.lock().expect("slot") = Some(fixture.sandbox_id);

    let drop = MemoryDrop::new(objects.clone()).with_seal_timing(
        std::time::Duration::from_secs(60),
        std::time::Duration::from_millis(50),
    );
    let error = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        drop.drop_memory(&Db::from(db.pool.clone()), fixture.sandbox_id),
    )
    .await
    .expect("a renewal cancels the copy")
    .expect_err("staged location was lost");

    assert_eq!(error.status(), axum::http::StatusCode::SERVICE_UNAVAILABLE);
    assert!(
        !memory_drop::sealed(&db.pool, fixture.sandbox_id).await?,
        "lost stage lifts the freshly renewed seal"
    );
    Ok(())
}

/// A queued fork whose source is `sandbox_id`.
pub(super) async fn queue_fork(pool: &PgPool, sandbox_id: SandboxId) {
    sqlx::query(sql!(
        "INSERT INTO public_operations
             (operation_id, org_id, kind, target_type, target_id, state)
         VALUES ($1, $2::UUID, 'fork_sandbox', 'sandbox', $3, 'queued')"
    ))
    .bind(Uuid::now_v7())
    .bind(SEED_ORG_ID)
    .bind(sandbox_id.to_string())
    .execute(pool)
    .await
    .expect("queue the fork");
}

#[tokio::test]
async fn a_drop_under_a_queued_fork_is_refused_without_copying() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let objects = Arc::new(MapObjects::default());
    let fixture = Fixture::insert(&db.pool, &objects).await?;
    queue_fork(&db.pool, fixture.sandbox_id).await;
    let before = objects.objects.lock().expect("objects").len();

    let outcome = MemoryDrop::new(objects.clone())
        .drop_memory(&Db::from(db.pool.clone()), fixture.sandbox_id)
        .await?;

    assert_eq!(
        outcome,
        MemoryDropOutcome::NotEligible(MemoryDropIneligible::ForkActive)
    );
    assert_eq!(
        MemoryDrop::eligibility(&Db::from(db.pool.clone()), fixture.sandbox_id).await?,
        Some(MemoryDropIneligible::ForkActive)
    );
    assert_eq!(fixture.lifecycle(&db.pool).await?.0, "suspended");
    assert_eq!(objects.objects.lock().expect("objects").len(), before);
    Ok(())
}

#[tokio::test]
async fn a_fork_queued_during_the_copy_keeps_the_suspend_artifact() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let slot: Arc<Mutex<Option<SandboxId>>> = Arc::default();
    let hook_slot = slot.clone();
    let hook_pool = db.pool.clone();
    let objects = Arc::new(MapObjects {
        objects: Mutex::default(),
        copies: AtomicUsize::new(0),
        calls: AtomicUsize::new(0),
        on_write: Some(Box::new(move || {
            let sandbox_id = hook_slot.lock().expect("slot").expect("filled");
            let pool = hook_pool.clone();
            async move { queue_fork(&pool, sandbox_id).await }.boxed()
        })),
    });
    let fixture = Fixture::insert(&db.pool, &objects).await?;
    *slot.lock().expect("slot") = Some(fixture.sandbox_id);

    let outcome = MemoryDrop::new(objects.clone())
        .drop_memory(&Db::from(db.pool.clone()), fixture.sandbox_id)
        .await?;

    assert_eq!(
        outcome,
        MemoryDropOutcome::NotEligible(MemoryDropIneligible::ForkActive)
    );
    let (lifecycle, pin, _) = fixture.lifecycle(&db.pool).await?;
    assert_eq!(
        (lifecycle.as_str(), pin),
        ("suspended", fixture.artifact_id)
    );
    // The snapshot row and location the fork froze are both still live.
    let source = storage_uri(fixture.sandbox_id, fixture.snapshot_id);
    assert_eq!(
        fixture.locations(&db.pool).await?.get(&source).copied(),
        Some(Some(fixture.snapshot_id))
    );
    Ok(())
}

#[tokio::test]
async fn an_unusable_object_store_fails_retryably_and_leaves_the_row() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let objects = Arc::new(MapObjects::default());
    let fixture = Fixture::insert(&db.pool, &objects).await?;
    objects.objects.lock().expect("objects").clear();

    let error = MemoryDrop::new(objects.clone())
        .drop_memory(&Db::from(db.pool.clone()), fixture.sandbox_id)
        .await
        .expect_err("the object store failed");

    assert_eq!(error.status(), axum::http::StatusCode::SERVICE_UNAVAILABLE);
    let (lifecycle, pin, _) = fixture.lifecycle(&db.pool).await?;
    assert_eq!(
        (lifecycle.as_str(), pin),
        ("suspended", fixture.artifact_id)
    );
    Ok(())
}

/// A wake of a dropped row answers the retryable 503 before any pod exists:
/// no restore path boots a disk into a sandbox from `suspended` yet.
#[cfg(feature = "kubernetes")]
#[tokio::test(flavor = "current_thread")]
async fn a_wake_of_a_dropped_sandbox_is_a_retryable_503_without_a_pod() -> TestResult {
    use crate::controllers::sandbox::SandboxController;
    use crate::controllers::sandbox::lifecycle::SandboxAction;
    use crate::controllers::substrate::kubernetes::test_fixtures::{
        mock_kubernetes_client, substrate_with_store_and_client,
    };
    use crate::metrics::sandbox::api::SandboxApiMetricIdentity;

    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let objects = Arc::new(MapObjects::default());
    let fixture = Fixture::insert(&db.pool, &objects).await?;
    assert!(matches!(
        MemoryDrop::new(objects.clone())
            .drop_memory(&Db::from(db.pool.clone()), fixture.sandbox_id)
            .await?,
        MemoryDropOutcome::Dropped(_)
    ));
    let pod_creates = Arc::new(Mutex::new(Vec::new()));
    let substrate = substrate_with_store_and_client(
        db.pool.clone(),
        mock_kubernetes_client(pod_creates.clone()),
    );
    let controller = SandboxController::new(
        crate::controllers::substrate::Substrate::from_kubernetes(substrate),
    );

    for action in [
        SandboxAction::Restore,
        SandboxAction::Start,
        SandboxAction::Wake,
    ] {
        let sandbox = crate::controllers::sandbox::fetch_sandbox(&db.pool, fixture.sandbox_id)
            .await?
            .expect("sandbox row exists");
        let error = controller
            .action(
                &Db::from(db.pool.clone()),
                fixture.sandbox_id,
                Some(&sandbox),
                SandboxApiMetricIdentity::native(action.as_str()),
                action,
                None,
                crate::controllers::substrate::ActivationClient::Native,
            )
            .await
            .expect_err("a dropped row can't restore yet");
        assert_eq!(
            error.status(),
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            "{action:?}: {error:?}"
        );
        let (lifecycle, _, kind) = fixture.lifecycle(&db.pool).await?;
        assert_eq!((lifecycle.as_str(), kind.as_str()), ("suspended", "disk"));
    }
    assert!(pod_creates.lock().expect("pod creates").is_empty());
    Ok(())
}

/// A wake of a row a memory drop holds sealed answers a retryable 503 before
/// any pod exists, and leaves the seal for the drop to commit.
#[cfg(feature = "kubernetes")]
#[tokio::test(flavor = "current_thread")]
async fn a_wake_of_a_sealed_sandbox_is_a_retryable_503_without_a_pod() -> TestResult {
    use crate::controllers::sandbox::SandboxController;
    use crate::controllers::sandbox::lifecycle::SandboxAction;
    use crate::controllers::substrate::kubernetes::test_fixtures::{
        mock_kubernetes_client, set_ready_wait_budget, substrate_with_store_and_client,
    };
    use crate::metrics::sandbox::api::SandboxApiMetricIdentity;

    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let objects = Arc::new(MapObjects::default());
    let fixture = Fixture::insert(&db.pool, &objects).await?;
    let token = Uuid::now_v7();
    let mut tx = db.pool.begin().await?;
    // A 300 s seal exceeds `DEFAULT_BLOCKING_WAIT_TIMEOUT`, so even a default
    // blocking wake or restore sees a live seal rather than one that expires
    // mid-wait once the substrate bounds its wait on active seals.
    memory_drop::seal(
        &mut *tx,
        fixture.sandbox_id,
        token,
        std::time::Duration::from_secs(300),
    )
    .await?
    .expect("eligible");
    tx.commit().await?;
    let pod_creates = Arc::new(Mutex::new(Vec::new()));
    let mut substrate = substrate_with_store_and_client(
        db.pool.clone(),
        mock_kubernetes_client(pod_creates.clone()),
    );
    // Shorten the substrate readiness ceiling so default `None`-request
    // `Restore` and `Wake` controller actions (`Wake` always forwards
    // `DEFAULT_BLOCKING_WAIT_TIMEOUT`) stay fast while exercising the full
    // `SandboxController::action` path.
    set_ready_wait_budget(
        &mut substrate,
        std::time::Duration::from_millis(100),
        std::time::Duration::from_millis(25),
    );
    let controller = SandboxController::new(
        crate::controllers::substrate::Substrate::from_kubernetes(substrate.clone()),
    );

    for action in [SandboxAction::Restore, SandboxAction::Wake] {
        let sandbox = crate::controllers::sandbox::fetch_sandbox(&db.pool, fixture.sandbox_id)
            .await?
            .expect("sandbox row exists");
        let error = controller
            .action(
                &Db::from(db.pool.clone()),
                fixture.sandbox_id,
                Some(&sandbox),
                SandboxApiMetricIdentity::native(action.as_str()),
                action,
                None,
                crate::controllers::substrate::ActivationClient::Native,
            )
            .await
            .expect_err("a sealed row can't restore yet");
        assert_eq!(
            error.status(),
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            "{action:?}: {error:?}"
        );
        assert_eq!(fixture.lifecycle(&db.pool).await?.0, "suspended");
    }

    let sandbox = crate::controllers::sandbox::fetch_sandbox(&db.pool, fixture.sandbox_id)
        .await?
        .expect("sandbox row exists");
    let restore_req = crate::models::SandboxActivationRequest {
        blocking: Some(true),
        ready_timeout_secs: Some(1),
    };
    let error = controller
        .action(
            &Db::from(db.pool.clone()),
            fixture.sandbox_id,
            Some(&sandbox),
            SandboxApiMetricIdentity::native("restore"),
            SandboxAction::Restore,
            Some(restore_req),
            crate::controllers::substrate::ActivationClient::Native,
        )
        .await
        .expect_err("a sealed row can't restore while the seal outlives ready_timeout");
    assert_eq!(error.status(), axum::http::StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(fixture.lifecycle(&db.pool).await?.0, "suspended");

    // Also exercise `SubstrateAdapter::wake_execution` directly with an
    // explicit caller-supplied 50 ms timeout independent of the controller's
    // fixed `DEFAULT_BLOCKING_WAIT_TIMEOUT`.
    let wake_err = crate::controllers::ControllerError::from(
        pplx_space_substrate::SubstrateAdapter::wake_execution(
            &substrate,
            SandboxApiMetricIdentity::native("wake"),
            &sandbox,
            std::time::Duration::from_millis(50),
            None,
            pplx_space_substrate::RecoveryCharge::exempt_for_tests(),
        )
        .await
        .expect_err("wake bounds its wait on an active seal"),
    );
    assert_eq!(
        wake_err.status(),
        axum::http::StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(fixture.lifecycle(&db.pool).await?.0, "suspended");
    assert!(pod_creates.lock().expect("pod creates").is_empty());
    assert!(memory_drop::sealed(&db.pool, fixture.sandbox_id).await?);
    Ok(())
}

#[path = "encrypted_tests.rs"]
mod encrypted_tests;
