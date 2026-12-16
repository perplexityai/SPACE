use std::sync::Arc;
use std::sync::atomic::Ordering;

use pplx_space_artifact_model::{SnapshotArtifact as SnapshotFile, StorageUri};
use pplx_space_content_digest::ContentHash;
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, try_pg_test_db};
use pplx_space_execution_spec::SnapshotExecutionMetadata;
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_store::restore_lease;
use pplx_space_snapshot_model::LocalArtifactId;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use serde_json::{Value, json};
use sqlx::PgPool;
use uuid::Uuid;

use super::{
    Fixture, MapObjects, MemoryDrop, MemoryDropIneligible, MemoryDropOutcome, PARENT, WrittenDisk,
    candidate_at, candidate_under, execution, full_metadata, insert_full_snapshot, project,
    repoint_to_full, storage_uri,
};

const TEMPLATE_DIGEST: &str =
    "sha256:5e0f1d2c3b4a59687766554433221100ffeeddccbbaa99887766554433221100";

fn encrypted_full_metadata(sandbox_id: SandboxId, candidate: &super::MemoryDropCandidate) -> Value {
    let mut metadata = full_metadata(sandbox_id, candidate);
    metadata["encrypted"] = json!(true);
    metadata["source"]["content_hash"] = json!(TEMPLATE_DIGEST);
    metadata
}

#[test]
fn an_encrypted_full_artifact_projects_to_cow_luks() {
    let sandbox_id = SandboxId::new();
    let mut candidate = candidate_under(sandbox_id, PARENT);
    candidate.volume_encryption = true;
    let digest: ContentHash = TEMPLATE_DIGEST.parse().expect("digest");

    let metadata = encrypted_full_metadata(sandbox_id, &candidate);
    let (projected, rootfs, written) =
        project(&metadata, sandbox_id, &candidate).expect("projects");
    assert_eq!(rootfs, SnapshotFile::EncryptedRootfsCow);
    assert_eq!(
        written,
        WrittenDisk {
            rootfs_size: Some(4),
            content_hash: Some(digest),
        }
    );
    assert_eq!(projected["artifact_kind"], "disk");
    assert_eq!(projected["artifact_origin"], "stop");
    assert_eq!(projected["encrypted"], true);
    assert_eq!(projected["size_bytes"], 4);
    assert_eq!(projected["rootfs_size_bytes"], 4);
    assert!(projected.get("rootfs_diff_format").is_none());
    assert!(projected.get("rootfs_encryption_source").is_none());
    assert!(projected.get("rootfs_send_source_id").is_none());
    assert!(projected.get("artifact_snapshot_name").is_none());
    let parsed_execution: SnapshotExecutionMetadata =
        serde_json::from_value(projected["execution"].clone()).expect("execution");
    assert_eq!(parsed_execution, execution());

    // Encrypted snapshots that predate `rootfs_size_bytes` preserve `size_bytes`
    // in `metadata.json` as the staging upper bound and leave the database
    // disk size unset.
    let mut legacy = metadata;
    legacy
        .as_object_mut()
        .expect("object")
        .remove("rootfs_size_bytes");
    let (projected, rootfs, written) = project(&legacy, sandbox_id, &candidate).expect("projects");
    assert_eq!(rootfs, SnapshotFile::EncryptedRootfsCow);
    assert_eq!(
        written,
        WrittenDisk {
            rootfs_size: None,
            content_hash: Some(digest),
        }
    );
    assert_eq!(projected["size_bytes"], 9000);
    assert!(projected.get("rootfs_size_bytes").is_none());
}

#[test]
fn an_encrypted_artifact_the_projection_cant_vouch_for_is_refused() {
    let sandbox_id = SandboxId::new();
    let mut encrypted = candidate_under(sandbox_id, PARENT);
    encrypted.volume_encryption = true;
    for (label, mutate) in [
        (
            "non-boolean encrypted flag",
            (|m: &mut Value| m["encrypted"] = json!("yes")) as fn(&mut Value),
        ),
        ("plaintext metadata on encrypted sandbox", |m| {
            m["encrypted"] = json!(false);
        }),
        ("missing encrypted flag on encrypted sandbox", |m| {
            m.as_object_mut().unwrap().remove("encrypted");
        }),
        ("foreign encryption source", |m| {
            m["rootfs_encryption_source"] = json!(SandboxId::new().to_string());
        }),
        ("missing template content hash", |m| {
            m["source"].as_object_mut().unwrap().remove("content_hash");
        }),
        ("invalid template content hash", |m| {
            m["source"]["content_hash"] = json!("not-a-digest");
        }),
        ("invalid rootfs_size_bytes", |m| {
            m["rootfs_size_bytes"] = json!("four");
        }),
        ("zero rootfs_size_bytes", |m| {
            m["rootfs_size_bytes"] = json!(0);
        }),
        ("legacy encrypted without size_bytes", |m| {
            let obj = m.as_object_mut().unwrap();
            obj.remove("rootfs_size_bytes");
            obj.remove("size_bytes");
        }),
        ("legacy encrypted with zero size_bytes", |m| {
            m.as_object_mut().unwrap().remove("rootfs_size_bytes");
            m["size_bytes"] = json!(0);
        }),
    ] {
        let mut metadata = encrypted_full_metadata(sandbox_id, &encrypted);
        mutate(&mut metadata);
        assert!(
            project(&metadata, sandbox_id, &encrypted).is_err(),
            "{label} should refuse"
        );
    }

    let other_digest = "sha256:0000000000000000000000000000000000000000000000000000000000000000";
    for (label, sandbox_hash, snapshot_hash) in [
        ("mismatched sandbox digest", Some(other_digest), None),
        ("non-digest sandbox hash", Some("not-a-digest"), None),
        ("mismatched snapshot digest", None, Some(other_digest)),
        ("non-digest snapshot hash", None, Some("not-a-digest")),
    ] {
        let mut bad = encrypted.clone();
        bad.sandbox_content_hash = sandbox_hash.map(str::to_owned);
        bad.snapshot_content_hash = snapshot_hash.map(str::to_owned);
        let metadata = encrypted_full_metadata(sandbox_id, &bad);
        assert_eq!(
            project(&metadata, sandbox_id, &bad),
            Err("template content hash mismatch"),
            "{label} should refuse"
        );
    }
}

#[tokio::test]
async fn dropping_an_encrypted_sandbox_copies_cow_luks_and_retains_snapshot_luks() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    async fn insert_encrypted(
        pool: &PgPool,
        sandbox_hash: &str,
        snapshot_hash: Option<&str>,
        mutate: impl FnOnce(&mut Value),
    ) -> TestResult<(Arc<MapObjects>, Fixture)> {
        let objects = Arc::new(MapObjects::default());
        let sandbox_id = SandboxId::new();
        let artifact_id = LocalArtifactId::from_uuid(Uuid::now_v7());
        crate::test_support::seed_encrypted_suspended_off_a_gone_node(
            pool,
            sandbox_id,
            pplx_space_accounts::UserId::from_uuid(SEED_USER_ID),
            pplx_space_accounts::OrgId::from_uuid(SEED_ORG_ID),
            artifact_id,
            sandbox_hash,
        )
        .await?;
        let snapshot_id = insert_full_snapshot(pool, sandbox_id, artifact_id, "1 hour").await?;
        if let Some(hash) = snapshot_hash {
            sqlx::query(sql!("UPDATE snapshots SET content_hash = $2 WHERE id = $1"))
                .bind(snapshot_id)
                .bind(hash)
                .execute(pool)
                .await?;
        }
        let fixture = Fixture {
            sandbox_id,
            artifact_id,
            snapshot_id,
        };
        let mut candidate = candidate_at(String::new());
        candidate.pinned_artifact_id = fixture.artifact_id;
        candidate.full_snapshot_id = fixture.snapshot_id;
        candidate.volume_encryption = true;
        let mut metadata = encrypted_full_metadata(fixture.sandbox_id, &candidate);
        mutate(&mut metadata);
        let source = fixture.source();
        objects.put(
            &source,
            SnapshotFile::Metadata,
            serde_json::to_vec(&metadata)?,
        );
        objects.put(
            &source,
            SnapshotFile::EncryptedRootfsCow,
            b"sealed".to_vec(),
        );
        objects.put(
            &source,
            SnapshotFile::EncryptedSnapshotVolume,
            b"vmstate+mem".to_vec(),
        );
        Ok((objects, fixture))
    }

    let bare_hex = TEMPLATE_DIGEST.strip_prefix("sha256:").expect("sha256");
    for has_rootfs_size in [true, false] {
        let (objects, fixture) = insert_encrypted(
            &db.pool,
            if has_rootfs_size {
                TEMPLATE_DIGEST
            } else {
                bare_hex
            },
            (!has_rootfs_size).then_some(bare_hex),
            |metadata| {
                if has_rootfs_size {
                    metadata["rootfs_size_bytes"] = json!(6);
                } else {
                    metadata
                        .as_object_mut()
                        .expect("object")
                        .remove("rootfs_size_bytes");
                }
            },
        )
        .await?;
        let source = fixture.source();
        let before = fixture.lifecycle_changed_at(&db.pool).await?;
        let db_ref = Db::from(db.pool.clone());
        let drop = MemoryDrop::new(objects.clone());
        assert_eq!(
            MemoryDrop::eligibility(&db_ref, fixture.sandbox_id).await?,
            None
        );

        let outcome = if has_rootfs_size {
            drop.drop_memory(&db_ref, fixture.sandbox_id).await?
        } else {
            let token = Uuid::now_v7();
            assert!(
                restore_lease::claim_user_restore(
                    &db.pool,
                    fixture.sandbox_id,
                    60,
                    token,
                    60,
                    None
                )
                .await?
                .is_some()
            );
            drop.drop_for_restore(&db_ref, fixture.sandbox_id, token, None)
                .await?
        };

        let MemoryDropOutcome::Dropped(dropped) = outcome else {
            panic!("expected a drop, got {outcome:?}");
        };
        let (lifecycle, pin, kind) = fixture.lifecycle(&db.pool).await?;
        assert_eq!(
            (lifecycle.as_str(), pin, kind.as_str()),
            ("suspended", dropped.disk_artifact_id, "disk")
        );
        if has_rootfs_size {
            assert_eq!(fixture.lifecycle_changed_at(&db.pool).await?, before);
        }
        let (encrypted, lease_cleared): (bool, bool) = sqlx::query_as(sql!(
            "SELECT volume_encryption,
                    restore_lease_token IS NULL AND restore_lease_expires_at IS NULL
               FROM sandboxes
              WHERE id = $1"
        ))
        .bind(fixture.sandbox_id)
        .fetch_one(&db.pool)
        .await?;
        assert!(encrypted);
        assert!(lease_cleared);

        let (size, content_hash): (Option<i64>, Option<String>) = sqlx::query_as(sql!(
            "SELECT size_bytes, content_hash FROM snapshots WHERE id = $1"
        ))
        .bind(dropped.disk_snapshot_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(size, has_rootfs_size.then_some(6));
        assert_eq!(content_hash.as_deref(), Some(TEMPLATE_DIGEST));

        let dest = StorageUri::parse(&storage_uri(fixture.sandbox_id, dropped.disk_snapshot_id))?;
        assert_eq!(
            objects.get(&dest, SnapshotFile::EncryptedRootfsCow),
            Some(b"sealed".to_vec())
        );
        assert_eq!(
            objects.get(&dest, SnapshotFile::EncryptedSnapshotVolume),
            None
        );
        assert_eq!(
            objects.get(&source, SnapshotFile::EncryptedSnapshotVolume),
            Some(b"vmstate+mem".to_vec())
        );
        let disk_metadata: Value = serde_json::from_slice(
            &objects
                .get(&dest, SnapshotFile::Metadata)
                .expect("disk metadata"),
        )?;
        assert_eq!(disk_metadata["encrypted"], true);
        assert_eq!(
            disk_metadata["size_bytes"],
            if has_rootfs_size { 6 } else { 9000 }
        );
        assert_eq!(
            disk_metadata.get("rootfs_size_bytes"),
            has_rootfs_size.then_some(&json!(6))
        );

        repoint_to_full(&db.pool, &fixture).await?;
        let copies = objects.copies.load(Ordering::SeqCst);
        let reused = if has_rootfs_size {
            let token = Uuid::now_v7();
            assert!(
                restore_lease::claim_user_restore(
                    &db.pool,
                    fixture.sandbox_id,
                    60,
                    token,
                    60,
                    None
                )
                .await?
                .is_some()
            );
            drop.drop_for_restore(&db_ref, fixture.sandbox_id, token, None)
                .await?
        } else {
            drop.drop_memory(&db_ref, fixture.sandbox_id).await?
        };
        assert_eq!(reused, MemoryDropOutcome::Dropped(dropped));
        assert_eq!(objects.copies.load(Ordering::SeqCst), copies);
    }

    let (objects, fixture) = insert_encrypted(
        &db.pool,
        "sha256:0000000000000000000000000000000000000000000000000000000000000000",
        None,
        |_| {},
    )
    .await?;
    assert_eq!(
        MemoryDrop::new(objects.clone())
            .drop_memory(&Db::from(db.pool.clone()), fixture.sandbox_id)
            .await?,
        MemoryDropOutcome::NotEligible(MemoryDropIneligible::Metadata(
            "template content hash mismatch"
        ))
    );
    assert_eq!(objects.objects.lock().expect("objects").len(), 3);
    Ok(())
}
