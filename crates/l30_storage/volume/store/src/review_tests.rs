//! Where a registered layer is recorded and who may register a merge, on both
//! stores, and what the stand-in answers after an unknown attach.

use pplx_space_accounts::{NodeId, OrgId, UserId};
use pplx_space_artifact_model::VolumeId;
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, pg_test_db};
use pplx_space_postgres_pool::{Db, Executor};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use uuid::Uuid;

use crate::contract::{
    Attach, Attached, ClearMerged, EndProof, LayerBucket, LayerId, MountAnswer, MountFailure,
    MountRequest, MountResult, NewMount, Refusal, SandboxMountId, SaveLayer, StartOf, StepError,
    VolumeAttachmentId, VolumeMounts, VolumeSteps, WriteClaim,
};
use crate::in_use_tests::new_sandbox;
use crate::layer::{self, InsertLayer, InsertMerged, LayerStorage, NewLayer};
use crate::memory::{MemTx, MemVolumes};
use crate::{NewVolume, insert_volume};

const SLOTS: u32 = 8;

fn bucket() -> LayerBucket {
    LayerBucket {
        bucket: "layers".to_owned(),
        key_prefix: "test".to_owned(),
    }
}

/// A layer that names another one's object.
fn layer_of(node: NodeId) -> NewLayer {
    NewLayer {
        id: Uuid::now_v7(),
        storage: LayerStorage::S3 {
            bucket: "other".to_owned(),
            object_key: "someone/else".to_owned(),
        },
        size_bytes: 1,
        content_sha256: "a".repeat(64),
        source_node_id: node.as_uuid(),
    }
}

fn placed(org: OrgId, volume: VolumeId, new: &NewLayer) -> LayerStorage {
    bucket().place(org, volume, new).storage
}

#[tokio::test]
async fn postgres_records_a_layer_at_its_own_place_for_a_writer_only() -> TestResult {
    let db = pg_test_db().await?;
    let org = OrgId::from_uuid(SEED_ORG_ID);
    let volume = VolumeId::from_uuid(Uuid::now_v7());
    let new = NewVolume {
        id: volume.as_uuid(),
        org_id: org,
        user_id: UserId::from_uuid(SEED_USER_ID),
        tenant_id: None,
        created_by: None,
        limit_mib: 1,
    };
    insert_volume(&db.pool, &new).await?;
    let sandbox = new_sandbox(&db.pool).await?;
    let attachment = Uuid::now_v7();
    sqlx::query(sql!(
        "INSERT INTO volume_attachments (id, volume_id, sandbox_id, access, slot)
         VALUES ($1, $2, $3, 'read', 0)"
    ))
    .bind(attachment)
    .bind(volume.as_uuid())
    .bind(sandbox)
    .execute(&db.pool)
    .await?;
    let token: i64 = sqlx::query_scalar(sql!("SELECT fencing_token FROM volumes WHERE id = $1"))
        .bind(volume.as_uuid())
        .fetch_one(&db.pool)
        .await?;
    let claim = WriteClaim {
        volume_id: volume,
        attachment_id: VolumeAttachmentId::from_uuid(attachment),
        fencing_token: token,
    };
    let node = NodeId::new();
    let mut tx = Db::from(db.pool.clone()).begin().await?;

    let merged = layer_of(node);
    let refused = layer::insert_merged_layer(&mut tx, &claim, None, &merged, &bucket()).await?;
    assert_eq!(refused, InsertMerged::ReadOnly);
    assert_eq!(layer::layer_stack(&mut tx, merged.id).await?, []);
    sqlx::query(sql!(
        "UPDATE volume_attachments SET access = 'write' WHERE id = $1"
    ))
    .bind(attachment)
    .execute(Executor::into_sqlx(&mut tx))
    .await?;
    let taken = layer::insert_merged_layer(&mut tx, &claim, None, &merged, &bucket()).await?;
    assert_eq!(taken, InsertMerged::Inserted);

    let plain = layer_of(node);
    let volume_id = volume.as_uuid();
    let inserted = layer::insert_layer(&mut tx, volume_id, None, &plain, &bucket()).await?;
    assert_eq!(inserted, InsertLayer::Inserted);
    for new in [merged, plain] {
        let stack = layer::layer_stack(&mut tx, new.id).await?;
        let storage: Vec<_> = stack.into_iter().map(|layer| layer.storage).collect();
        assert_eq!(storage, [placed(org, volume, &new)]);
    }
    Ok(())
}

struct World {
    db: MemVolumes,
    org: OrgId,
    volume: VolumeId,
    sandbox: SandboxId,
    node: NodeId,
    mounts: [SandboxMountId; 2],
    attached: Attached,
}

impl World {
    /// A volume at two paths of a sandbox, attached and not yet reported.
    async fn new() -> Self {
        Self::with(false).await
    }

    async fn with(read_only: bool) -> Self {
        let db = MemVolumes::new();
        let org = OrgId::from_uuid(SEED_ORG_ID);
        let volume = VolumeId::from_uuid(Uuid::now_v7());
        db.insert_volume(volume, "s3").await;
        db.set_volume_owner(volume, org, 1).await;
        let sandbox = SandboxId::new();
        let node = NodeId::new();
        db.set_sandbox_node(sandbox, node).await;
        let mounts = [(); 2].map(|()| SandboxMountId::from_uuid(Uuid::now_v7()));
        let new: Vec<_> = mounts
            .iter()
            .zip(["/a", "/b"])
            .map(|(&mount_id, path)| NewMount {
                mount_id,
                path,
                read_only: read_only && path == "/b",
                subpath: None,
            })
            .collect();
        let request = MountRequest {
            operation_id: Uuid::now_v7(),
            sandbox_id: sandbox,
            volumes: vec![VolumeMounts {
                volume_id: volume,
                mounts: &new,
            }],
        };
        let mut tx = db.begin().await;
        tx.request_mounts(&request).await.unwrap();
        if read_only {
            tx.cancel_mount(mounts[0]).await.unwrap();
        }
        let vm = node.to_string();
        let answer = tx
            .attach_for_new_vm(sandbox, node, &vm, SLOTS, &[volume], &[])
            .await
            .unwrap();
        let (Attach::Done(attached) | Attach::AlreadyDone(attached)) = answer;
        tx.commit().unwrap();
        Self {
            db,
            org,
            volume,
            sandbox,
            node,
            mounts,
            attached,
        }
    }

    fn claim(&self) -> WriteClaim {
        let attachment = &self.attached.volumes[0].attachment;
        WriteClaim {
            volume_id: self.volume,
            attachment_id: attachment.attachment_id,
            fencing_token: attachment.fencing_token,
        }
    }

    fn results(&self, failure: Option<MountFailure>) -> [MountResult; 2] {
        self.mounts.map(|mount_id| MountResult {
            mount_id,
            attachment_id: self.claim().attachment_id,
            failure,
        })
    }

    async fn report(
        &self,
        tx: &mut MemTx,
        results: &[MountResult],
    ) -> Result<MountAnswer, StepError> {
        let vm = self.node.to_string();
        tx.report_start_mounts(self.sandbox, self.node, &vm, StartOf::Create, results)
            .await
    }
}

#[tokio::test]
async fn the_stand_in_records_a_merge_at_its_own_place_for_a_writer_only() {
    let w = World::with(true).await;
    let mut tx = w.db.begin().await;
    let merged = layer_of(w.node);
    let refused = tx
        .insert_merged_layer(&w.claim(), None, &merged, &bucket())
        .await;
    assert_eq!(refused.unwrap(), InsertMerged::ReadOnly);

    let w = World::new().await;
    let mut tx = w.db.begin().await;
    let taken = tx
        .insert_merged_layer(&w.claim(), None, &merged, &bucket())
        .await;
    assert_eq!(taken.unwrap(), InsertMerged::Inserted);
    let stack = tx.layer_stack(merged.id).await.unwrap();
    assert_eq!(stack[0].storage, placed(w.org, w.volume, &merged));
    // Only registered, so in no volume's list.
    let page = tx.layers_to_back_up(w.node.as_uuid(), None, 10).await;
    assert_eq!(page.unwrap().layers, []);
}

#[tokio::test]
async fn an_unknown_attach_keeps_the_writable_attachment_until_the_node_says() {
    let w = World::new().await;
    let id = w.claim().attachment_id;
    let mut tx = w.db.begin().await;
    for mount in w.mounts {
        let reason = MountFailure::AttachOutcomeUnknown;
        tx.fail_mount(mount, id, reason).await.unwrap();
    }
    let node = NodeId::new();
    tx.commit().unwrap();
    w.db.set_sandbox_node(w.sandbox, node).await;
    let vm = node.to_string();
    let mut tx = w.db.begin().await;
    let refused = tx
        .attach_for_new_vm(w.sandbox, node, &vm, SLOTS, &[], &[])
        .await;
    assert!(matches!(
        refused,
        Err(StepError::Refused(Refusal::UnsavedAttachmentOpen { attachment_id, .. }))
            if attachment_id == id
    ));
    for proof in [
        EndProof::MachineLost,
        EndProof::AttachNeverSent { attachment_id: id },
    ] {
        assert_eq!(tx.end_attachments(&[id], proof).await.unwrap().ended, []);
    }
    let ended = tx.end_attachments(&[id], EndProof::NodeHoldsNothing).await;
    assert_eq!(ended.unwrap().ended[0].attachment_id, id);
    let attached = tx
        .attach_for_new_vm(w.sandbox, node, "next", SLOTS, &[], &[])
        .await;
    // The failed mounts ask for nothing, so the new run attaches nothing.
    assert!(matches!(
        attached,
        Ok(Attach::Done(_) | Attach::AlreadyDone(_))
    ));
}

#[tokio::test]
async fn an_unknown_start_keeps_the_attachment_of_an_empty_volume() {
    let w = World::new().await;
    let mut tx = w.db.begin().await;
    let results = w.results(Some(MountFailure::AttachOutcomeUnknown));
    for _ in 0..2 {
        assert_eq!(
            w.report(&mut tx, &results).await.unwrap(),
            MountAnswer::Done
        );
    }
    let holds = tx.node_volume_holds(w.node).await.unwrap();
    assert_eq!(holds.open_attachments, 1);
}

#[tokio::test]
async fn a_start_report_is_whole_before_it_is_a_repeat() {
    let w = World::new().await;
    let mut tx = w.db.begin().await;
    let results = w.results(None);
    let bad = |answer: Result<MountAnswer, StepError>| {
        matches!(answer, Err(StepError::Refused(Refusal::BadMountList)))
    };
    assert!(bad(w.report(&mut tx, &[]).await));
    assert!(bad(w.report(&mut tx, &results[..1]).await));
    assert_eq!(
        w.report(&mut tx, &results).await.unwrap(),
        MountAnswer::Done
    );
    assert!(bad(w.report(&mut tx, &[]).await));
    assert!(bad(w.report(&mut tx, &results[..1]).await));
    let again = w.report(&mut tx, &results).await.unwrap();
    assert_eq!(again, MountAnswer::AlreadyDone);
}

#[tokio::test]
async fn an_open_attachment_of_a_removed_sandbox_keeps_its_node() {
    let w = World::new().await;
    w.db.remove_sandbox(w.sandbox).await;
    let mut tx = w.db.begin().await;
    let holds = tx.node_volume_holds(w.node).await.unwrap();
    assert_eq!(holds.open_attachments, 1);
}

#[tokio::test]
async fn a_start_report_for_a_run_that_ended_confirms_nothing() {
    let w = World::new().await;
    w.db.end_sandbox_run(w.sandbox).await;
    let mut tx = w.db.begin().await;
    let answer = w.report(&mut tx, &w.results(None)).await;
    assert!(matches!(
        answer,
        Err(StepError::Refused(Refusal::NotOnSandboxNode { .. }))
    ));
}

#[tokio::test]
async fn a_marked_layer_that_was_never_current_is_not_saved() {
    for stored in [false, true] {
        let w = World::new().await;
        let mut tx = w.db.begin().await;
        w.report(&mut tx, &w.results(None)).await.unwrap();
        let (claim, vm) = (w.claim(), w.node.to_string());
        let new = bucket().place(w.org, w.volume, &layer_of(w.node));
        tx.insert_merged_layer(&claim, None, &new, &bucket())
            .await
            .unwrap();
        if stored {
            tx.mark_layer_backed_up(new.id, w.node.as_uuid(), &new.content_sha256)
                .await
                .unwrap();
        }
        let id = LayerId::from_uuid(new.id);
        let attachment = [claim.attachment_id];
        tx.end_attachments(&attachment, EndProof::NodeHoldsNothing)
            .await
            .unwrap();
        let key = match placed(w.org, w.volume, &new) {
            LayerStorage::S3 { object_key, .. } => object_key,
        };
        let cleared = tx
            .clear_merged_layer(w.volume, claim.fencing_token, id, claim.attachment_id, &key)
            .await;
        assert_eq!(cleared.unwrap(), ClearMerged::Cleared);
        let saved = tx
            .save_layer(w.node, &vm, &claim, None, &new, Some(&bucket()), None)
            .await;
        match saved {
            // Never becomes current: the file is stored, so the node may drop it.
            Ok(SaveLayer::AlreadyDone) => assert!(stored),
            Err(StepError::Refused(Refusal::LayerBeingDeleted { layer_id })) => {
                assert!(!stored && layer_id == id);
            }
            other => panic!("saved: {other:?}"),
        }
    }
}

#[tokio::test]
async fn a_new_layer_has_a_digest_and_is_of_the_node_that_saves_it() {
    let w = World::new().await;
    let mut tx = w.db.begin().await;
    w.report(&mut tx, &w.results(None)).await.unwrap();
    let (claim, vm) = (w.claim(), w.node.to_string());
    let odd = NewLayer {
        content_sha256: "not-hex".to_owned(),
        ..layer_of(w.node)
    };
    for (new, digest) in [(odd, true), (layer_of(NodeId::new()), false)] {
        let saved = tx
            .save_layer(w.node, &vm, &claim, None, &new, Some(&bucket()), None)
            .await;
        match saved {
            Err(StepError::Refused(Refusal::BadLayerDigest { .. })) => assert!(digest),
            Err(StepError::Refused(Refusal::NotThisNodesLayer { .. })) => assert!(!digest),
            other => panic!("saved: {other:?}"),
        }
    }
}
