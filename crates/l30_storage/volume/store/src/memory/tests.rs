use pplx_space_accounts::{NodeId, OrgId};
use pplx_space_artifact_model::VolumeId;
use pplx_space_node_model::NodeVolumeNeed;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::LocalArtifactId;
use uuid::Uuid;

use super::{CommitError, CommitPoint, MemVolumes};
use crate::contract::test_bucket;
use crate::contract::*;
use crate::layer::{
    CHECKPOINT_STACK_LAYERS, InsertLayer, InsertMerged, LayerStorage, MAX_STACK_LAYERS,
    MarkBackedUp, NewLayer, Release, TIMED_STACK_LAYERS, UNSTORED_LAYER_GRACE,
};

const DIGEST: &str = "aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11aa11";
const SLOTS: u32 = 4;
const LIMIT_MIB: i64 = 100;
static BUCKET: std::sync::LazyLock<LayerBucket> = std::sync::LazyLock::new(test_bucket);

fn mount_id() -> SandboxMountId {
    SandboxMountId::from_uuid(Uuid::now_v7())
}

fn path(path: &str) -> NewMount<'_> {
    NewMount {
        mount_id: mount_id(),
        path,
        read_only: false,
        subpath: None,
    }
}

/// `new`, at the place the store records it. A merged layer is named that way
/// from its registration on.
fn placed(w: &World, new: NewLayer) -> NewLayer {
    BUCKET.place(w.org, w.volume, &new)
}

fn layer_on(node: NodeId) -> NewLayer {
    let id = Uuid::now_v7();
    NewLayer {
        id,
        storage: LayerStorage::S3 {
            bucket: "bucket".to_owned(),
            object_key: id.to_string(),
        },
        size_bytes: 1,
        content_sha256: DIGEST.to_owned(),
        source_node_id: node.as_uuid(),
    }
}

fn id_of(layer: &NewLayer) -> LayerId {
    LayerId::from_uuid(layer.id)
}

fn claim(open: &OpenAttachment) -> WriteClaim {
    WriteClaim {
        volume_id: open.volume_id,
        attachment_id: open.attachment_id,
        fencing_token: open.fencing_token,
    }
}

struct World {
    db: MemVolumes,
    org: OrgId,
    node: NodeId,
    /// The run id of the VM on `node`.
    vm: String,
    sandbox: SandboxId,
    volume: VolumeId,
}

impl World {
    async fn new() -> Self {
        let db = MemVolumes::new();
        let volume = VolumeId::from_uuid(Uuid::now_v7());
        db.insert_volume(volume, "s3").await;
        let org = OrgId::from_uuid(Uuid::now_v7());
        db.set_volume_owner(volume, org, LIMIT_MIB).await;
        let (node, sandbox) = (NodeId::new(), SandboxId::new());
        db.set_sandbox_node(sandbox, node).await;
        Self {
            db,
            org,
            node,
            vm: node.to_string(),
            sandbox,
            volume,
        }
    }

    fn request<'a>(&self, volume: VolumeId, mounts: &'a [NewMount<'a>]) -> MountRequest<'a> {
        MountRequest {
            operation_id: Uuid::now_v7(),
            sandbox_id: self.sandbox,
            volumes: vec![VolumeMounts {
                volume_id: volume,
                mounts,
            }],
        }
    }

    /// A start of the VM `vm` on the world's node, with nothing kept.
    fn start<'a>(&self, vm: &'a str) -> StartAttach<'a> {
        StartAttach {
            org_id: self.org,
            sandbox_id: self.sandbox,
            node_id: self.node,
            vm_run_id: vm,
            booted_slots: SLOTS,
            keep: &[],
            resume: None,
        }
    }

    /// Accepts the request and attaches its volume, both or neither.
    async fn reserve(&self, request: &MountRequest<'_>) -> Result<BootAttachment, StepError> {
        let mut tx = self.db.begin().await;
        tx.request_mounts(request).await?;
        let out = tx
            .ensure_attachment(
                self.org,
                request.sandbox_id,
                request.volumes[0].volume_id,
                &self.vm,
                SLOTS,
            )
            .await?;
        tx.commit().unwrap();
        Ok(out)
    }

    /// A second volume of the organization.
    async fn other_volume(&self) -> VolumeId {
        let id = VolumeId::from_uuid(Uuid::now_v7());
        self.db.insert_volume(id, "s3").await;
        self.db.set_volume_owner(id, self.org, LIMIT_MIB).await;
        id
    }

    /// The request alone, committed when it is accepted.
    async fn reserve_all(&self, request: &MountRequest<'_>) -> Result<Requested, StepError> {
        let mut tx = self.db.begin().await;
        let out = tx.request_mounts(request).await?;
        tx.commit().unwrap();
        Ok(out)
    }

    /// A mount of the world's volume that worked.
    async fn mounted(&self) -> OpenAttachment {
        let mounts = [path("/data")];
        let request = self.request(self.volume, &mounts);
        let attached = self.reserve(&request).await.unwrap();
        let mut tx = self.db.begin().await;
        let answer = tx
            .confirm_mounted(mounts[0].mount_id, attached.attachment_id)
            .await
            .unwrap();
        assert_eq!(answer, MountAnswer::Done);
        let open = tx.open_attachments(self.sandbox).await.unwrap();
        tx.commit().unwrap();
        open[0]
    }

    async fn save(
        &self,
        claim: &WriteClaim,
        built_on: Option<LayerId>,
        new: &NewLayer,
    ) -> Result<SaveLayer, StepError> {
        self.save_as(&self.vm, claim, built_on, new).await
    }

    /// A save from the run that attached, when that is not [`Self::vm`].
    async fn save_as(
        &self,
        vm: &str,
        claim: &WriteClaim,
        built_on: Option<LayerId>,
        new: &NewLayer,
    ) -> Result<SaveLayer, StepError> {
        let mut tx = self.db.begin().await;
        let out = tx
            .save_layer(self.node, vm, claim, built_on, new, Some(&BUCKET), None)
            .await;
        tx.commit().unwrap();
        out
    }

    async fn attach(&self, ids: &[VolumeId], saved: &[SavedState]) -> Result<Attach, StepError> {
        let mut tx = self.db.begin().await;
        let out = tx
            .attach_for_new_vm(self.sandbox, self.node, &self.vm, SLOTS, ids, saved)
            .await;
        tx.commit().unwrap();
        out
    }

    fn volumes(&self) -> Vec<VolumeId> {
        vec![self.volume]
    }

    async fn end(&self, id: VolumeAttachmentId) -> Result<Vec<EndedAttachment>, StepError> {
        let mut tx = self.db.begin().await;
        let out = tx
            .end_attachments(&[id], EndProof::NodeHoldsNothing)
            .await
            .map(|answer| answer.ended);
        tx.commit().unwrap();
        out
    }

    async fn record(
        &self,
        artifact: LocalArtifactId,
        origin: SavedOrigin,
        volumes: &[SavedVolume],
    ) -> SaveOutcome {
        let mut tx = self.db.begin().await;
        let out = tx
            .record_saved_state(
                self.sandbox,
                self.node,
                &self.vm,
                artifact,
                origin,
                volumes,
                Some(&BUCKET),
            )
            .await
            .unwrap();
        tx.commit().unwrap();
        out
    }
}

fn saved_volume(
    open: &OpenAttachment,
    built_on: Option<LayerId>,
    new_layer: Option<NewLayer>,
) -> SavedVolume {
    SavedVolume {
        volume_id: open.volume_id,
        attachment_id: open.attachment_id,
        fencing_token: open.fencing_token,
        built_on,
        new_layer,
    }
}

fn seal(
    claim: WriteClaim,
    built_on: Option<LayerId>,
    merged: Option<&MergedLayer>,
) -> SealVolume<'_> {
    SealVolume {
        claim,
        built_on,
        merged,
    }
}

fn done(attach: Attach) -> Attached {
    match attach {
        Attach::Done(attached) => attached,
        other => panic!("not attached: {other:?}"),
    }
}

fn refusal<T: std::fmt::Debug>(result: Result<T, StepError>) -> Refusal {
    match result {
        Err(StepError::Refused(refusal)) => refusal,
        other => panic!("not refused: {other:?}"),
    }
}

#[tokio::test]
async fn a_save_is_judged_by_repeat_then_attachment_token_and_parent() {
    let w = World::new().await;
    let open = w.mounted().await;
    let first = layer_on(w.node);
    let second = layer_on(w.node);

    let early = w.save(&claim(&open), Some(id_of(&first)), &second).await;
    assert_eq!(early.unwrap(), SaveLayer::ParentNotRecorded);
    let mut stale = claim(&open);
    stale.fencing_token -= 1;
    let answer = w.save(&stale, None, &first).await.unwrap();
    assert_eq!(answer, SaveLayer::StaleToken);
    assert!(answer.is_final());
    assert_eq!(
        w.save(&claim(&open), None, &first).await.unwrap(),
        SaveLayer::Done
    );
    let taken = w.save(&claim(&open), Some(id_of(&first)), &second).await;
    assert_eq!(taken.unwrap(), SaveLayer::Done);

    // A repeat is done, whatever its token and although a newer save followed.
    let repeat = w.save(&stale, None, &first).await;
    assert_eq!(repeat.unwrap(), SaveLayer::AlreadyDone);
    let other = NewLayer {
        size_bytes: 2,
        ..first.clone()
    };
    assert!(matches!(
        refusal(w.save(&claim(&open), None, &other).await),
        Refusal::LayerConflict { .. }
    ));
    let behind = w
        .save(&claim(&open), Some(id_of(&first)), &layer_on(w.node))
        .await;
    let behind = behind.unwrap();
    assert_eq!(behind, SaveLayer::WrongBaseLayer);
    assert!(behind.is_final());
    assert_eq!(w.db.rows().await.layers.len(), 2);
}

#[tokio::test]
async fn an_ended_writer_stays_refused_and_a_late_end_spares_the_new_attachment() {
    let w = World::new().await;
    let old = w.mounted().await;
    let ids = w.volumes();
    let node = NodeId::new();
    w.db.set_sandbox_node(w.sandbox, node).await;
    let vm = node.to_string();
    let mut tx = w.db.begin().await;
    let elsewhere = tx
        .attach_for_new_vm(w.sandbox, node, &vm, SLOTS, &ids, &[])
        .await;
    drop(tx);
    assert_eq!(
        refusal(elsewhere),
        Refusal::UnsavedAttachmentOpen {
            volume_id: w.volume,
            attachment_id: old.attachment_id,
        }
    );
    w.end(old.attachment_id).await.unwrap();
    w.db.set_sandbox_node(w.sandbox, w.node).await;
    let attached = done(w.attach(&ids, &[]).await.unwrap());
    let new = attached.volumes[0].attachment;
    assert!(!attached.volumes[0].first_file);
    assert!(new.fencing_token > old.fencing_token);

    // The answer was lost: the same call gives the same ids.
    let repeat = w.attach(&ids, &[]).await.unwrap();
    assert_eq!(repeat, Attach::AlreadyDone(attached));

    w.end(old.attachment_id).await.unwrap();
    let mut tx = w.db.begin().await;
    assert_eq!(tx.open_attachments(w.sandbox).await.unwrap(), vec![new]);
    drop(tx);

    let sealed_before = w.save(&claim(&old), None, &layer_on(w.node)).await;
    assert_eq!(sealed_before.unwrap(), SaveLayer::AttachmentEnded);
    assert_ne!(new.attachment_id, old.attachment_id);
}

#[tokio::test]
async fn mounts_are_refused_by_name_and_change_nothing() {
    let w = World::new().await;
    let data = [path("/data")];
    let request = w.request(w.volume, &data);
    let mut tx = w.db.begin().await;
    let unrequested = tx.ensure_attachment(w.org, w.sandbox, w.volume, &w.vm, SLOTS);
    assert_eq!(
        refusal(unrequested.await),
        Refusal::NotRequested {
            volume_id: w.volume
        }
    );
    for answer in [Requested::Done, Requested::AlreadyDone] {
        assert_eq!(tx.request_mounts(&request).await.unwrap(), answer);
    }
    // Accepting a request attaches nothing.
    assert!(tx.open_attachments(w.sandbox).await.unwrap().is_empty());
    tx.commit().unwrap();
    let first = w.reserve(&request).await.unwrap();
    assert_eq!(w.reserve(&request).await.unwrap(), first);
    assert_eq!(first.size_limit_mib, LIMIT_MIB);

    let paths = [path("/more")];
    let more = w.reserve(&w.request(w.volume, &paths)).await.unwrap();
    // The same attachment, now with the second path.
    assert_eq!(more.mounts.len(), 2);
    let same = BootAttachment {
        mounts: more.mounts.clone(),
        ..first.clone()
    };
    assert_eq!(more, same);

    let second = VolumeId::from_uuid(Uuid::now_v7());
    w.db.insert_volume(second, "s3").await;
    let under = [path("/data/logs")];
    assert_eq!(
        refusal(w.reserve(&w.request(second, &under)).await),
        Refusal::PathInUse
    );
    let twice = [path("/x"), path("/x")];
    assert_eq!(
        refusal(w.reserve(&w.request(second, &twice)).await),
        Refusal::BadMountList
    );
    let logs = [path("/logs")];
    assert_eq!(
        refusal(w.reserve(&w.request(second, &logs)).await),
        Refusal::VolumeNotFound { volume_id: second }
    );
    w.db.set_volume_owner(second, w.org, LIMIT_MIB).await;
    let request = w.request(second, &logs);
    let mut tx = w.db.begin().await;
    tx.request_mounts(&request).await.unwrap();
    let full = tx.ensure_attachment(w.org, w.sandbox, second, &w.vm, 1);
    assert_eq!(
        refusal(full.await),
        Refusal::NoFreeSlot { volume_id: second }
    );
    drop(tx);

    // Another sandbox is refused while the first one's mount is live.
    let other = SandboxId::new();
    let again = [path("/again")];
    let mut theirs = w.request(w.volume, &again);
    theirs.sandbox_id = other;
    assert_eq!(
        refusal(w.reserve(&theirs).await),
        Refusal::VolumeInUse {
            volume_id: w.volume
        }
    );
    w.db.remove_sandbox(w.sandbox).await;
    let mut tx = w.db.begin().await;
    let gone = tx.ensure_attachment(w.org, w.sandbox, w.volume, &w.vm, SLOTS);
    assert_eq!(
        refusal(gone.await),
        Refusal::SandboxGone {
            sandbox_id: w.sandbox
        }
    );
}

#[tokio::test]
async fn a_volume_with_data_is_not_added_while_running() {
    let w = World::new().await;
    let data = [path("/data")];
    let request = w.request(w.volume, &data);
    let old = w.reserve(&request).await.unwrap();
    let layer = layer_on(w.node);
    let open = OpenAttachment {
        attachment_id: old.attachment_id,
        volume_id: w.volume,
        fencing_token: old.fencing_token,
        current_layer: None,
        access: old.disk_access,
        slot: old.slot,
    };
    let mut tx = w.db.begin().await;
    tx.confirm_mounted(data[0].mount_id, old.attachment_id)
        .await
        .unwrap();
    assert_eq!(
        tx.save_layer(
            w.node,
            &w.vm,
            &claim(&open),
            None,
            &layer,
            Some(&BUCKET),
            None
        )
        .await
        .unwrap(),
        SaveLayer::Done
    );
    // With no attachment left, a volume with data is not added while running.
    let ids = [old.attachment_id];
    let ended = tx
        .end_attachments(&ids, EndProof::NodeHoldsNothing)
        .await
        .unwrap()
        .ended;
    assert_eq!(ended[0].attachment_id, old.attachment_id);
    let again = tx.end_attachments(&ids, EndProof::NodeHoldsNothing);
    assert!(again.await.unwrap().ended.is_empty());
    let added = tx.ensure_attachment(w.org, w.sandbox, w.volume, &w.vm, SLOTS);
    assert_eq!(
        refusal(added.await),
        Refusal::VolumeHasData {
            volume_id: w.volume
        }
    );
}

/// Polls `call` once: true when it has to wait.
async fn waits(call: &mut (impl Future + Unpin)) -> bool {
    tokio::select! {
        biased;
        _ = call => false,
        () = std::future::ready(()) => true,
    }
}

#[tokio::test]
async fn two_calls_at_once_make_one_row_and_a_lost_claim_makes_none() {
    let w = World::new().await;
    let data = [path("/data")];
    let request = w.request(w.volume, &data);
    let mut tx = w.db.begin().await;
    tx.request_mounts(&request).await.unwrap();
    tx.commit().unwrap();

    // The caller's claim check failed, so its transaction is dropped.
    let mut tx = w.db.begin().await;
    tx.ensure_attachment(w.org, w.sandbox, w.volume, &w.vm, SLOTS)
        .await
        .unwrap();
    drop(tx);
    assert!(w.db.rows().await.attachments.is_empty());

    let attach = async || {
        let mut tx = w.db.begin().await;
        let row = tx.ensure_attachment(w.org, w.sandbox, w.volume, &w.vm, SLOTS);
        let row = row.await.unwrap();
        tx.commit().unwrap();
        row
    };
    let mut first = w.db.begin().await;
    let one = first.ensure_attachment(w.org, w.sandbox, w.volume, &w.vm, SLOTS);
    let one = one.await.unwrap();
    let mut second = std::pin::pin!(attach());
    assert!(waits(&mut second).await);
    first.commit().unwrap();
    assert_eq!(second.await, one);
    assert_eq!(w.db.rows().await.attachments.len(), 1);

    // The operation failed and closed its rows: a late copy attaches nothing.
    let mut tx = w.db.begin().await;
    let mount = data[0].mount_id;
    tx.fail_mount(mount, one.attachment_id, MountFailure::MountFailed)
        .await
        .unwrap();
    tx.end_attachments(&[one.attachment_id], EndProof::NodeHoldsNothing)
        .await
        .unwrap();
    let late = tx.ensure_attachment(w.org, w.sandbox, w.volume, &w.vm, SLOTS);
    assert_eq!(
        refusal(late.await),
        Refusal::NotRequested {
            volume_id: w.volume
        }
    );
}

#[tokio::test]
async fn a_start_keeps_its_rows_until_the_old_vm_is_ended() {
    let w = World::new().await;
    let data = [path("/data")];
    let mut tx = w.db.begin().await;
    tx.request_mounts(&w.request(w.volume, &data))
        .await
        .unwrap();
    tx.commit().unwrap();
    let attach = async |vm: &str| {
        let mut tx = w.db.begin().await;
        let rows = tx.attach_for_start(w.start(vm));
        let rows = rows.await;
        tx.commit().unwrap();
        rows
    };

    // Two starts at once: one wins, and the other is told what is open.
    let mut tx = w.db.begin().await;
    let first = tx.attach_for_start(w.start("a")).await.unwrap();
    let mut second = std::pin::pin!(attach("b"));
    assert!(waits(&mut second).await);
    tx.commit().unwrap();
    let second = second.await;
    let open = first[0].attachment_id;
    let held = Refusal::UnsavedAttachmentOpen {
        volume_id: w.volume,
        attachment_id: open,
    };
    assert_eq!(refusal(second), held);
    // A lost answer: the same VM asks again.
    assert_eq!(attach("a").await.unwrap(), [first[0].clone()]);
    assert_eq!(refusal(attach("b").await), held);
    assert_eq!(refusal(attach("").await), Refusal::EmptyVmRunId);
    w.end(open).await.unwrap();

    let next = attach("b").await.unwrap();
    assert_ne!(next[0].attachment_id, open);
    assert!(next[0].fencing_token > first[0].fencing_token);
    // A run with an ended attachment is over.
    w.end(next[0].attachment_id).await.unwrap();
    for vm in ["a", "b"] {
        assert_eq!(refusal(attach(vm).await), Refusal::RunEnded);
    }
    assert!(Refusal::RunEnded.is_final());
    let after = attach("c").await.unwrap();
    assert_ne!(after[0].attachment_id, open);
}

#[tokio::test]
async fn only_the_node_of_the_open_run_may_start() {
    let w = World::new().await;
    let data = [path("/data")];
    let mut tx = w.db.begin().await;
    tx.request_mounts(&w.request(w.volume, &data))
        .await
        .unwrap();
    tx.commit().unwrap();
    let start = async || {
        let mut tx = w.db.begin().await;
        let rows = tx.attach_for_start(w.start("a"));
        rows.await
    };
    let elsewhere = Refusal::NotOnSandboxNode {
        sandbox_id: w.sandbox,
        node_id: w.node,
    };

    // The pod moved, or the machine was replaced and has a new node id.
    w.db.set_sandbox_node(w.sandbox, NodeId::new()).await;
    assert_eq!(refusal(start().await), elsewhere);
    w.db.end_sandbox_run(w.sandbox).await;
    assert_eq!(refusal(start().await), elsewhere);
    w.db.set_sandbox_unplaced(w.sandbox).await;
    let wait = Refusal::NotPlacedYet {
        sandbox_id: w.sandbox,
    };
    assert_eq!(refusal(start().await), wait);
    assert!(!wait.is_final());
    assert!(w.db.rows().await.attachments.is_empty());
}

#[tokio::test]
async fn a_new_vm_attach_names_what_it_ended() {
    let w = World::new().await;
    let data = [path("/data")];
    let request = w.request(w.volume, &data);
    let old = w.reserve(&request).await.unwrap();
    // The mount failed and never worked, so nothing can be unsaved.
    let mut tx = w.db.begin().await;
    tx.fail_mount(
        data[0].mount_id,
        old.attachment_id,
        MountFailure::MountFailed,
    )
    .await
    .unwrap();
    tx.commit().unwrap();
    let node = NodeId::new();
    w.db.set_sandbox_node(w.sandbox, node).await;
    let vm = node.to_string();
    let mut tx = w.db.begin().await;
    let elsewhere = tx
        .attach_for_new_vm(w.sandbox, node, &vm, SLOTS, &[], &[])
        .await;
    let attached = done(elsewhere.unwrap());
    let ended: Vec<_> = attached.ended.iter().map(|row| row.attachment_id).collect();
    assert_eq!(ended, [old.attachment_id]);
}

#[tokio::test]
async fn a_saved_state_covers_the_open_attachments_and_ends_by_name() {
    let w = World::new().await;
    let open = w.mounted().await;
    let artifact = LocalArtifactId::new();
    let layer = layer_on(w.node);
    let volumes = [saved_volume(&open, None, Some(layer.clone()))];

    let none = w.record(artifact, SavedOrigin::Checkpoint, &[]).await;
    assert_eq!(none, SaveOutcome::VolumeSetMismatch);
    let empty = [saved_volume(&open, None, None)];
    assert_eq!(
        w.record(artifact, SavedOrigin::Checkpoint, &empty).await,
        SaveOutcome::WrongBuiltOnLayer {
            volume_id: w.volume
        }
    );
    let orphan = [saved_volume(&open, Some(id_of(&layer_on(w.node))), None)];
    assert_eq!(
        w.record(artifact, SavedOrigin::Checkpoint, &orphan).await,
        SaveOutcome::ParentNotRecorded {
            volume_id: w.volume
        }
    );
    // Another run records nothing, also for a volume with no new layer.
    let mut tx = w.db.begin().await;
    let attachment_id = open.attachment_id;
    for report in [&volumes[..], &empty[..]] {
        let origin = SavedOrigin::Checkpoint;
        let other = tx.record_saved_state(
            w.sandbox,
            w.node,
            "other",
            artifact,
            origin,
            report,
            Some(&BUCKET),
        );
        assert_eq!(refusal(other.await), Refusal::NotOfRun { attachment_id });
    }
    drop(tx);
    // A suspend raises the token, and its repeat is still already done.
    for outcome in [SaveOutcome::Done, SaveOutcome::AlreadyDone] {
        let got = w.record(artifact, SavedOrigin::Suspend, &volumes).await;
        assert_eq!(got, outcome);
    }
    let stale = [saved_volume(&open, Some(id_of(&layer)), None)];
    // The suspend ended the attachment.
    assert_eq!(
        w.record(LocalArtifactId::new(), SavedOrigin::Checkpoint, &stale)
            .await,
        SaveOutcome::AttachmentEnded {
            volume_id: w.volume
        }
    );

    let mut tx = w.db.begin().await;
    let states = tx.saved_states(artifact).await.unwrap();
    assert_eq!(states.len(), 1);
    drop(tx);
    w.db.set_saved_state_in_use(artifact).await;
    let mut tx = w.db.begin().await;
    let busy = tx
        .end_saved_state(w.sandbox, w.node, artifact)
        .await
        .unwrap();
    assert_eq!(busy, EndSavedState::InUse);
    // The sandbox's delete wins the race with a start from this state.
    assert_eq!(tx.end_sandbox_saved_states(w.sandbox).await.unwrap(), 1);
    assert_eq!(tx.end_sandbox_saved_states(w.sandbox).await.unwrap(), 0);
    let gone = tx
        .end_saved_state(w.sandbox, w.node, artifact)
        .await
        .unwrap();
    assert_eq!(gone, EndSavedState::AlreadyEnded);
    tx.commit().unwrap();
    assert_eq!(
        refusal(w.attach(&w.volumes(), &states).await),
        Refusal::SavedStateEnded {
            volume_id: w.volume
        }
    );
    assert_eq!(
        w.record(artifact, SavedOrigin::Suspend, &volumes).await,
        SaveOutcome::SavedStateEnded
    );
    assert_eq!(w.db.rows().await.saved_states.len(), 1);
}

#[tokio::test]
async fn a_resume_needs_the_saved_layer_and_slot() {
    let w = World::new().await;
    let open = w.mounted().await;
    let artifact = LocalArtifactId::new();
    let layer = layer_on(w.node);
    let volumes = [saved_volume(&open, None, Some(layer.clone()))];
    assert_eq!(
        w.record(artifact, SavedOrigin::Suspend, &volumes).await,
        SaveOutcome::Done
    );
    w.end(open.attachment_id).await.unwrap();
    let mut tx = w.db.begin().await;
    let mut states = tx.saved_states(artifact).await.unwrap();
    drop(tx);
    states[0].slot = Some(2);

    // The only copy is on the old node, so no token may move elsewhere.
    let before = w.db.rows().await;
    let node = NodeId::new();
    w.db.set_sandbox_node(w.sandbox, node).await;
    let vm = node.to_string();
    let mut tx = w.db.begin().await;
    let elsewhere = tx
        .attach_for_new_vm(w.sandbox, node, &vm, SLOTS, &w.volumes(), &states)
        .await;
    assert!(matches!(
        refusal(elsewhere),
        Refusal::PinnedToAnotherNode { .. }
    ));
    drop(tx);
    assert_eq!(w.db.rows().await.volumes, before.volumes);

    w.db.set_sandbox_node(w.sandbox, w.node).await;
    let attached = done(w.attach(&w.volumes(), &states).await.unwrap());
    let resumed = &attached.volumes[0];
    assert_eq!(resumed.attachment.slot, 2);
    assert!(!resumed.first_file);
    assert_eq!(resumed.layers[0].id, layer.id);

    let newer = layer_on(w.node);
    let claim = claim(&resumed.attachment);
    assert_eq!(
        w.save(&claim, Some(id_of(&layer)), &newer).await.unwrap(),
        SaveLayer::Done
    );
    w.end(claim.attachment_id).await.unwrap();
    assert_eq!(
        refusal(w.attach(&w.volumes(), &states).await),
        Refusal::SavedMismatch {
            volume_id: w.volume
        }
    );
    w.db.set_node_draining(w.node).await;
    assert!(matches!(
        refusal(w.attach(&w.volumes(), &[]).await),
        Refusal::NodeDraining { .. }
    ));
}

#[tokio::test]
async fn backups_go_bottom_up_and_a_merged_layer_is_recorded_with_its_save() {
    let w = World::new().await;
    let open = w.mounted().await;
    let held = claim(&open);
    let (first, second) = (layer_on(w.node), layer_on(w.node));
    assert_eq!(w.save(&held, None, &first).await.unwrap(), SaveLayer::Done);
    assert_eq!(
        w.save(&held, Some(id_of(&first)), &second).await.unwrap(),
        SaveLayer::Done
    );
    let merged = MergedLayer {
        run_top: second.id,
        parent_id: Some(first.id),
        layer: placed(&w, layer_on(w.node)),
    };

    let mut tx = w.db.begin().await;
    // A page at a time, to the end.
    let source = w.node.as_uuid();
    let page = tx.layers_to_back_up(source, None, 1).await.unwrap();
    assert!(page.has_more);
    let next = tx.layers_to_back_up(source, Some(page.layers[0].id), 1);
    let next = next.await.unwrap();
    assert!(!next.has_more);
    let waiting: Vec<_> = [page.layers, next.layers].concat();
    let waiting: Vec<_> = waiting.iter().map(|layer| layer.id).collect();
    assert_eq!(waiting, vec![first.id, second.id]);
    let node = w.node.as_uuid();
    assert_eq!(
        tx.mark_layer_backed_up(second.id, node, DIGEST)
            .await
            .unwrap(),
        MarkBackedUp::BelowNotBackedUp { layer_id: first.id }
    );
    let volumes = [seal(held, Some(id_of(&second)), Some(&merged))];
    let check = tx.check_before_seal(w.sandbox, w.node, SealKind::Timed, &volumes);
    let why = NotYet::RunNotStored;
    let volume_id = w.volume;
    assert_eq!(check.await.unwrap(), SealCheck::NotYet { volume_id, why });
    let other_node = tx.mark_layer_backed_up(first.id, Uuid::now_v7(), DIGEST);
    assert_eq!(other_node.await.unwrap(), MarkBackedUp::OtherNode);
    for outcome in [MarkBackedUp::Done, MarkBackedUp::AlreadyDone] {
        let marked = tx.mark_layer_backed_up(first.id, node, DIGEST);
        assert_eq!(marked.await.unwrap(), outcome);
    }
    let marked = tx.mark_layer_backed_up(second.id, node, DIGEST);
    assert_eq!(marked.await.unwrap(), MarkBackedUp::Done);
    let inserted = tx.insert_merged_layer(&held, Some(first.id), &merged.layer, &BUCKET);
    assert_eq!(inserted.await.unwrap(), InsertMerged::Inserted);
    let check = tx.check_before_seal(w.sandbox, w.node, SealKind::Timed, &volumes);
    assert_eq!(check.await.unwrap(), SealCheck::Proceed);
    let below_top = MergedLayer {
        run_top: first.id,
        ..merged.clone()
    };
    let volumes = [seal(held, Some(id_of(&second)), Some(&below_top))];
    let low = tx.check_before_seal(w.sandbox, w.node, SealKind::Timed, &volumes);
    let why = MergedUnusable::RunNotAtTop;
    assert_eq!(
        low.await.unwrap(),
        SealCheck::MergedUnusable { volume_id, why }
    );
    let third = layer_on(w.node);
    for outcome in [SaveLayer::Done, SaveLayer::AlreadyDone] {
        let saved = tx.save_layer(
            w.node,
            &w.vm,
            &held,
            Some(id_of(&second)),
            &third,
            Some(&BUCKET),
            Some(&merged),
        );
        assert_eq!(saved.await.unwrap(), outcome);
    }
    let stack = tx.stack_backup_state(third.id).await.unwrap();
    assert_eq!(
        stack,
        vec![(first.id, true), (merged.layer.id, true), (third.id, false)]
    );
    assert_eq!(tx.layer_stack(third.id).await.unwrap().len(), 3);
    let again = tx.insert_merged_layer(&held, Some(first.id), &merged.layer, &BUCKET);
    assert_eq!(again.await.unwrap(), InsertMerged::AlreadyDone);
    let pin = tx.node_pin(PinBy::Sandbox(w.sandbox)).await.unwrap();
    assert!(pin.contains(&w.node));
    // Held while the volume is attached.
    assert_eq!(
        tx.release_layer_if_unused(second.id).await.unwrap(),
        Release::StillUsed
    );
    tx.end_attachments(&[open.attachment_id], EndProof::NodeHoldsNothing)
        .await
        .unwrap();
    assert_eq!(
        tx.release_layer_if_unused(second.id).await.unwrap(),
        Release::MarkedForDelete
    );
    assert_eq!(
        tx.release_layer_if_unused(first.id).await.unwrap(),
        Release::StillUsed
    );
    let on_deleted = layer_on(w.node);
    let inserted = tx.insert_layer(w.volume.as_uuid(), Some(second.id), &on_deleted, &BUCKET);
    assert_eq!(inserted.await.unwrap(), InsertLayer::ParentBeingDeleted);
}

#[tokio::test]
async fn a_lost_layer_takes_its_saved_states_and_moves_the_volume_back() {
    let w = World::new().await;
    let open = w.mounted().await;
    let (first, second) = (layer_on(w.node), layer_on(w.node));
    assert_eq!(
        w.save(&claim(&open), None, &first).await.unwrap(),
        SaveLayer::Done
    );
    let artifact = LocalArtifactId::new();
    let volumes = [saved_volume(
        &open,
        Some(id_of(&first)),
        Some(second.clone()),
    )];
    assert_eq!(
        w.record(artifact, SavedOrigin::Suspend, &volumes).await,
        SaveOutcome::Done
    );

    // The suspend ended the writer; a resume holds the volume again.
    let resumed = done(w.attach(&w.volumes(), &[]).await.unwrap());
    let open = resumed.volumes[0].attachment;
    let mut tx = w.db.begin().await;
    let holds = tx.node_volume_holds(w.node).await.unwrap();
    assert_eq!((holds.open_attachments, holds.unstored_layers), (1, 2));
    let nodes = tx.nodes_with_unstored_layers(None, 10).await.unwrap();
    assert_eq!(nodes, vec![w.node]);
    let held = tx.node_holds(w.node, &[w.sandbox]).await.unwrap();
    assert_eq!((held.attachments.len(), held.layers.len()), (1, 2));
    let next = tx.next_lost_layer(w.node).await.unwrap();
    assert_eq!(next, Some(id_of(&second)));
    let users = tx.lost_layer_users(id_of(&first)).await.unwrap();
    assert_eq!(users.paused, vec![w.sandbox]);
    let attached = tx.give_up_lost_layer(w.node, id_of(&first), &users);
    assert_eq!(attached.await.unwrap(), LostLayerOutcome::StillAttached);
    tx.end_attachments(&[open.attachment_id], EndProof::NodeHoldsNothing)
        .await
        .unwrap();
    let nobody = LostLayerUsers::default();
    let changed = tx.give_up_lost_layer(w.node, id_of(&first), &nobody);
    assert_eq!(changed.await.unwrap(), LostLayerOutcome::UsersChanged);
    let lost = tx.give_up_lost_layer(w.node, id_of(&first), &users);
    let LostLayerOutcome::Done {
        ended_snapshots,
        moved_back,
    } = lost.await.unwrap()
    else {
        panic!("not given up");
    };
    // The saved state named the layer above the lost one.
    assert_eq!(ended_snapshots.len(), 1);
    assert_eq!(moved_back[0].from, id_of(&second));
    assert_eq!(moved_back[0].to, None);
    assert_eq!(moved_back[0].sandbox_id, Some(w.sandbox));
    let again = tx.give_up_lost_layer(w.node, id_of(&first), &users);
    assert_eq!(again.await.unwrap(), LostLayerOutcome::AlreadyDone);
    assert!(tx.saved_states(artifact).await.unwrap().is_empty());
}

#[tokio::test]
async fn leftover_volumes_are_listed_and_ended_once() {
    let w = World::new().await;
    let open = w.mounted().await;
    let mut tx = w.db.begin().await;
    let listed = tx.sandboxes_with_leftover_volumes(None, 10).await;
    assert!(listed.unwrap().is_empty());
    let early = tx.clean_up_gone_sandbox_volumes(w.sandbox);
    assert_eq!(early.await.unwrap(), 0);
    drop(tx);
    w.db.set_no_active_run(w.sandbox).await;
    let mut tx = w.db.begin().await;
    let idle = tx.sandboxes_with_leftover_volumes(None, 10).await.unwrap();
    assert!(!idle[0].sandbox_gone);
    drop(tx);
    w.db.remove_sandbox(w.sandbox).await;
    let mut tx = w.db.begin().await;
    let still_attached = tx.clean_up_gone_sandbox_volumes(w.sandbox);
    assert!(matches!(
        refusal(still_attached.await),
        Refusal::AttachmentOpen { .. }
    ));
    let ended = tx
        .end_sandbox_attachments(w.sandbox, EndProof::NodeHoldsNothing)
        .await
        .unwrap()
        .ended;
    assert_eq!(ended[0].attachment_id, open.attachment_id);
    assert!(ended[0].fencing_token > open.fencing_token);
    let cleaned = tx.clean_up_gone_sandbox_volumes(w.sandbox);
    assert_eq!(cleaned.await.unwrap(), 1);
    let again = tx.end_sandbox_attachments(w.sandbox, EndProof::NodeHoldsNothing);
    assert!(again.await.unwrap().ended.is_empty());
}

#[tokio::test]
async fn a_full_stack_takes_only_a_save_that_merges() {
    let w = World::new().await;
    let open = w.mounted().await;
    let held = claim(&open);
    let mut layers: Vec<NewLayer> = Vec::new();
    for _ in 0..MAX_STACK_LAYERS {
        let layer = layer_on(w.node);
        let below = layers.last().map(id_of);
        let saved = w.save(&held, below, &layer).await;
        assert_eq!(saved.unwrap(), SaveLayer::Done);
        layers.push(layer);
    }
    let mut tx = w.db.begin().await;
    // A plain save ends no attachment and raises no token.
    let attached = tx.open_attachments(w.sandbox).await.unwrap();
    assert_eq!(attached[0].attachment_id, open.attachment_id);
    assert_eq!(attached[0].fencing_token, open.fencing_token);
    for layer in &layers {
        tx.mark_layer_backed_up(layer.id, layer.source_node_id, DIGEST)
            .await
            .unwrap();
    }
    let top = layers.last().map(id_of);
    let next = layer_on(w.node);
    let full = tx.save_layer(w.node, &w.vm, &held, top, &next, Some(&BUCKET), None);
    let volume_id = w.volume;
    assert_eq!(refusal(full.await), Refusal::StackFull { volume_id });
    let merged = MergedLayer {
        run_top: layers[MAX_STACK_LAYERS - 1].id,
        parent_id: Some(layers[MAX_STACK_LAYERS - 3].id),
        layer: placed(&w, layer_on(w.node)),
    };
    tx.insert_merged_layer(&held, merged.parent_id, &merged.layer, &BUCKET)
        .await
        .unwrap();
    let volumes = [seal(held, top, Some(&merged))];
    let check = tx.check_before_seal(w.sandbox, w.node, SealKind::Stop, &volumes);
    assert_eq!(check.await.unwrap(), SealCheck::Proceed);
    let saved = tx.save_layer(
        w.node,
        &w.vm,
        &held,
        top,
        &next,
        Some(&BUCKET),
        Some(&merged),
    );
    assert_eq!(saved.await.unwrap(), SaveLayer::Done);
}

#[tokio::test]
async fn a_commit_can_fail_or_lose_its_answer() {
    let w = World::new().await;
    let open = w.mounted().await;
    let layer = layer_on(w.node);
    let points = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen = std::sync::Arc::clone(&points);
    w.db.set_commit_hook(move |point| seen.lock().unwrap().push(point.clone()));

    for (fault, left) in [(CommitError::Failed, 0), (CommitError::AnswerNotKnown, 1)] {
        w.db.fail_next_commit(fault);
        let mut tx = w.db.begin().await;
        assert_eq!(
            tx.save_layer(
                w.node,
                &w.vm,
                &claim(&open),
                None,
                &layer,
                Some(&BUCKET),
                None
            )
            .await
            .unwrap(),
            SaveLayer::Done
        );
        assert_eq!(tx.commit(), Err(fault));
        assert_eq!(w.db.rows().await.layers.len(), left);
    }
    assert_eq!(
        w.save(&claim(&open), None, &layer).await.unwrap(),
        SaveLayer::AlreadyDone
    );
    let step = vec!["save_layer"];
    assert_eq!(
        *points.lock().unwrap(),
        vec![
            CommitPoint::Before(step.clone()),
            CommitPoint::Before(step.clone()),
            CommitPoint::After(step)
        ]
    );
}

#[tokio::test]
async fn the_node_volume_need_is_never_nothing_by_mistake() {
    let w = World::new().await;
    w.mounted().await;
    let mut tx = w.db.begin().await;
    assert_eq!(
        tx.node_volume_need(w.sandbox).await.unwrap(),
        NodeVolumeNeed::ServeS3Volumes
    );
    assert_eq!(
        tx.node_volume_need(SandboxId::new()).await.unwrap(),
        NodeVolumeNeed::Nothing
    );
    drop(tx);
    w.db.insert_volume(w.volume, "tape").await;
    let mut tx = w.db.begin().await;
    assert!(matches!(
        tx.node_volume_need(w.sandbox).await,
        Err(StepError::UnknownVolumeType)
    ));
    drop(tx);
    w.db.fail_node_volume_need(w.sandbox).await;
    let mut tx = w.db.begin().await;
    assert!(matches!(
        tx.node_volume_need(w.sandbox).await,
        Err(StepError::Database(_))
    ));
}

impl World {
    /// `count` stored layers on top of `below`, saved by `open`.
    async fn stored_layers(&self, open: &OpenAttachment, below: &mut Vec<NewLayer>, count: usize) {
        for _ in 0..count {
            let layer = layer_on(self.node);
            let built_on = below.last().map(id_of);
            let saved = self.save(&claim(open), built_on, &layer).await;
            assert_eq!(saved.unwrap(), SaveLayer::Done);
            let mut tx = self.db.begin().await;
            tx.mark_layer_backed_up(layer.id, layer.source_node_id, DIGEST)
                .await
                .unwrap();
            tx.commit().unwrap();
            below.push(layer);
        }
    }

    /// Saves a new layer on a merged one that stands for all of `below`.
    async fn merge_all(&self, open: &OpenAttachment, below: &[NewLayer]) -> [NewLayer; 2] {
        let merged = MergedLayer {
            run_top: below.last().unwrap().id,
            parent_id: None,
            layer: placed(self, layer_on(self.node)),
        };
        let new = layer_on(self.node);
        let held = claim(open);
        let built_on = below.last().map(id_of);
        let volumes = [seal(held, built_on, Some(&merged))];
        let mut tx = self.db.begin().await;
        tx.insert_merged_layer(&held, None, &merged.layer, &BUCKET)
            .await
            .unwrap();
        let check = tx.check_before_seal(self.sandbox, self.node, SealKind::Timed, &volumes);
        assert_eq!(check.await.unwrap(), SealCheck::Proceed);
        let saved = tx.save_layer(
            self.node,
            &self.vm,
            &held,
            built_on,
            &new,
            Some(&BUCKET),
            Some(&merged),
        );
        assert_eq!(saved.await.unwrap(), SaveLayer::Done);
        tx.commit().unwrap();
        [merged.layer, new]
    }

    async fn sweep(&self) -> u64 {
        let mut tx = self.db.begin().await;
        let marked = tx.sweep_unused_layers(100).await.unwrap();
        tx.commit().unwrap();
        marked
    }

    async fn stop(&self) {
        let mut tx = self.db.begin().await;
        let open = tx.open_attachments(self.sandbox).await.unwrap();
        let ids: Vec<_> = open.iter().map(|row| row.attachment_id).collect();
        tx.end_attachments(&ids, EndProof::NodeHoldsNothing)
            .await
            .unwrap();
        tx.commit().unwrap();
    }

    async fn end_state(&self, artifact: LocalArtifactId) -> EndSavedState {
        let mut tx = self.db.begin().await;
        let out = tx
            .end_saved_state(self.sandbox, self.node, artifact)
            .await
            .unwrap();
        tx.commit().unwrap();
        out
    }
}

#[tokio::test]
async fn the_sweep_takes_an_ended_states_layers_once_the_writer_is_gone() {
    let w = World::new().await;
    let open = w.mounted().await;
    let mut layers = Vec::new();
    w.stored_layers(&open, &mut layers, 2).await;
    let kept = [LocalArtifactId::new(), LocalArtifactId::new()];
    let report = [saved_volume(&open, layers.last().map(id_of), None)];
    for artifact in kept {
        let outcome = w.record(artifact, SavedOrigin::Checkpoint, &report).await;
        assert_eq!(outcome, SaveOutcome::Done);
    }
    let [merged, new] = w.merge_all(&open, &layers).await;

    assert_eq!(w.end_state(kept[0]).await, EndSavedState::Ended(1));
    w.stop().await;
    // Another live state names the old layers, so nothing of them goes.
    assert_eq!(w.sweep().await, 0);
    let resumed = done(w.attach(&w.volumes(), &[]).await.unwrap());
    assert_eq!(w.end_state(kept[1]).await, EndSavedState::Ended(1));
    // No state names them now; the new attachment still holds them.
    assert_eq!(w.sweep().await, 0);
    w.end(resumed.volumes[0].attachment.attachment_id)
        .await
        .unwrap();
    // Nothing swept when it ended: the next pass finds them from the rows.
    assert_eq!(w.sweep().await, 2);
    let rows = w.db.rows().await;
    for row in &rows.layers {
        let used = row.layer.id == merged.id || row.layer.id == new.id;
        assert_eq!(row.layer.delete_requested_at.is_none(), used);
    }
}

#[tokio::test]
async fn a_merged_layer_below_a_saved_state_stays() {
    let w = World::new().await;
    let open = w.mounted().await;
    let mut layers = Vec::new();
    w.stored_layers(&open, &mut layers, 2).await;
    let [merged, new] = w.merge_all(&open, &layers).await;
    let report = [saved_volume(&open, Some(id_of(&new)), None)];
    assert_eq!(
        w.record(LocalArtifactId::new(), SavedOrigin::Checkpoint, &report)
            .await,
        SaveOutcome::Done
    );
    let mut tx = w.db.begin().await;
    tx.mark_layer_backed_up(new.id, new.source_node_id, DIGEST)
        .await
        .unwrap();
    tx.commit().unwrap();
    // A second merge takes the first merged layer out of the current list.
    w.merge_all(&open, &[layers, vec![merged.clone(), new]].concat()[2..])
        .await;
    w.stop().await;
    let mut tx = w.db.begin().await;
    let released = tx.release_layer_if_unused(merged.id).await.unwrap();
    assert_eq!(released, Release::StillUsed);
    let volume = w.volume.as_uuid();
    tx.release_layers_of_volume(volume, None).await.unwrap();
    let stack = tx.layer_stack(merged.id).await.unwrap();
    assert!(
        stack
            .iter()
            .all(|layer| layer.delete_requested_at.is_none())
    );
}

#[tokio::test]
async fn a_registered_merged_layer_with_no_object_has_a_day() {
    let w = World::new().await;
    let open = w.mounted().await;
    let mut layers = Vec::new();
    w.stored_layers(&open, &mut layers, 1).await;
    let merged = MergedLayer {
        run_top: layers[0].id,
        parent_id: None,
        layer: placed(&w, layer_on(w.node)),
    };
    let mut tx = w.db.begin().await;
    tx.insert_merged_layer(&claim(&open), None, &merged.layer, &BUCKET)
        .await
        .unwrap();
    tx.commit().unwrap();
    w.stop().await;
    assert_eq!(w.sweep().await, 0);
    w.db.age_layer(merged.layer.id, UNSTORED_LAYER_GRACE).await;
    assert_eq!(w.sweep().await, 1);

    let next = done(w.attach(&w.volumes(), &[]).await.unwrap()).volumes[0].attachment;
    let volumes = [seal(claim(&next), Some(id_of(&layers[0])), Some(&merged))];
    let mut tx = w.db.begin().await;
    let late = tx.check_before_seal(w.sandbox, w.node, SealKind::Timed, &volumes);
    let why = MergedUnusable::MarkedForDelete;
    let volume_id = w.volume;
    assert_eq!(
        late.await.unwrap(),
        SealCheck::MergedUnusable { volume_id, why }
    );
}

#[tokio::test]
async fn each_kind_of_seal_stops_at_its_stack_limit() {
    for (kind, limit) in [
        (SealKind::Timed, TIMED_STACK_LAYERS),
        (SealKind::Checkpoint, CHECKPOINT_STACK_LAYERS),
        (SealKind::Stop, MAX_STACK_LAYERS),
        (SealKind::Suspend, MAX_STACK_LAYERS),
    ] {
        let w = World::new().await;
        let open = w.mounted().await;
        let mut layers = Vec::new();
        for depth in [limit - 1, limit] {
            let missing = depth - layers.len();
            w.stored_layers(&open, &mut layers, missing).await;
            let volumes = [seal(claim(&open), layers.last().map(id_of), None)];
            let mut tx = w.db.begin().await;
            let answer = tx.check_before_seal(w.sandbox, w.node, kind, &volumes);
            let volume_id = w.volume;
            let wanted = if depth < limit {
                SealCheck::Proceed
            } else {
                SealCheck::StackFull { volume_id }
            };
            assert_eq!(answer.await.unwrap(), wanted, "{kind:?} at {depth}");
        }
        // A start is refused as a checkpoint is, before the VM starts.
        if kind == SealKind::Checkpoint {
            w.stop().await;
            assert_eq!(
                refusal(w.attach(&w.volumes(), &[]).await),
                Refusal::StackFull {
                    volume_id: w.volume
                }
            );
        }
    }
}

#[tokio::test]
async fn a_save_is_taken_only_from_the_run_of_the_attachment() {
    let w = World::new().await;
    let open = w.mounted().await;
    let held = claim(&open);
    let layer = layer_on(w.node);
    let mismatch = Refusal::VmRunMismatch {
        attachment_id: open.attachment_id,
    };
    // The runs name the node, so only the run id is wrong.
    for (vm, wanted) in [("", Refusal::EmptyVmRunId), ("another", mismatch)] {
        assert!(wanted.is_final());
        let mut tx = w.db.begin().await;
        let save = tx.save_layer(w.node, vm, &held, None, &layer, Some(&BUCKET), None);
        assert_eq!(refusal(save.await), wanted);
        tx.commit().unwrap();
        assert!(w.db.rows().await.layers.is_empty());
    }
    assert_eq!(w.save(&held, None, &layer).await.unwrap(), SaveLayer::Done);
}

#[tokio::test]
async fn a_repeat_from_another_run_is_refused() {
    let w = World::new().await;
    let open = w.mounted().await;
    let held = claim(&open);
    let layer = layer_on(w.node);
    assert_eq!(w.save(&held, None, &layer).await.unwrap(), SaveLayer::Done);
    let other = w.save_as("another", &held, None, &layer).await;
    let mismatch = Refusal::VmRunMismatch {
        attachment_id: open.attachment_id,
    };
    assert_eq!(refusal(other), mismatch);
    let repeat = w.save(&held, None, &layer).await;
    assert_eq!(repeat.unwrap(), SaveLayer::AlreadyDone);
}

#[tokio::test]
async fn only_the_making_node_says_an_attachment_never_mounted() {
    let w = World::new().await;
    let data = [path("/data")];
    w.reserve_all(&w.request(w.volume, &data)).await.unwrap();
    let id = started(&w, "a").await.unwrap().attachment_id;
    let mut tx = w.db.begin().await;
    tx.cancel_mount(data[0].mount_id).await.unwrap();
    tx.commit().unwrap();
    let later = NodeId::new();
    w.db.set_sandbox_node(w.sandbox, later).await;
    for (node, ends) in [(later, 0), (w.node, 1)] {
        let never = NeverMounted::from_answer(node, id, Some(false)).unwrap();
        let mut tx = w.db.begin().await;
        let proof = EndProof::AttachFailedNeverMounted(never);
        let answer = tx.end_attachments(&[id], proof).await.unwrap();
        tx.commit().unwrap();
        assert_eq!(answer.ended.len(), ends);
        assert_eq!(answer.kept.len(), 1 - ends);
    }
}

#[tokio::test]
async fn only_the_sandboxes_node_writes_and_a_stopped_one_keeps_it() {
    let w = World::new().await;
    let open = w.mounted().await;
    let other = NodeId::new();
    let wanted = Refusal::NotOnSandboxNode {
        sandbox_id: w.sandbox,
        node_id: other,
    };
    let layer = layer_on(w.node);
    let report = [saved_volume(&open, None, Some(layer.clone()))];
    let volumes = [seal(claim(&open), None, None)];
    let artifact = LocalArtifactId::new();
    let origin = SavedOrigin::Checkpoint;
    let mut tx = w.db.begin().await;
    let held = claim(&open);
    let save = tx.save_layer(other, &w.vm, &held, None, &layer, Some(&BUCKET), None);
    assert_eq!(refusal(save.await), wanted);
    let check = tx.check_before_seal(w.sandbox, other, SealKind::Timed, &volumes);
    assert_eq!(refusal(check.await), wanted);
    let record = tx.record_saved_state(
        w.sandbox,
        other,
        &w.vm,
        artifact,
        origin,
        &report,
        Some(&BUCKET),
    );
    assert_eq!(refusal(record.await), wanted);
    drop(tx);
    assert_eq!(w.record(artifact, origin, &report).await, SaveOutcome::Done);
    let mut tx = w.db.begin().await;
    let end = tx.end_saved_state(w.sandbox, other, artifact);
    assert_eq!(refusal(end.await), wanted);
    drop(tx);

    w.stop().await;
    w.db.set_no_active_run(w.sandbox).await;
    let repeat = w.save(&claim(&open), None, &layer).await;
    assert_eq!(repeat.unwrap(), SaveLayer::AlreadyDone);
    assert_eq!(w.end_state(artifact).await, EndSavedState::Ended(1));
}

#[tokio::test]
async fn a_subpath_is_checked_and_comes_back_at_every_start() {
    let w = World::new().await;
    for bad in ["", "/code", "code/../..", ".."] {
        let mounts = [NewMount {
            subpath: Some(bad),
            ..path("/data")
        }];
        let request = w.request(w.volume, &mounts);
        let mut tx = w.db.begin().await;
        let answer = tx.request_mounts(&request).await;
        assert_eq!(refusal(answer), Refusal::BadSubpath, "{bad:?}");
    }
    let mounts = [NewMount {
        subpath: Some("code"),
        ..path("/data")
    }];
    let request = w.request(w.volume, &mounts);
    let first = w.reserve(&request).await.unwrap();
    assert_eq!(w.reserve(&request).await.unwrap(), first);
    let changed = [NewMount {
        subpath: None,
        ..mounts[0]
    }];
    let changed = MountRequest {
        volumes: vec![VolumeMounts {
            volume_id: w.volume,
            mounts: &changed,
        }],
        ..request
    };
    let mut tx = w.db.begin().await;
    let _ = tx.request_mounts(&changed).await.unwrap_err();
    let again = tx.attach_for_start(w.start(&w.vm)).await;
    let attached = done_or_same(
        tx.attach_for_new_vm(w.sandbox, w.node, &w.vm, SLOTS, &w.volumes(), &[])
            .await
            .unwrap(),
    );
    for mounts in [
        &first.mounts,
        &again.unwrap()[0].mounts,
        &attached.volumes[0].mounts,
    ] {
        assert_eq!(mounts[0].subpath.as_deref(), Some("code"));
    }
}

fn done_or_same(attach: Attach) -> Attached {
    match attach {
        Attach::Done(attached) | Attach::AlreadyDone(attached) => attached,
    }
}

#[tokio::test]
async fn clearing_a_merged_layer_says_what_happened() {
    let w = World::new().await;
    let open = w.mounted().await;
    let mut layers = Vec::new();
    w.stored_layers(&open, &mut layers, 1).await;
    let merged = placed(&w, layer_on(w.node));
    let LayerStorage::S3 { object_key, .. } = merged.storage.clone();
    let id = id_of(&merged);
    let ask = async |volume, token, key: &str| {
        let mut tx = w.db.begin().await;
        let out = tx.clear_merged_layer(volume, token, id, open.attachment_id, key);
        let out = out.await.unwrap();
        tx.commit().unwrap();
        out
    };
    let token = open.fencing_token;
    let refused = ClearMerged::Refused;
    let answer = ask(w.volume, token, &object_key).await;
    assert_eq!(answer, refused(ClearRefusal::NotRegistered));
    let mut tx = w.db.begin().await;
    tx.insert_merged_layer(&claim(&open), None, &merged, &BUCKET)
        .await
        .unwrap();
    tx.commit().unwrap();
    let other = VolumeId::from_uuid(Uuid::now_v7());
    let answer = ask(other, token, &object_key).await;
    assert_eq!(answer, refused(ClearRefusal::OtherVolume));
    let answer = ask(w.volume, token, "another").await;
    assert_eq!(answer, refused(ClearRefusal::OtherObjectKey));
    let answer = ask(w.volume, token - 1, &object_key).await;
    assert_eq!(answer, refused(ClearRefusal::StaleToken));
    let held = ask(w.volume, token, &object_key).await;
    assert_eq!(held, ClearMerged::StillHeld);
    w.stop().await;
    for _ in 0..2 {
        let answer = ask(w.volume, token, &object_key).await;
        assert_eq!(answer, ClearMerged::Cleared);
    }
}

#[tokio::test]
async fn many_sandboxes_end_at_once_and_an_artifact_says_when_all_states_ended() {
    let w = World::new().await;
    let open = w.mounted().await;
    let artifact = LocalArtifactId::new();
    let layer = layer_on(w.node);
    let report = [saved_volume(&open, None, Some(layer))];
    assert_eq!(
        w.record(artifact, SavedOrigin::Checkpoint, &report).await,
        SaveOutcome::Done
    );
    let mut tx = w.db.begin().await;
    assert!(!tx.saved_states_all_ended(artifact).await.unwrap());
    let unknown = LocalArtifactId::new();
    assert!(!tx.saved_states_all_ended(unknown).await.unwrap());
    tx.end_attachments_of_sandboxes(&[SandboxId::new(), w.sandbox])
        .await
        .unwrap();
    // A lost machine ends no writable attachment.
    assert_eq!(tx.open_attachments(w.sandbox).await.unwrap().len(), 1);
    tx.end_sandbox_saved_states(w.sandbox).await.unwrap();
    assert!(tx.saved_states_all_ended(artifact).await.unwrap());
}

#[test]
fn an_attachment_id_repeats_and_keeps_the_time_of_a_version_7_run() {
    let (sandbox, volume) = (SandboxId::new(), VolumeId::from_uuid(Uuid::now_v7()));
    let run = Uuid::now_v7();
    for (vm, version) in [(run.to_string(), 7), ("any name".to_owned(), 8)] {
        let id = crate::contract::attachment_id(sandbox, volume, &vm, 0);
        assert_eq!(id, crate::contract::attachment_id(sandbox, volume, &vm, 0));
        assert_ne!(id, crate::contract::attachment_id(sandbox, volume, &vm, 1));
        assert_ne!(
            id,
            crate::contract::attachment_id(SandboxId::new(), volume, &vm, 0)
        );
        assert_eq!(id.as_uuid().get_version_num(), version);
    }
    let timed = crate::contract::attachment_id(sandbox, volume, &run.to_string(), 0);
    assert_eq!(timed.as_uuid().as_bytes()[..6], run.as_bytes()[..6]);
}

/// The stop path: each file, then the exact attachments, as one transaction.
async fn stop<S: VolumeStore>(
    store: &S,
    node: NodeId,
    open: &OpenAttachment,
    files: &[(Option<LayerId>, NewLayer)],
) -> Vec<SaveLayer> {
    let mut tx = store.begin().await.unwrap();
    let mut answers = Vec::new();
    for (built_on, new) in files {
        let claim = claim(open);
        let run = node.to_string();
        let answer = tx.save_layer(node, &run, &claim, *built_on, new, Some(&BUCKET), None);
        answers.push(answer.await.unwrap());
    }
    let done = |answer: &SaveLayer| matches!(answer, SaveLayer::Done | SaveLayer::AlreadyDone);
    if answers.iter().all(done) {
        tx.end_attachments(&[open.attachment_id], EndProof::NodeHoldsNothing)
            .await
            .unwrap();
        S::commit(tx).await.unwrap();
    }
    answers
}

#[tokio::test]
async fn a_stop_is_all_or_nothing_and_repeats() {
    let w = World::new().await;
    let open = w.mounted().await;
    let first = layer_on(w.node);
    let second = layer_on(w.node);
    let below = Some(id_of(&first));
    let wrong = [(None, first.clone()), (None, second.clone())];
    let answers = stop(&w.db, w.node, &open, &wrong).await;
    assert_eq!(answers, [SaveLayer::Done, SaveLayer::WrongBaseLayer]);
    let rows = w.db.rows().await;
    assert!(rows.layers.is_empty() && !rows.attachments[0].ended);

    let files = [(None, first), (below, second)];
    let answers = stop(&w.db, w.node, &open, &files).await;
    assert_eq!(answers, [SaveLayer::Done, SaveLayer::Done]);
    // The answer was lost, and the run is gone by now.
    w.db.end_sandbox_run(w.sandbox).await;
    let answers = stop(&w.db, w.node, &open, &files).await;
    assert_eq!(answers, [SaveLayer::AlreadyDone, SaveLayer::AlreadyDone]);
    assert!(w.db.rows().await.attachments[0].ended);
}

#[tokio::test]
async fn a_request_takes_all_its_volumes_or_none() {
    let w = World::new().await;
    let second = w.other_volume().await;
    let data = [path("/data")];
    let read_only = [NewMount {
        read_only: true,
        ..path("/ro")
    }];
    let under = [path("/data/logs")];
    let logs = [path("/logs")];
    let two = |first: VolumeId, mounts, then, more| MountRequest {
        operation_id: Uuid::now_v7(),
        sandbox_id: w.sandbox,
        volumes: vec![
            VolumeMounts {
                volume_id: first,
                mounts,
            },
            VolumeMounts {
                volume_id: then,
                mounts: more,
            },
        ],
    };
    for (mounts, refused) in [
        (&read_only, Refusal::OnlyReadOnlyPaths { volume_id: second }),
        (&under, Refusal::PathInUse),
    ] {
        let request = two(w.volume, &data, second, mounts);
        assert_eq!(refusal(w.reserve_all(&request).await), refused);
    }
    assert!(w.db.rows().await.mounts.is_empty());

    let request = two(w.volume, &data, second, &logs);
    assert_eq!(w.reserve_all(&request).await.unwrap(), Requested::Done);
    assert_eq!(
        w.reserve_all(&request).await.unwrap(),
        Requested::AlreadyDone
    );
    let mut fewer = request.clone();
    fewer.volumes.pop();
    assert_eq!(refusal(w.reserve_all(&fewer).await), Refusal::MountConflict);
    assert_eq!(w.db.rows().await.mounts.len(), 2);
}

#[tokio::test]
async fn one_failed_mount_ends_the_whole_start() {
    let w = World::new().await;
    let second = w.other_volume().await;
    let data = [path("/data")];
    let logs = [path("/logs")];
    let mut request = w.request(w.volume, &data);
    request.volumes.push(VolumeMounts {
        volume_id: second,
        mounts: &logs,
    });
    w.reserve_all(&request).await.unwrap();
    let report = async |results: &[MountResult]| {
        let mut tx = w.db.begin().await;
        let answer = tx
            .report_start_mounts(w.sandbox, w.node, "a", StartOf::Create, results)
            .await;
        tx.commit().unwrap();
        answer.unwrap()
    };
    let mut tx = w.db.begin().await;
    let attached = tx.attach_for_start(w.start("a")).await.unwrap();
    tx.commit().unwrap();
    let results: Vec<_> = attached
        .iter()
        .map(|volume| MountResult {
            mount_id: volume.mounts[0].mount_id,
            attachment_id: volume.attachment_id,
            failure: (volume.volume_id == second).then_some(MountFailure::MountFailed),
        })
        .collect();

    for (vm, refused) in [
        ("b", Refusal::AttachmentConflict),
        ("", Refusal::EmptyVmRunId),
    ] {
        let mut tx = w.db.begin().await;
        let answer = tx
            .report_start_mounts(w.sandbox, w.node, vm, StartOf::Create, &results)
            .await;
        assert_eq!(refusal(answer), refused);
    }
    assert_eq!(report(&results).await, MountAnswer::FailedForGood);
    assert_eq!(report(&results).await, MountAnswer::AlreadyDone);
    let rows = w.db.rows().await;
    assert!(rows.attachments.iter().all(|row| row.ended));
    assert!(rows.mounts.iter().all(|row| !row.mounted));
    assert!(rows.mounts.iter().all(|row| row.unmounted));
    assert_eq!(
        rows.mounts
            .iter()
            .filter(|row| row.failure.is_some())
            .count(),
        1
    );
}

#[tokio::test]
async fn a_lower_token_is_refused_and_an_equal_one_only_for_its_attachment() {
    let w = World::new().await;
    let old = w.mounted().await;
    w.end(old.attachment_id).await.unwrap();
    let mut tx = w.db.begin().await;
    let next = tx.ensure_attachment(w.org, w.sandbox, w.volume, "next", SLOTS);
    let next = next.await.unwrap();
    tx.commit().unwrap();
    let layer = layer_on(w.node);
    let mut claim = claim(&old);
    claim.fencing_token = next.fencing_token;
    let ended = w.save(&claim, None, &layer).await.unwrap();
    assert_eq!(ended, SaveLayer::AttachmentEnded);
    claim.attachment_id = next.attachment_id;
    claim.fencing_token -= 1;
    let lower = w.save_as("next", &claim, None, &layer).await.unwrap();
    assert_eq!(lower, SaveLayer::StaleToken);
    claim.fencing_token += 1;
    let equal = w.save_as("next", &claim, None, &layer).await.unwrap();
    assert_eq!(equal, SaveLayer::Done);
}

#[tokio::test]
async fn a_repeated_start_answers_the_same_and_a_changed_one_is_refused() {
    let w = World::new().await;
    let data = [path("/data")];
    w.reserve_all(&w.request(w.volume, &data)).await.unwrap();
    let start = async |start: StartAttach<'_>| {
        let mut tx = w.db.begin().await;
        let rows = tx.attach_for_start(start).await;
        tx.commit().unwrap();
        rows
    };
    let first = start(w.start("a")).await.unwrap();
    assert_eq!(start(w.start("a")).await.unwrap(), [first[0].clone()]);

    let moved = [(w.volume, first[0].slot + 1)];
    let fewer = StartAttach {
        booted_slots: 0,
        ..w.start("a")
    };
    let kept = StartAttach {
        keep: &moved,
        ..w.start("a")
    };
    for changed in [fewer, kept] {
        let refused = refusal(start(changed).await);
        assert_eq!(refused, Refusal::AttachmentConflict);
    }
    let resumed = StartAttach {
        resume: Some(LocalArtifactId::new()),
        ..w.start("a")
    };
    let _ = start(resumed).await.unwrap_err();
}

#[tokio::test]
async fn first_file_and_layers_agree() {
    let w = World::new().await;
    let data = [path("/data")];
    w.reserve_all(&w.request(w.volume, &data)).await.unwrap();
    let start = async |vm: &str| {
        let mut tx = w.db.begin().await;
        let rows = tx.attach_for_start(w.start(vm)).await;
        tx.commit().unwrap();
        rows.unwrap().remove(0)
    };
    let empty = start("a").await;
    assert!(empty.first_file && empty.layers.is_empty());
    let mut tx = w.db.begin().await;
    let worked = tx.confirm_mounted(data[0].mount_id, empty.attachment_id);
    assert_eq!(worked.await.unwrap(), MountAnswer::Done);
    tx.commit().unwrap();
    let claim = WriteClaim {
        volume_id: w.volume,
        attachment_id: empty.attachment_id,
        fencing_token: empty.fencing_token,
    };
    let layer = layer_on(w.node);
    let saved = w.save_as("a", &claim, None, &layer).await.unwrap();
    assert_eq!(saved, SaveLayer::Done);
    w.end(empty.attachment_id).await.unwrap();
    let full = start("b").await;
    assert!(!full.first_file);
    assert_eq!(full.layers.len(), 1);
}

#[tokio::test]
async fn a_seal_waits_for_the_volumes_own_mount() {
    let w = World::new().await;
    let second = w.other_volume().await;
    let open = w.mounted().await;
    let logs = [path("/logs")];
    w.reserve_all(&w.request(second, &logs)).await.unwrap();
    let mut tx = w.db.begin().await;
    let other = tx.ensure_attachment(w.org, w.sandbox, second, &w.vm, SLOTS);
    let other = other.await.unwrap();
    tx.commit().unwrap();
    let seal = |claim| SealVolume {
        claim,
        built_on: None,
        merged: None,
    };
    let ask = async |volumes: &[SealVolume<'_>]| {
        let mut tx = w.db.begin().await;
        let answer = tx.check_before_seal(w.sandbox, w.node, SealKind::Timed, volumes);
        answer.await.unwrap()
    };
    let ready = seal(claim(&open));
    let mounting = seal(WriteClaim {
        volume_id: second,
        attachment_id: other.attachment_id,
        fencing_token: other.fencing_token,
    });
    assert_eq!(ask(&[ready]).await, SealCheck::Proceed);
    let answer = ask(&[ready, mounting]).await;
    let why = NotYet::MountRunning;
    assert_eq!(
        answer,
        SealCheck::NotYet {
            volume_id: second,
            why
        }
    );
    assert!(!answer.is_final());
}

#[tokio::test]
async fn a_refused_report_can_be_sent_again_under_a_new_id() {
    let w = World::new().await;
    let open = w.mounted().await;
    let layer = layer_on(w.node);
    let good = [saved_volume(&open, None, Some(layer.clone()))];
    let mut stale = good.clone();
    stale[0].fencing_token -= 1;
    let first = LocalArtifactId::new();
    let origin = SavedOrigin::Checkpoint;
    let refused = w.record(first, origin, &stale).await;
    assert_eq!(
        refused,
        SaveOutcome::StaleToken {
            volume_id: w.volume
        }
    );
    assert!(w.db.rows().await.layers.is_empty());
    assert!(w.db.rows().await.saved_states.is_empty());
    let again = w.record(LocalArtifactId::new(), origin, &good).await;
    assert_eq!(again, SaveOutcome::Done);

    // The layer is recorded by now, and another id still takes it.
    let third = w.record(LocalArtifactId::new(), origin, &good).await;
    assert_eq!(third, SaveOutcome::Done);
    assert_eq!(w.db.rows().await.layers.len(), 1);
}

#[tokio::test]
async fn a_child_listed_before_its_parent_waits_for_it() {
    let w = World::new().await;
    let open = w.mounted().await;
    // The child gets the lower id: the order of ids is not that of the stack.
    let child = layer_on(w.node);
    let parent = layer_on(w.node);
    for (below, layer) in [(None, &parent), (Some(id_of(&parent)), &child)] {
        let saved = w.save(&claim(&open), below, layer).await;
        assert_eq!(saved.unwrap(), SaveLayer::Done);
    }
    let node = w.node.as_uuid();
    let mut tx = w.db.begin().await;
    let page = tx.layers_to_back_up(node, None, 2).await.unwrap();
    let listed: Vec<_> = page.layers.iter().map(|layer| layer.id).collect();
    assert_eq!(listed, [child.id, parent.id]);
    let early = tx.mark_layer_backed_up(child.id, node, DIGEST).await;
    let below = MarkBackedUp::BelowNotBackedUp {
        layer_id: parent.id,
    };
    assert_eq!(early.unwrap(), below);
    let marked = tx.mark_layer_backed_up(parent.id, node, DIGEST).await;
    assert_eq!(marked.unwrap(), MarkBackedUp::Done);
    // The next full pass, from the start.
    let page = tx.layers_to_back_up(node, None, 2).await.unwrap();
    let listed: Vec<_> = page.layers.iter().map(|layer| layer.id).collect();
    assert_eq!(listed, [child.id]);
    let marked = tx.mark_layer_backed_up(child.id, node, DIGEST).await;
    assert_eq!(marked.unwrap(), MarkBackedUp::Done);
}

#[tokio::test]
async fn a_layer_with_no_size_is_refused() {
    let w = World::new().await;
    let open = w.mounted().await;
    for size_bytes in [0, -1] {
        let layer = NewLayer {
            size_bytes,
            ..layer_on(w.node)
        };
        let refused = Refusal::BadLayerSize {
            layer_id: id_of(&layer),
        };
        let saved = w.save(&claim(&open), None, &layer).await;
        assert_eq!(refusal(saved), refused);
        let mut tx = w.db.begin().await;
        let merged = tx
            .insert_merged_layer(&claim(&open), None, &layer, &BUCKET)
            .await;
        assert_eq!(refusal(merged), refused);
        let inserted = tx
            .insert_layer(w.volume.as_uuid(), None, &layer, &BUCKET)
            .await;
        assert_eq!(refusal(inserted), refused);
    }
    assert!(w.db.rows().await.layers.is_empty());
}

/// The answer of a start about one mounted volume.
fn answer_of(volume: &BootAttachment, failure: Option<MountFailure>) -> MountResult {
    MountResult {
        mount_id: volume.mounts[0].mount_id,
        attachment_id: volume.attachment_id,
        failure,
    }
}

async fn started(w: &World, vm: &str) -> Result<BootAttachment, StepError> {
    let mut tx = w.db.begin().await;
    let rows = tx.attach_for_start(w.start(vm)).await;
    tx.commit().unwrap();
    rows.map(|mut rows| rows.remove(0))
}

async fn reported(w: &World, vm: &str, result: MountResult) -> Result<MountAnswer, StepError> {
    let mut tx = w.db.begin().await;
    let answer = tx
        .report_start_mounts(w.sandbox, w.node, vm, StartOf::Create, &[result])
        .await;
    tx.commit().unwrap();
    answer
}

#[tokio::test]
async fn a_start_that_may_be_tried_again_keeps_its_mounts() {
    for failure in [
        MountFailure::DeviceAttachFailed,
        MountFailure::AttachOutcomeUnknown,
    ] {
        let w = World::new().await;
        let data = [path("/data")];
        w.reserve_all(&w.request(w.volume, &data)).await.unwrap();
        let one = started(&w, "a").await.unwrap();
        let failed = answer_of(&one, Some(failure));
        assert_eq!(reported(&w, "a", failed).await.unwrap(), MountAnswer::Done);
        let again = reported(&w, "a", failed).await.unwrap();
        assert_eq!(again, MountAnswer::AlreadyDone);

        // The rows do not say how the first ended, so it is no first file.
        let two = started(&w, "b").await.unwrap();
        assert!(!two.first_file);
        assert_eq!(two.mounts, one.mounts);
        let late = reported(&w, "a", failed).await.unwrap();
        assert_eq!(late, MountAnswer::AttachmentEnded);
        let rows = w.db.rows().await;
        assert_eq!(rows.attachments.iter().filter(|row| !row.ended).count(), 1);
    }
}

#[tokio::test]
async fn a_confirmed_start_takes_no_failure_and_makes_no_second_first_file() {
    let w = World::new().await;
    let data = [path("/data")];
    w.reserve_all(&w.request(w.volume, &data)).await.unwrap();
    let one = started(&w, "a").await.unwrap();
    let worked = answer_of(&one, None);
    assert_eq!(reported(&w, "a", worked).await.unwrap(), MountAnswer::Done);
    let failed = answer_of(&one, Some(MountFailure::AttachOutcomeUnknown));
    let refused = refusal(reported(&w, "a", failed).await);
    assert_eq!(refused, Refusal::MountAlreadyWorked);
    // The same run asks again, also after its machine was replaced.
    assert!(!started(&w, "a").await.unwrap().first_file);
    let held = refusal(started(&w, "b").await);
    assert!(matches!(held, Refusal::UnsavedAttachmentOpen { .. }));
}

#[tokio::test]
async fn a_lost_machine_keeps_a_volume_that_was_never_saved() {
    let w = World::new().await;
    let data = [path("/data")];
    w.reserve_all(&w.request(w.volume, &data)).await.unwrap();
    let one = started(&w, "a").await.unwrap();
    let kept = [KeptAttachment {
        attachment_id: one.attachment_id,
        volume_id: w.volume,
        why: KeptWhy::NeverSaved,
    }];
    let mut tx = w.db.begin().await;
    let ids = [one.attachment_id];
    let lost = tx.end_attachments(&ids, EndProof::MachineLost);
    let lost = lost.await.unwrap();
    assert!(lost.ended.is_empty());
    assert_eq!(lost.kept, kept);
    let written_off = tx.end_attachments_of_sandboxes(&[w.sandbox]).await.unwrap();
    assert_eq!(written_off.kept, kept);
    tx.commit().unwrap();
    let held = refusal(started(&w, "b").await);
    assert!(matches!(held, Refusal::UnsavedAttachmentOpen { .. }));
    let mut tx = w.db.begin().await;
    let asked = tx.end_attachments(&ids, EndProof::NodeHoldsNothing);
    assert_eq!(asked.await.unwrap().ended.len(), 1);
}

#[tokio::test]
async fn only_a_failed_create_closes_its_mounts() {
    let w = World::new().await;
    let data = [path("/data")];
    w.reserve_all(&w.request(w.volume, &data)).await.unwrap();
    let mut tx = w.db.begin().await;
    let woke = tx.close_unplaced_start(w.sandbox, StartOf::Wake);
    assert_eq!(woke.await.unwrap(), 0);
    let created = tx.close_unplaced_start(w.sandbox, StartOf::Create);
    assert_eq!(created.await.unwrap(), 1);
    tx.commit().unwrap();
    assert!(w.db.rows().await.mounts.iter().all(|row| row.unmounted));
}

#[tokio::test]
async fn a_clean_stop_with_nothing_saved_pins_the_sandbox_to_its_node() {
    let w = World::new().await;
    w.db.add_run_row(w.sandbox, w.node).await;
    let open = w.mounted().await;
    w.end(open.attachment_id).await.unwrap();
    let other = NodeId::new();
    w.db.add_run_row(w.sandbox, other).await;
    let mut tx = w.db.begin().await;
    let moved = tx.attach_for_start(StartAttach {
        node_id: other,
        ..w.start("b")
    });
    let volume_id = w.volume;
    assert_eq!(
        refusal(moved.await),
        Refusal::PinnedToAnotherNode { volume_id }
    );
}

#[tokio::test]
async fn a_written_volume_with_no_run_rows_goes_back_to_its_save() {
    let w = World::new().await;
    let open = w.mounted().await;
    w.end(open.attachment_id).await.unwrap();
    let next = started(&w, "b").await.unwrap();
    assert_eq!(next.write_start, WriteStart::BackToSave);
}

#[tokio::test]
async fn an_attach_never_sent_keeps_a_mount_that_worked() {
    let w = World::new().await;
    let open = w.mounted().await;
    let attachment_id = open.attachment_id;
    let mut tx = w.db.begin().await;
    let proof = EndProof::AttachNeverSent { attachment_id };
    let answer = tx.end_attachments(&[attachment_id], proof).await.unwrap();
    assert!(answer.ended.is_empty());
    let kept = [KeptAttachment {
        attachment_id,
        volume_id: w.volume,
        why: KeptWhy::EverMounted,
    }];
    assert_eq!(answer.kept, kept);
}

#[tokio::test]
async fn a_sandbox_delete_marks_only_volumes_of_sandbox_lifetime() {
    for (lifetime, marks) in [("sandbox", true), ("user", false)] {
        let w = World::new().await;
        w.db.set_volume_lifetime(w.volume, lifetime).await;
        w.mounted().await;
        let mut tx = w.db.begin().await;
        let proof = EndProof::NodeHoldsNothing;
        let answer = tx.delete_sandbox_volumes(w.sandbox, proof).await.unwrap();
        tx.commit().unwrap();
        let marked = if marks { vec![w.volume] } else { Vec::new() };
        assert_eq!(answer.marked, marked, "{lifetime}");
        assert_eq!(answer.mounts_closed, 1, "{lifetime}");
        assert_eq!(answer.ended.ended.len(), 1, "{lifetime}");
        let rows = w.db.rows().await;
        assert_eq!(
            rows.volumes[&w.volume].delete_requested, marks,
            "{lifetime}"
        );
    }
}

#[tokio::test]
async fn a_new_run_is_neither_idle_nor_going_down() {
    for going_down in [true, false] {
        let w = World::new().await;
        w.mounted().await;
        if going_down {
            w.db.set_sandbox_going_down(w.sandbox).await;
        } else {
            w.db.set_no_active_run(w.sandbox).await;
        }
        let more = [path("/more")];
        let held = w.reserve_all(&w.request(w.volume, &more)).await;
        assert!(
            matches!(refusal(held), Refusal::UnsavedAttachmentOpen { .. }),
            "going down: {going_down}"
        );
        w.db.set_sandbox_node(w.sandbox, w.node).await;
        let again = w.reserve_all(&w.request(w.volume, &more)).await;
        assert!(again.is_ok(), "going down: {going_down}, {again:?}");
    }
}

#[tokio::test]
async fn one_report_names_a_new_layer_id_once() {
    let w = World::new().await;
    let other = w.other_volume().await;
    let (data, more) = ([path("/data")], [path("/more")]);
    let one = w.reserve(&w.request(w.volume, &data)).await.unwrap();
    let two = w.reserve(&w.request(other, &more)).await.unwrap();
    let mut tx = w.db.begin().await;
    for (mounts, attached) in [(&data, one), (&more, two)] {
        tx.confirm_mounted(mounts[0].mount_id, attached.attachment_id)
            .await
            .unwrap();
    }
    let open = tx.open_attachments(w.sandbox).await.unwrap();
    tx.commit().unwrap();
    let layer = layer_on(w.node);
    let report: Vec<_> = open
        .iter()
        .map(|open| saved_volume(open, None, Some(layer.clone())))
        .collect();
    let mut tx = w.db.begin().await;
    let out = tx.record_saved_state(
        w.sandbox,
        w.node,
        &w.vm,
        LocalArtifactId::new(),
        SavedOrigin::Checkpoint,
        &report,
        Some(&BUCKET),
    );
    let layer_id = id_of(&layer);
    assert_eq!(refusal(out.await), Refusal::LayerConflict { layer_id });
}

#[tokio::test]
async fn a_repeated_attach_refuses_a_volume_marked_for_delete() {
    let w = World::new().await;
    let data = [path("/data")];
    w.reserve_all(&w.request(w.volume, &data)).await.unwrap();
    done(w.attach(&w.volumes(), &[]).await.unwrap());
    w.db.set_delete_requested(w.volume).await;
    let volume_id = w.volume;
    assert_eq!(
        refusal(w.attach(&w.volumes(), &[]).await),
        Refusal::VolumeUnavailable { volume_id }
    );
}

#[tokio::test]
async fn a_first_save_compares_the_storage_of_the_merged_layer() {
    let w = World::new().await;
    let open = w.mounted().await;
    let mut layers = Vec::new();
    w.stored_layers(&open, &mut layers, 1).await;
    let mut merged = MergedLayer {
        run_top: layers[0].id,
        parent_id: None,
        layer: placed(&w, layer_on(w.node)),
    };
    let held = claim(&open);
    let mut tx = w.db.begin().await;
    tx.insert_merged_layer(&held, None, &merged.layer, &BUCKET)
        .await
        .unwrap();
    let built_on = Some(id_of(&layers[0]));
    let volumes = [seal(held, built_on, Some(&merged))];
    let check = tx.check_before_seal(w.sandbox, w.node, SealKind::Timed, &volumes);
    assert_eq!(check.await.unwrap(), SealCheck::Proceed);
    merged.layer.storage = LayerStorage::S3 {
        bucket: "elsewhere".to_owned(),
        object_key: merged.layer.id.to_string(),
    };
    let new = layer_on(w.node);
    let saved = tx.save_layer(
        w.node,
        &w.vm,
        &held,
        built_on,
        &new,
        Some(&BUCKET),
        Some(&merged),
    );
    let why = MergedUnusable::OtherContent;
    assert_eq!(saved.await.unwrap(), SaveLayer::MergedUnusable(why));
}

#[tokio::test]
async fn a_stopped_attachments_node_needs_every_run_to_agree() {
    // The next run is on the same node, on another one, or names none.
    for next in [Some(true), Some(false), None] {
        let w = World::new().await;
        w.db.add_run_row(w.sandbox, w.node).await;
        let open = w.mounted().await;
        match next {
            Some(true) => w.db.add_run_row(w.sandbox, w.node).await,
            Some(false) => w.db.add_run_row(w.sandbox, NodeId::new()).await,
            None => w.db.set_sandbox_unplaced(w.sandbox).await,
        }
        w.db.end_sandbox_run(w.sandbox).await;
        let mut tx = w.db.begin().await;
        let pin = tx.node_pin(PinBy::Sandbox(w.sandbox)).await;
        if next == Some(true) {
            assert_eq!(pin.unwrap(), [w.node].into());
        } else {
            let attachment_id = open.attachment_id;
            assert_eq!(refusal(pin), Refusal::NodeUnknown { attachment_id });
        }
    }
    // The attach is older than every run row, and the first one is elsewhere.
    let w = World::new().await;
    let attachment_id = w.mounted().await.attachment_id;
    w.db.add_run_row(w.sandbox, NodeId::new()).await;
    w.db.end_sandbox_run(w.sandbox).await;
    let mut tx = w.db.begin().await;
    let pin = tx.node_pin(PinBy::Sandbox(w.sandbox)).await;
    assert_eq!(refusal(pin), Refusal::NodeUnknown { attachment_id });
}

/// A new claim is refused, with the placement kept and nothing written.
async fn no_new_claim(w: &World, refused: Refusal) {
    assert_eq!(refusal(w.attach(&w.volumes(), &[]).await), refused);
    let mut tx = w.db.begin().await;
    let started = tx.attach_for_start(w.start("a")).await;
    assert_eq!(refusal(started), refused);
    drop(tx);
    assert!(w.db.rows().await.attachments.is_empty());
}

#[tokio::test]
async fn a_sandbox_with_no_open_run_gets_no_claim() {
    let w = World::new().await;
    let data = [path("/data")];
    w.reserve_all(&w.request(w.volume, &data)).await.unwrap();
    w.db.set_no_active_run(w.sandbox).await;
    let refused = Refusal::NotOnSandboxNode {
        sandbox_id: w.sandbox,
        node_id: w.node,
    };
    no_new_claim(&w, refused).await;
}

#[tokio::test]
async fn a_removed_sandbox_gets_no_claim() {
    let w = World::new().await;
    let data = [path("/data")];
    w.reserve_all(&w.request(w.volume, &data)).await.unwrap();
    w.db.remove_sandbox(w.sandbox).await;
    let sandbox_id = w.sandbox;
    no_new_claim(&w, Refusal::SandboxGone { sandbox_id }).await;
}

#[tokio::test]
async fn a_run_that_names_no_node_sends_the_writer_back_to_the_save() {
    let w = World::new().await;
    w.db.add_run_row(w.sandbox, w.node).await;
    let open = w.mounted().await;
    w.db.set_sandbox_unplaced(w.sandbox).await;
    w.db.add_run_row(w.sandbox, w.node).await;
    w.end(open.attachment_id).await.unwrap();
    let next = started(&w, "b").await.unwrap();
    assert_eq!(next.write_start, WriteStart::BackToSave);
}

#[tokio::test]
async fn a_run_that_names_no_node_before_any_run_row_sends_the_writer_back_to_the_save() {
    let w = World::new().await;
    let open = w.mounted().await;
    w.db.set_sandbox_unplaced(w.sandbox).await;
    w.db.add_run_row(w.sandbox, w.node).await;
    w.end(open.attachment_id).await.unwrap();
    let next = started(&w, "b").await.unwrap();
    assert_eq!(next.write_start, WriteStart::BackToSave);
}

#[tokio::test]
async fn an_attach_older_than_every_run_row_keeps_the_writer_on_its_node() {
    for moved in [true, false] {
        let mut w = World::new().await;
        let open = w.mounted().await;
        if moved {
            w.node = NodeId::new();
        }
        w.db.add_run_row(w.sandbox, w.node).await;
        w.end(open.attachment_id).await.unwrap();
        let next = started(&w, "b").await;
        if moved {
            let volume_id = w.volume;
            let elsewhere = Refusal::PinnedToAnotherNode { volume_id };
            assert_eq!(refusal(next), elsewhere);
        } else {
            let from = open.attachment_id;
            assert_eq!(next.unwrap().write_start, WriteStart::GoOn { from });
        }
    }
}

/// A writer on the home node worked, then one on another node, whose mount
/// was reported or not. The start back home is not told to go on.
async fn a_later_writer_elsewhere(rows_first: bool, worked: bool) {
    let w = World::new().await;
    let home = w.node;
    if rows_first {
        w.db.add_run_row(w.sandbox, home).await;
    }
    let first = w.mounted().await;
    w.end(first.attachment_id).await.unwrap();
    w.db.set_sandbox_node(w.sandbox, NodeId::new()).await;
    let mut tx = w.db.begin().await;
    let later = tx
        .ensure_attachment(w.org, w.sandbox, w.volume, "b", SLOTS)
        .await
        .unwrap();
    if worked {
        let more = [path("/more")];
        let request = w.request(w.volume, &more);
        tx.request_mounts(&request).await.unwrap();
        let answer = tx.confirm_mounted(more[0].mount_id, later.attachment_id);
        assert_eq!(answer.await.unwrap(), MountAnswer::Done);
    }
    tx.commit().unwrap();
    w.end(later.attachment_id).await.unwrap();
    w.db.add_run_row(w.sandbox, home).await;
    let volume_id = w.volume;
    let elsewhere = Refusal::PinnedToAnotherNode { volume_id };
    assert_eq!(refusal(started(&w, "c").await), elsewhere);
}

#[tokio::test]
async fn a_later_unreported_writer_elsewhere_is_seen_with_rows_first() {
    a_later_writer_elsewhere(true, false).await;
}

#[tokio::test]
async fn a_later_worked_writer_elsewhere_is_seen_with_rows_first() {
    a_later_writer_elsewhere(true, true).await;
}

#[tokio::test]
async fn a_later_unreported_writer_elsewhere_is_seen_with_rows_later() {
    a_later_writer_elsewhere(false, false).await;
}

#[tokio::test]
async fn a_later_worked_writer_elsewhere_is_seen_with_rows_later() {
    a_later_writer_elsewhere(false, true).await;
}

#[tokio::test]
async fn an_open_attachment_of_an_ended_run_is_listed_as_left_over() {
    for has_rows in [true, false] {
        let w = World::new().await;
        if has_rows {
            w.db.add_run_row(w.sandbox, w.node).await;
        }
        let open = w.mounted().await;
        let mut tx = w.db.begin().await;
        let running = tx.sandboxes_with_leftover_volumes(None, 10).await.unwrap();
        assert!(running.is_empty());
        drop(tx);
        w.db.end_sandbox_run(w.sandbox).await;
        let mut tx = w.db.begin().await;
        let listed = tx.sandboxes_with_leftover_volumes(None, 10).await.unwrap();
        let listed: Vec<_> = listed
            .iter()
            .map(|left| (left.attachment_id, left.sandbox_gone))
            .collect();
        let wanted = has_rows.then_some((open.attachment_id, false));
        assert_eq!(listed, Vec::from_iter(wanted));
    }
}

#[tokio::test]
async fn only_a_deleted_sandbox_with_no_open_run_ends_all_its_attachments() {
    let w = World::new().await;
    w.db.add_run_row(w.sandbox, w.node).await;
    let open = w.mounted().await;
    let sandbox_id = w.sandbox;
    let refused = Refusal::SandboxNotDeleted { sandbox_id };
    // A delete may still come, so the caller asks again.
    assert!(!refused.is_final());
    // Live; no open run but not deleted; deleted with an open run.
    for case in 0..3 {
        match case {
            1 => w.db.end_sandbox_run(w.sandbox).await,
            2 => {
                w.db.add_run_row(w.sandbox, w.node).await;
                w.db.remove_sandbox(w.sandbox).await;
            }
            _ => {}
        }
        let mut tx = w.db.begin().await;
        let out = tx.end_sandbox_attachments(w.sandbox, EndProof::NodeHoldsNothing);
        assert_eq!(refusal(out.await), refused, "case {case}");
    }
    w.db.end_sandbox_run(w.sandbox).await;
    let mut tx = w.db.begin().await;
    let out = tx.end_sandbox_attachments(w.sandbox, EndProof::NodeHoldsNothing);
    let ended = out.await.unwrap().ended;
    assert_eq!(ended[0].attachment_id, open.attachment_id);
}

#[tokio::test]
async fn a_late_repeat_of_a_stop_leaves_the_new_writer_alone() {
    let w = World::new().await;
    let old = w.mounted().await;
    w.end(old.attachment_id).await.unwrap();
    w.db.set_sandbox_node(w.sandbox, w.node).await;
    let mut tx = w.db.begin().await;
    let volumes = w.volumes();
    let next = tx.attach_for_new_vm(w.sandbox, w.node, "next", SLOTS, &volumes, &[]);
    let new = done(next.await.unwrap()).volumes[0].attachment;
    tx.commit().unwrap();

    assert!(w.end(old.attachment_id).await.unwrap().is_empty());
    let mut tx = w.db.begin().await;
    let wide = tx.end_sandbox_attachments(w.sandbox, EndProof::NodeHoldsNothing);
    let sandbox_id = w.sandbox;
    assert_eq!(
        refusal(wide.await),
        Refusal::SandboxNotDeleted { sandbox_id }
    );
    assert_eq!(tx.open_attachments(w.sandbox).await.unwrap(), [new]);
}
