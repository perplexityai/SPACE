use std::collections::{BTreeMap, BTreeSet};

use pplx_space_accounts::{NodeId, OrgId};
use pplx_space_artifact_model::VolumeId;
use pplx_space_node_model::NodeVolumeNeed;
use pplx_space_postgres_pool::{DbError, Tx};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::{LocalArtifactId, SnapshotId};
use time::OffsetDateTime;
use uuid::Uuid;

use super::{AttachmentRow, LayerRow, MemTx, MountRow, SavedStateRow, State, VolumeRow};
use crate::contract::{
    Access, Attach, Attached, AttachedVolume, BackupPage, BootAttachment, BootMount, ClearMerged,
    ClearRefusal, DeleteNodes, Done, EndProof, EndSavedState, Ended, EndedAttachment, FencingToken,
    KeptAttachment, KeptWhy, LayerBucket, LayerId, Leftover, LostLayerOutcome, LostLayerUsers,
    MAX_PATH_BYTES, MAX_SANDBOX_VOLUMES, MergedLayer, MergedUnusable, MountAnswer, MountFailure,
    MountRequest, MountResult, MovedBack, NodeHolds, NodeVolumeHolds, NotYet, OpenAttachment,
    PinBy, Refusal, Requested, SandboxMountId, SandboxVolumesDeleted, SaveLayer, SaveOutcome,
    SavedOrigin, SavedState, SavedVolume, SealCheck, SealKind, SealVolume, StartAttach, StartOf,
    StateRefused, StepError, VolumeAttachmentId, VolumeMounts, VolumeSteps, WriteClaim, WriteStart,
    attachment_id, check_mount_list, overlaps,
};
use crate::layer::{
    CHECKPOINT_STACK_LAYERS, InsertLayer, InsertMerged, Layer, LayerStorage, MAX_STACK_LAYERS,
    MarkBackedUp, NewLayer, Release, UNSTORED_LAYER_GRACE,
};

fn layer_id(id: Uuid) -> LayerId {
    LayerId::from_uuid(id)
}

fn unavailable(volume_id: VolumeId) -> Refusal {
    Refusal::VolumeUnavailable { volume_id }
}

/// What every new layer row must hold.
fn well_formed(layer: &NewLayer) -> Result<(), Refusal> {
    let hex = |byte: u8| matches!(byte, b'0'..=b'9' | b'a'..=b'f');
    if layer.content_sha256.len() != 64 || !layer.content_sha256.bytes().all(hex) {
        return Err(Refusal::BadLayerDigest {
            layer_id: layer_id(layer.id),
        });
    }
    if layer.size_bytes <= 0 {
        return Err(Refusal::BadLayerSize {
            layer_id: layer_id(layer.id),
        });
    }
    Ok(())
}

fn same_file(layer: &Layer, new: &NewLayer) -> bool {
    layer.id == new.id
        && layer.size_bytes == new.size_bytes
        && layer.content_sha256 == new.content_sha256
        && layer.source_node_id == new.source_node_id
}

impl State {
    fn next_seq(&mut self) -> u64 {
        self.seq += 1;
        self.seq
    }

    fn volume(&self, id: VolumeId) -> Result<&VolumeRow, Refusal> {
        self.rows
            .volumes
            .get(&id)
            .filter(|volume| !volume.delete_requested)
            .ok_or(unavailable(id))
    }

    fn raise_token(&mut self, id: VolumeId) -> i64 {
        self.rows.volumes.get_mut(&id).map_or(0, |volume| {
            volume.fencing_token += 1;
            volume.fencing_token
        })
    }

    fn set_current(&mut self, id: VolumeId, layer: Option<LayerId>) {
        if let Some(volume) = self.rows.volumes.get_mut(&id) {
            volume.current_layer = layer;
        }
    }

    fn attachment(&self, id: VolumeAttachmentId) -> Option<&AttachmentRow> {
        self.rows.attachments.iter().find(|row| row.id == id)
    }

    fn open(&self) -> impl Iterator<Item = &AttachmentRow> {
        self.rows.attachments.iter().filter(|row| !row.ended)
    }

    fn view(&self, row: &AttachmentRow) -> OpenAttachment {
        let volume = self.rows.volumes.get(&row.volume_id);
        OpenAttachment {
            attachment_id: row.id,
            volume_id: row.volume_id,
            fencing_token: volume.map_or(0, |volume| volume.fencing_token),
            current_layer: volume.and_then(|volume| volume.current_layer),
            access: row.access,
            slot: row.slot,
        }
    }

    fn open_of(&self, sandbox_id: SandboxId) -> Vec<OpenAttachment> {
        let mut open: Vec<_> = self
            .open()
            .filter(|row| row.sandbox_id == sandbox_id)
            .map(|row| self.view(row))
            .collect();
        open.sort_by_key(|row| row.volume_id);
        open
    }

    /// The guest may have written through it: it is writable and a mount of the
    /// volume has not failed or been cancelled, or an attach under it has an
    /// unknown outcome.
    fn may_hold_writes(&self, row: &AttachmentRow) -> bool {
        row.access == Access::Write
            && (self.outcome_unknown.contains(&row.id)
                || self.rows.mounts.iter().any(|mount| {
                    mount.sandbox_id == row.sandbox_id
                        && mount.volume_id == row.volume_id
                        && (mount.mounted || !mount.unmounted)
                }))
    }

    fn may_hold_unknown(&self, row: &AttachmentRow) -> bool {
        row.access == Access::Write && self.outcome_unknown.contains(&row.id)
    }

    fn end(&mut self, id: VolumeAttachmentId) -> Option<EndedAttachment> {
        let row = self
            .rows
            .attachments
            .iter_mut()
            .find(|row| row.id == id && !row.ended)?;
        row.ended = true;
        let volume_id = row.volume_id;
        self.ended_at.insert(id, OffsetDateTime::now_utc());
        // No token above the one in force when a delete was asked.
        if !self
            .rows
            .volumes
            .get(&volume_id)
            .is_some_and(|volume| volume.delete_requested)
        {
            self.raise_token(volume_id);
        }
        Some(EndedAttachment {
            attachment_id: id,
            volume_id,
            fencing_token: self
                .rows
                .volumes
                .get(&volume_id)
                .map_or(0, |volume| volume.fencing_token),
        })
    }

    fn end_sandbox(&mut self, sandbox_id: SandboxId) -> Vec<EndedAttachment> {
        let ids: Vec<_> = self
            .open_of(sandbox_id)
            .iter()
            .map(|row| row.attachment_id)
            .collect();
        ids.into_iter().filter_map(|id| self.end(id)).collect()
    }

    fn live_mounts(&self, sandbox_id: SandboxId) -> impl Iterator<Item = &MountRow> {
        self.rows
            .mounts
            .iter()
            .filter(move |row| row.sandbox_id == sandbox_id && !row.unmounted)
    }

    /// The volumes of the sandbox's live mounts, each with its access.
    fn mounted_volumes(&self, sandbox_id: SandboxId) -> BTreeMap<VolumeId, Access> {
        let mut volumes = BTreeMap::new();
        for mount in self.live_mounts(sandbox_id) {
            let access = volumes.entry(mount.volume_id).or_insert(Access::Read);
            if mount.access == Access::Write {
                *access = Access::Write;
            }
        }
        volumes
    }

    /// Another sandbox mounts, has attached, or once mounted the volume.
    fn taken_by_another(&self, volume_id: VolumeId, sandbox_id: SandboxId) -> bool {
        self.rows.mounts.iter().any(|row| {
            row.volume_id == volume_id
                && row.sandbox_id != sandbox_id
                && (!row.unmounted
                    || (row.mounted && !self.gone_sandboxes.contains(&row.sandbox_id)))
        }) || self
            .open()
            .any(|row| row.volume_id == volume_id && row.sandbox_id != sandbox_id)
    }

    /// The disk of a failed or cancelled mount is still in.
    fn disk_coming_out(&self, sandbox_id: SandboxId, volume_id: VolumeId) -> bool {
        self.open()
            .any(|row| row.sandbox_id == sandbox_id && row.volume_id == volume_id)
            && !self
                .live_mounts(sandbox_id)
                .any(|mount| mount.volume_id == volume_id)
    }

    fn volume_mount_running(&self, sandbox_id: SandboxId, volume_id: VolumeId) -> bool {
        self.live_mounts(sandbox_id)
            .any(|mount| mount.volume_id == volume_id && !mount.mounted)
            || self.disk_coming_out(sandbox_id, volume_id)
    }

    fn mount_running(&self, sandbox_id: SandboxId) -> bool {
        self.live_mounts(sandbox_id).any(|mount| !mount.mounted)
            || self
                .open()
                .filter(|row| row.sandbox_id == sandbox_id)
                .any(|row| self.disk_coming_out(sandbox_id, row.volume_id))
    }

    fn row(&self, id: Uuid) -> Option<&LayerRow> {
        self.rows.layers.iter().find(|row| row.layer.id == id)
    }

    fn row_mut(&mut self, id: Uuid) -> Option<&mut LayerRow> {
        self.rows.layers.iter_mut().find(|row| row.layer.id == id)
    }

    /// Bottom first.
    fn stack(&self, top: Uuid) -> Vec<Layer> {
        let mut stack = Vec::new();
        let mut next = Some(top);
        while let Some(row) = next.and_then(|id| self.row(id)) {
            stack.push(row.layer.clone());
            next = row.layer.parent_id;
        }
        stack.reverse();
        stack
    }

    fn deleting(&self, id: Uuid) -> bool {
        self.row(id).is_none_or(|row| {
            row.layer.delete_requested_at.is_some() || row.layer.deleted_at.is_some()
        })
    }

    /// Why a new layer of the volume cannot sit on `parent`.
    fn parent_refusal(&self, volume_id: VolumeId, parent: Option<Uuid>) -> Option<Refusal> {
        let parent = parent?;
        if self.deleting(parent) {
            return Some(Refusal::LayerBeingDeleted {
                layer_id: layer_id(parent),
            });
        }
        (self.stack(parent).len() >= MAX_STACK_LAYERS).then_some(Refusal::StackFull { volume_id })
    }

    fn placed_in(
        &self,
        bucket: Option<&LayerBucket>,
        volume_id: VolumeId,
        new: &NewLayer,
    ) -> Result<NewLayer, Refusal> {
        let bucket = bucket.ok_or(Refusal::LayerStorageNotSet)?;
        let org_id = self.volume(volume_id)?.org_id;
        let org_id = org_id.ok_or(Refusal::VolumeNotFound { volume_id })?;
        Ok(bucket.place(org_id, volume_id, new))
    }

    /// `new`, where a registration records it. Unlike [`Self::placed_in`], a
    /// volume being deleted still has its place.
    fn registered(
        &self,
        bucket: &LayerBucket,
        volume_id: VolumeId,
        new: &NewLayer,
    ) -> Result<NewLayer, Refusal> {
        let org_id = self
            .rows
            .volumes
            .get(&volume_id)
            .and_then(|volume| volume.org_id)
            .ok_or(Refusal::VolumeNotFound { volume_id })?;
        Ok(bucket.place(org_id, volume_id, new))
    }

    /// A new file is recorded as made by the node that saves it.
    fn made_by(node_id: NodeId, new: &NewLayer) -> Result<(), Refusal> {
        if new.source_node_id != node_id.as_uuid() {
            return Err(Refusal::NotThisNodesLayer {
                layer_id: layer_id(new.id),
            });
        }
        Ok(())
    }

    fn add_layer(&mut self, volume_id: VolumeId, parent_id: Option<Uuid>, new: &NewLayer) {
        let seq = self.next_seq();
        self.rows.layers.push(LayerRow {
            layer: Layer {
                id: new.id,
                volume_id: volume_id.as_uuid(),
                parent_id,
                storage: new.storage.clone(),
                size_bytes: new.size_bytes,
                content_sha256: new.content_sha256.clone(),
                source_node_id: new.source_node_id,
                created_at: OffsetDateTime::now_utc(),
                backup_completed_at: None,
                delete_requested_at: None,
                deleted_at: None,
            },
            seq,
            was_current: false,
        });
    }

    fn make_current(&mut self, volume_id: VolumeId, id: Uuid) {
        if let Some(row) = self.row_mut(id) {
            row.was_current = true;
        }
        self.set_current(volume_id, Some(layer_id(id)));
    }

    fn used(&self, id: Uuid) -> bool {
        let by_volume =
            self.rows.volumes.values().any(|volume| {
                !volume.delete_requested && volume.current_layer == Some(layer_id(id))
            });
        let by_saved = self
            .rows
            .saved_states
            .iter()
            .any(|row| !row.deleted && row.layer_id == layer_id(id));
        by_volume
            || by_saved
            || self
                .rows
                .layers
                .iter()
                .any(|row| row.layer.parent_id == Some(id) && !self.deleting(row.layer.id))
    }

    /// The release rule, in this one place: whether an open attachment holds
    /// the layer. It does if the layer's volume, or a volume whose stack has
    /// the layer, is attached.
    fn held(&self, id: Uuid) -> bool {
        let own = self.row(id).map(|row| row.layer.volume_id);
        self.open().any(|attachment| {
            Some(attachment.volume_id.as_uuid()) == own
                || self
                    .rows
                    .volumes
                    .get(&attachment.volume_id)
                    .and_then(|volume| volume.current_layer)
                    .is_some_and(|top| self.stack(top.as_uuid()).iter().any(|layer| layer.id == id))
        })
    }

    /// The later of the layer's own row and the last end of an attachment of
    /// the volume that made it.
    fn last_use(&self, layer: &Layer) -> OffsetDateTime {
        self.rows
            .attachments
            .iter()
            .filter(|row| row.volume_id.as_uuid() == layer.volume_id)
            .filter_map(|row| self.ended_at.get(&row.id).copied())
            .fold(layer.created_at, OffsetDateTime::max)
    }

    fn sweep(&mut self, limit: u32) -> u64 {
        let now = OffsetDateTime::now_utc();
        let mut marked = 0;
        loop {
            // A marked child frees its parent, so go round again.
            let before = marked;
            let due: Vec<_> = self
                .rows
                .layers
                .iter()
                .filter(|row| {
                    row.layer.delete_requested_at.is_none()
                        && (row.layer.backup_completed_at.is_some()
                            || now - self.last_use(&row.layer) >= UNSTORED_LAYER_GRACE)
                })
                .map(|row| row.layer.id)
                .collect();
            for id in due {
                if marked < u64::from(limit) && self.release(id) == Release::MarkedForDelete {
                    marked += 1;
                }
            }
            if marked == before {
                return marked;
            }
        }
    }

    fn release(&mut self, id: Uuid) -> Release {
        let Some(row) = self.row(id) else {
            return Release::NotFound;
        };
        if row.layer.delete_requested_at.is_some() {
            return Release::AlreadyMarked;
        }
        if self.used(id) || self.held(id) {
            return Release::StillUsed;
        }
        if let Some(row) = self.row_mut(id) {
            row.layer.delete_requested_at = Some(OffsetDateTime::now_utc());
        }
        Release::MarkedForDelete
    }

    /// [`Self::release`], then on down while the layer below is now unused.
    /// Returns how many it marked.
    fn release_down(&mut self, id: Uuid) -> (Release, u64) {
        let first = self.release(id);
        let mut marked = 0;
        let mut next = Some(id);
        let mut answer = first;
        while answer == Release::MarkedForDelete {
            marked += 1;
            next = next.and_then(|id| self.row(id)?.layer.parent_id);
            answer = next.map_or(Release::NotFound, |id| self.release(id));
        }
        (first, marked)
    }

    /// Ends the live saved states that `matches` picks, and releases their
    /// layers.
    fn end_saved(&mut self, matches: impl Fn(&SavedStateRow) -> bool) -> u64 {
        let mut layers = Vec::new();
        for row in &mut self.rows.saved_states {
            if !row.deleted && matches(row) {
                row.deleted = true;
                layers.push(row.layer_id);
            }
        }
        for layer in &layers {
            self.release(layer.as_uuid());
        }
        layers.len() as u64
    }

    /// Writes rows that are ended already, so that the save of this state is
    /// refused when it arrives. A volume with no layer can have no row.
    fn end_before_save(
        &mut self,
        sandbox_id: SandboxId,
        local_artifact_id: LocalArtifactId,
    ) -> EndSavedState {
        let mut answer = EndSavedState::AlreadyEnded;
        for row in self.open_of(sandbox_id) {
            if let Some(layer_id) = row.current_layer {
                self.rows.saved_states.push(SavedStateRow {
                    id: SnapshotId::new(),
                    volume_id: row.volume_id,
                    layer_id,
                    origin: SavedOrigin::Checkpoint,
                    sandbox_id,
                    local_artifact_id,
                    slot: row.slot,
                    deleted: true,
                });
                answer = EndSavedState::Ended(0);
            }
        }
        answer
    }

    fn unstored(&self) -> impl Iterator<Item = &LayerRow> {
        self.rows.layers.iter().filter(|row| {
            row.layer.backup_completed_at.is_none()
                && row.layer.delete_requested_at.is_none()
                && row.layer.deleted_at.is_none()
        })
    }

    fn next_lost(&self, node_id: NodeId) -> Option<LayerId> {
        self.unstored()
            .filter(|row| {
                row.layer.source_node_id == node_id.as_uuid()
                    && !self.deleting(row.layer.id)
                    && self.used(row.layer.id)
            })
            // The deepest first, so that a child goes before its parent.
            .max_by_key(|row| (self.stack(row.layer.id).len(), row.seq))
            .map(|row| layer_id(row.layer.id))
    }

    /// The layer and every layer stacked on it.
    fn and_above(&self, id: Uuid) -> BTreeSet<Uuid> {
        self.rows
            .layers
            .iter()
            .filter(|row| self.stack(row.layer.id).iter().any(|layer| layer.id == id))
            .map(|row| row.layer.id)
            .collect()
    }

    fn users(&self, id: Uuid) -> LostLayerUsers {
        let lost = self.and_above(id);
        let paused: BTreeSet<_> = self
            .rows
            .saved_states
            .iter()
            .filter(|row| {
                !row.deleted
                    && row.origin == SavedOrigin::Suspend
                    && lost.contains(&row.layer_id.as_uuid())
            })
            .map(|row| row.sandbox_id)
            .collect();
        LostLayerUsers {
            paused: paused.into_iter().collect(),
            unstarted_forks: Vec::new(),
        }
    }

    fn boot_mounts(&self, sandbox_id: SandboxId, volume_id: VolumeId) -> Vec<BootMount> {
        self.live_mounts(sandbox_id)
            .filter(|mount| mount.volume_id == volume_id)
            .map(|mount| BootMount {
                mount_id: mount.id,
                path: mount.path.clone(),
                subpath: mount.subpath.clone(),
                read_only: mount.access == Access::Read,
            })
            .collect()
    }

    /// Whether a new attachment of the volume would start on a stack that is
    /// too deep to go on saving.
    fn too_deep_to_start(&self, volume_id: VolumeId) -> bool {
        self.rows
            .volumes
            .get(&volume_id)
            .and_then(|volume| volume.current_layer)
            .is_some_and(|top| self.stack(top.as_uuid()).len() >= CHECKPOINT_STACK_LAYERS)
    }

    fn worked_under(&self, id: VolumeAttachmentId) -> bool {
        self.rows
            .mounts
            .iter()
            .any(|row| row.mounted_by == Some(id))
    }

    /// The open attachments of the sandbox that this VM run made.
    fn open_of_vm(&self, sandbox_id: SandboxId, vm_run_id: &str) -> Vec<VolumeAttachmentId> {
        self.open()
            .filter(|row| {
                row.sandbox_id == sandbox_id
                    && self.of_vm(sandbox_id, row.volume_id, vm_run_id, row.id)
            })
            .map(|row| row.id)
            .collect()
    }

    /// Why `proof` does not end the open attachment `id`.
    fn kept(&self, id: VolumeAttachmentId, proof: EndProof) -> Option<KeptAttachment> {
        let row = self.open().find(|row| row.id == id)?;
        let why = match proof {
            EndProof::NodeHoldsNothing => None,
            EndProof::MachineLost => (row.access == Access::Write
                && self
                    .rows
                    .volumes
                    .get(&row.volume_id)
                    .is_some_and(|volume| !volume.delete_requested))
            .then_some(KeptWhy::NeverSaved),
            EndProof::AttachNeverSent { .. } | EndProof::AttachFailedNeverMounted(_) => {
                // Only the node the attachment was made on can say so.
                let other = matches!(proof, EndProof::AttachFailedNeverMounted(never)
                    if row.node_id != never.node_id());
                let live = self.rows.mounts.iter().any(|mount| {
                    mount.sandbox_id == row.sandbox_id
                        && mount.volume_id == row.volume_id
                        && !mount.unmounted
                });
                if other {
                    Some(KeptWhy::OtherNode)
                } else if self.worked_under(id)
                    || (row.access == Access::Write && self.outcome_unknown.contains(&id))
                {
                    Some(KeptWhy::EverMounted)
                } else {
                    live.then_some(KeptWhy::StillMounted)
                }
            }
        };
        why.map(|why| KeptAttachment {
            attachment_id: id,
            volume_id: row.volume_id,
            why,
        })
    }

    /// Ends what `proof` allows.
    fn end_by(&mut self, ids: &[VolumeAttachmentId], proof: EndProof) -> Ended {
        let mut answer = Ended::default();
        for &id in ids {
            if proof.only().is_some_and(|only| only != id) {
                continue;
            }
            match self.kept(id, proof) {
                Some(kept) => answer.kept.push(kept),
                None => answer.ended.extend(self.end(id)),
            }
        }
        if matches!(
            proof,
            EndProof::AttachNeverSent { .. } | EndProof::AttachFailedNeverMounted(_)
        ) {
            for ended in &answer.ended {
                if self.only_unmounted(ended.attachment_id) {
                    self.never_wrote.insert(ended.attachment_id);
                }
            }
        }
        if let EndProof::AttachNeverSent { attachment_id } = proof
            && !answer.ended.is_empty()
        {
            self.mark_never_sent(attachment_id);
        }
        answer
    }

    /// Whether the attachment has mounts and every one is closed, never having
    /// worked.
    fn only_unmounted(&self, id: VolumeAttachmentId) -> bool {
        let Some(row) = self.attachment(id) else {
            return false;
        };
        let mut own = self
            .rows
            .mounts
            .iter()
            .filter(|m| m.sandbox_id == row.sandbox_id && m.volume_id == row.volume_id)
            .peekable();
        own.peek().is_some() && own.all(|m| m.unmounted && !m.mounted)
    }

    /// The mounts closed under the attachment, with no reason yet, failed to
    /// attach.
    fn mark_never_sent(&mut self, id: VolumeAttachmentId) {
        let Some(row) = self.attachment(id) else {
            return;
        };
        let (sandbox_id, volume_id) = (row.sandbox_id, row.volume_id);
        for mount in &mut self.rows.mounts {
            if mount.sandbox_id == sandbox_id
                && mount.volume_id == volume_id
                && mount.unmounted
                && !mount.mounted
            {
                mount
                    .failure
                    .get_or_insert(MountFailure::DeviceAttachFailed);
            }
        }
    }

    fn open_ids(&self, sandbox_id: SandboxId) -> Vec<VolumeAttachmentId> {
        self.open_of(sandbox_id)
            .iter()
            .map(|row| row.attachment_id)
            .collect()
    }

    fn delete_sandbox(&mut self, sandbox_id: SandboxId, proof: EndProof) -> SandboxVolumesDeleted {
        let here: BTreeSet<VolumeId> = self
            .rows
            .mounts
            .iter()
            .filter(|m| m.sandbox_id == sandbox_id && m.mounted)
            .map(|m| m.volume_id)
            .collect();
        let only_here: Vec<VolumeId> = here
            .into_iter()
            .filter(|&id| {
                !self.rows.mounts.iter().any(|m| {
                    m.volume_id == id
                        && m.sandbox_id != sandbox_id
                        && (!m.unmounted
                            || (m.mounted && !self.gone_sandboxes.contains(&m.sandbox_id)))
                }) && !self
                    .open()
                    .any(|row| row.volume_id == id && row.sandbox_id != sandbox_id)
            })
            .collect();
        let marked: Vec<VolumeId> = only_here
            .into_iter()
            .filter(|id| {
                self.rows.volumes.get_mut(id).is_some_and(|volume| {
                    volume.lifetime == "sandbox"
                        && !std::mem::replace(&mut volume.delete_requested, true)
                })
            })
            .collect();
        let mut mounts_closed = 0;
        for mount in &mut self.rows.mounts {
            if mount.sandbox_id == sandbox_id && !mount.unmounted {
                mount.unmounted = true;
                mounts_closed += 1;
            }
        }
        let ids = self.open_ids(sandbox_id);
        SandboxVolumesDeleted {
            ended: self.end_by(&ids, proof),
            mounts_closed,
            marked,
        }
    }

    fn close_unplaced(&mut self, sandbox_id: SandboxId, of: StartOf) -> Result<u64, Refusal> {
        if of == StartOf::Wake {
            return Ok(0);
        }
        if let Some(row) = self.open_of(sandbox_id).first() {
            return Err(Refusal::AttachmentOpen {
                volume_id: row.volume_id,
            });
        }
        let mut closed = 0;
        for row in &mut self.rows.mounts {
            if row.sandbox_id == sandbox_id && !row.unmounted && !row.mounted {
                row.unmounted = true;
                closed += 1;
            }
        }
        Ok(closed)
    }

    /// The node an attachment is on: that of the open run. With none, the one
    /// node that every run since the attach names, or of the attach where the
    /// sandbox has no run rows. `None` where that cannot be told.
    fn on_node(&self, row: &AttachmentRow) -> Option<NodeId> {
        let sandbox_id = row.sandbox_id;
        if let Some(&run) = self.runs.get(&sandbox_id)
            && !self.idle_sandboxes.contains(&sandbox_id)
        {
            return run;
        }
        let Some(runs) = self.run_rows.get(&sandbox_id) else {
            return Some(row.node_id);
        };
        let opened = self.opened_at.get(&row.id).copied().unwrap_or_default();
        if self.unnamed_runs.get(&sandbox_id) > Some(&opened) {
            return None;
        }
        let since = runs.iter().rposition(|&(seq, _)| seq < opened);
        let mut nodes = runs.iter().skip(since.unwrap_or(0)).map(|&(_, node)| node);
        // With no run row from before the attach, only the attachment names its node.
        let first = since.and_then(|_| nodes.next()).unwrap_or(row.node_id);
        nodes.all(|node| node == first).then_some(first)
    }

    /// Whether the sandbox-wide end may run: its row is gone and no run row of
    /// it is open.
    fn deleted_for_good(&self, sandbox_id: SandboxId) -> Result<(), Refusal> {
        let open_run_row = self.run_rows.contains_key(&sandbox_id)
            && self.runs.contains_key(&sandbox_id)
            && !self.idle_sandboxes.contains(&sandbox_id);
        if self.gone_sandboxes.contains(&sandbox_id) && !open_run_row {
            Ok(())
        } else {
            Err(Refusal::SandboxNotDeleted { sandbox_id })
        }
    }

    /// The nodes of the volume's open attachments.
    fn attached_nodes(&self, volume_id: VolumeId) -> Result<BTreeSet<NodeId>, Refusal> {
        self.open()
            .filter(|row| row.volume_id == volume_id)
            .map(|row| {
                self.on_node(row).ok_or(Refusal::NodeUnknown {
                    attachment_id: row.id,
                })
            })
            .collect()
    }

    fn attached(&self, ids: &[VolumeAttachmentId]) -> Attached {
        let mut rows: Vec<_> = ids.iter().filter_map(|id| self.attachment(*id)).collect();
        rows.sort_by_key(|row| row.volume_id);
        Attached {
            ended: Vec::new(),
            volumes: rows
                .into_iter()
                .map(|row| {
                    let attachment = self.view(row);
                    AttachedVolume {
                        first_file: attachment.current_layer.is_none()
                            && !self.written_before(row.volume_id, row.id)
                            && !self.worked_under(attachment.attachment_id),
                        mounts: self.boot_mounts(row.sandbox_id, row.volume_id),
                        attachment,
                        layers: attachment
                            .current_layer
                            .map_or_else(Vec::new, |top| self.stack(top.as_uuid())),
                    }
                })
                .collect(),
        }
    }

    /// The only copy of a layer of the volume is on another node.
    fn pinned_away(&self, volume_id: VolumeId, node_id: NodeId) -> bool {
        self.rows
            .volumes
            .get(&volume_id)
            .and_then(|volume| volume.current_layer)
            .is_some_and(|top| {
                self.stack(top.as_uuid()).iter().any(|layer| {
                    layer.backup_completed_at.is_none() && layer.source_node_id != node_id.as_uuid()
                })
            })
    }

    fn attach(
        &mut self,
        sandbox_id: SandboxId,
        node_id: NodeId,
        vm_run_id: &str,
        slots: u32,
        new: &[VolumeId],
        saved: &[SavedState],
    ) -> Result<Attach, Refusal> {
        if vm_run_id.is_empty() {
            return Err(Refusal::EmptyVmRunId);
        }
        self.open_run_on(sandbox_id, node_id)?;
        let volumes = self.mounted_volumes(sandbox_id);
        let named: BTreeSet<_> = new.iter().copied().collect();
        if named.len() != new.len() || !named.iter().eq(volumes.keys()) {
            return Err(Refusal::AttachmentConflict);
        }
        let (reused, stale): (Vec<_>, Vec<_>) = self
            .open()
            .filter(|row| row.sandbox_id == sandbox_id)
            .cloned()
            .partition(|row| {
                row.id == self.vm_attachment_id(sandbox_id, row.volume_id, vm_run_id)
                    && volumes.get(&row.volume_id) == Some(&row.access)
            });
        let mut ids: Vec<_> = reused.iter().map(|row| row.id).collect();
        // Also on a repeat: no answer hands out a volume that is being deleted.
        for &volume_id in volumes.keys() {
            self.volume(volume_id)?;
        }
        if stale.is_empty() && reused.len() == volumes.len() {
            return Ok(Attach::AlreadyDone(self.attached(&ids)));
        }
        if self.draining.contains(&node_id) {
            return Err(Refusal::NodeDraining { node_id });
        }
        if let Some(&volume_id) = volumes.keys().find(|id| self.pinned_away(**id, node_id)) {
            return Err(Refusal::PinnedToAnotherNode { volume_id });
        }
        let mut ended = Vec::new();
        for row in &stale {
            if self.may_hold_writes(row) {
                return Err(Refusal::UnsavedAttachmentOpen {
                    volume_id: row.volume_id,
                    attachment_id: row.id,
                });
            }
            ended.extend(self.end(row.id));
        }
        let limit = MAX_SANDBOX_VOLUMES.min(slots as usize);
        let mut slot_of = BTreeMap::new();
        let mut taken = BTreeSet::new();
        for state in saved {
            let volume_id = state.volume_id;
            if !volumes.contains_key(&volume_id) {
                return Err(Refusal::SavedMismatch { volume_id });
            }
            if !self.rows.saved_states.iter().any(|row| {
                !row.deleted
                    && row.sandbox_id == sandbox_id
                    && row.volume_id == volume_id
                    && row.layer_id == state.layer_id
            }) {
                return Err(Refusal::SavedStateEnded { volume_id });
            }
            if self.volume(volume_id)?.current_layer != Some(state.layer_id) {
                return Err(Refusal::SavedMismatch { volume_id });
            }
            if let Some(slot) = state.slot
                && (slot < 0 || slot >= i64::from(slots) || !taken.insert(slot))
            {
                return Err(Refusal::MountLimit { volume_id });
            }
            slot_of.insert(volume_id, state.slot);
        }
        // A reused attachment keeps its slot, and no new one may take it.
        for row in &reused {
            let wanted = slot_of.get(&row.volume_id).copied().flatten();
            let fits = match wanted {
                Some(slot) => slot == row.slot,
                None => taken.insert(row.slot),
            };
            if !fits {
                return Err(Refusal::AttachmentConflict);
            }
        }
        for (count, (&volume_id, &access)) in volumes.iter().enumerate() {
            if reused.iter().any(|row| row.volume_id == volume_id) {
                continue;
            }
            if self.taken_by_another(volume_id, sandbox_id) {
                return Err(Refusal::VolumeInUse { volume_id });
            }
            if self.too_deep_to_start(volume_id) {
                return Err(Refusal::StackFull { volume_id });
            }
            let slot = match slot_of.get(&volume_id).copied().flatten() {
                Some(slot) => Some(slot),
                None => (0..i64::from(slots)).find(|slot| taken.insert(*slot)),
            };
            let Some(slot) = slot.filter(|_| count < limit) else {
                return Err(Refusal::MountLimit { volume_id });
            };
            let id = self.vm_attachment_id(sandbox_id, volume_id, vm_run_id);
            self.open_attachment(id, sandbox_id, volume_id, node_id, access, slot);
            ids.push(id);
        }
        Ok(Attach::Done(Attached {
            ended,
            ..self.attached(&ids)
        }))
    }

    fn request(&mut self, request: &MountRequest<'_>) -> Result<Requested, Refusal> {
        let MountRequest {
            operation_id,
            sandbox_id,
            ref volumes,
        } = *request;
        check_mount_list(request)?;
        if self.gone_sandboxes.contains(&sandbox_id) {
            return Err(Refusal::SandboxGone { sandbox_id });
        }
        let all: Vec<_> = volumes
            .iter()
            .flat_map(|volume| volume.mounts.iter().map(|mount| (volume.volume_id, mount)))
            .collect();
        let ids: BTreeSet<_> = all.iter().map(|(_, mount)| mount.mount_id).collect();
        let access = |read_only| {
            if read_only {
                Access::Read
            } else {
                Access::Write
            }
        };
        let earlier: Vec<_> = self
            .rows
            .mounts
            .iter()
            .filter(|row| row.operation_id == operation_id || ids.contains(&row.id))
            .collect();
        if !earlier.is_empty() {
            let same = earlier.len() == all.len()
                && all.iter().all(|&(volume_id, mount)| {
                    earlier.iter().any(|row| {
                        row.id == mount.mount_id
                            && row.operation_id == operation_id
                            && !row.unmounted
                            && row.sandbox_id == sandbox_id
                            && row.volume_id == volume_id
                            && row.path == mount.path
                            && row.subpath.as_deref() == mount.subpath
                            && row.access == access(mount.read_only)
                    })
                });
            return if same {
                Ok(Requested::AlreadyDone)
            } else {
                Err(Refusal::MountConflict)
            };
        }
        // Every volume is checked before the first row is written.
        for &VolumeMounts { volume_id, mounts } in volumes {
            self.volume(volume_id)?;
            if self.taken_by_another(volume_id, sandbox_id) {
                return Err(Refusal::VolumeInUse { volume_id });
            }
            let other_volume = |path: &str| {
                self.live_mounts(sandbox_id)
                    .any(|mount| mount.volume_id != volume_id && overlaps(&mount.path, path))
                    || all
                        .iter()
                        .any(|&(other, mount)| other != volume_id && overlaps(mount.path, path))
            };
            let clash = mounts.iter().any(|new| {
                new.path.len() > MAX_PATH_BYTES
                    || self
                        .live_mounts(sandbox_id)
                        .any(|mount| mount.path == new.path)
                    || other_volume(new.path)
            });
            if clash {
                return Err(Refusal::PathInUse);
            }
            let old = self
                .open()
                .find(|row| row.sandbox_id == sandbox_id && row.volume_id == volume_id);
            // A read attachment holds nothing that waits for a save.
            if self.run_over(sandbox_id)
                && let Some(old) = old
                && old.access == Access::Write
            {
                return Err(Refusal::UnsavedAttachmentOpen {
                    volume_id,
                    attachment_id: old.id,
                });
            }
            if self.disk_coming_out(sandbox_id, volume_id) {
                return Err(Refusal::MountInProgress { volume_id });
            }
            let writes = mounts.iter().any(|mount| !mount.read_only);
            let read_only_disk = self.open().any(|row| {
                row.sandbox_id == sandbox_id
                    && row.volume_id == volume_id
                    && row.access == Access::Read
            });
            if read_only_disk && writes {
                return Err(Refusal::ReadOnly { volume_id });
            }
        }
        for (volume_id, mount) in all {
            if self.run_rows.contains_key(&sandbox_id) {
                self.added_running.insert(mount.mount_id);
            }
            self.rows.mounts.push(MountRow {
                id: mount.mount_id,
                operation_id,
                sandbox_id,
                volume_id,
                path: mount.path.to_owned(),
                access: access(mount.read_only),
                subpath: mount.subpath.map(str::to_owned),
                mounted: false,
                mounted_by: None,
                failure: None,
                unmounted: false,
            });
        }
        Ok(Requested::Done)
    }

    /// The volume, if it is the organization's.
    fn owned(&self, org_id: OrgId, volume_id: VolumeId) -> Result<&VolumeRow, Refusal> {
        self.rows
            .volumes
            .get(&volume_id)
            .filter(|volume| volume.org_id == Some(org_id))
            .ok_or(Refusal::VolumeNotFound { volume_id })
    }

    /// Another writable attachment of the volume was made.
    fn written_before(&self, volume_id: VolumeId, id: VolumeAttachmentId) -> bool {
        self.rows.attachments.iter().any(|row| {
            row.volume_id == volume_id
                && row.access == Access::Write
                && row.id != id
                && !self.never_wrote.contains(&row.id)
        })
    }

    /// The attachment whose file a start goes on with: the latest writer of
    /// the volume before `id` under which a mount worked, when it and every
    /// writer after it are this sandbox's and every run since names `node_id`.
    fn restart_from(
        &self,
        sandbox_id: SandboxId,
        node_id: NodeId,
        volume_id: VolumeId,
        id: VolumeAttachmentId,
    ) -> Result<Option<VolumeAttachmentId>, Refusal> {
        let saved = self
            .rows
            .volumes
            .get(&volume_id)
            .is_some_and(|volume| volume.current_layer.is_some());
        // A later writer of another sandbox may have left newer data elsewhere.
        // The writer gone on with and every one passed over to reach it have to
        // be on this node, whatever the run rows say.
        let mut moved = false;
        let from = self
            .rows
            .attachments
            .iter()
            .rev()
            .filter(|row| {
                row.volume_id == volume_id
                    && row.access == Access::Write
                    && row.id != id
                    && !self.never_wrote.contains(&row.id)
            })
            .take_while(|row| row.sandbox_id == sandbox_id)
            .inspect(|row| moved |= row.node_id != node_id)
            .find(|row| self.worked_under(row.id));
        let Some(from) = from.filter(|_| !saved) else {
            return Ok(None);
        };
        let Some(runs) = self.run_rows.get(&sandbox_id) else {
            return Ok(None);
        };
        let opened = self.opened_at.get(&from.id).copied().unwrap_or_default();
        // The run that was open at the attach, and every later one.
        let since = runs.iter().rposition(|&(seq, _)| seq < opened).unwrap_or(0);
        if moved || runs.iter().skip(since).any(|&(_, node)| node != node_id) {
            return Err(Refusal::PinnedToAnotherNode { volume_id });
        }
        // A run that names no node may have run elsewhere.
        if self.unnamed_runs.get(&sandbox_id) > Some(&opened) {
            return Ok(None);
        }
        Ok(Some(from.id))
    }

    fn boot_view(
        &self,
        id: VolumeAttachmentId,
        repeat: bool,
        goes_on: Option<VolumeAttachmentId>,
    ) -> Option<BootAttachment> {
        let row = self.attachment(id)?;
        let volume = self.rows.volumes.get(&row.volume_id)?;
        let written = volume.current_layer.is_some() || self.written_before(row.volume_id, id);
        let write_start = goes_on.map_or_else(
            || {
                // Until a mount works, a repeat answers as the first call did.
                let ran = repeat && self.worked_under(id);
                WriteStart::of(row.access, ran, id, written)
            },
            |from| WriteStart::GoOn { from },
        );
        Some(BootAttachment {
            volume_id: row.volume_id,
            attachment_id: id,
            fencing_token: volume.fencing_token,
            slot: row.slot,
            disk_access: row.access,
            write_start,
            first_file: !written
                && !self.worked_under(id)
                && !matches!(write_start, WriteStart::GoOn { .. }),
            layers: volume
                .current_layer
                .map_or_else(Vec::new, |top| self.stack(top.as_uuid())),
            size_limit_mib: volume.limit_mib,
            owner: volume.owner,
            mounts: self.boot_mounts(row.sandbox_id, row.volume_id),
        })
    }

    /// Adds the row and raises the token.
    fn open_attachment(
        &mut self,
        id: VolumeAttachmentId,
        sandbox_id: SandboxId,
        volume_id: VolumeId,
        node_id: NodeId,
        access: Access,
        slot: i64,
    ) {
        let seq = self.next_seq();
        self.opened_at.insert(id, seq);
        self.rows.attachments.push(AttachmentRow {
            id,
            volume_id,
            sandbox_id,
            node_id,
            access,
            slot,
            created_at: OffsetDateTime::now_utc(),
            ended: false,
        });
        self.raise_token(volume_id);
    }

    fn ensure(
        &mut self,
        org_id: OrgId,
        sandbox_id: SandboxId,
        volume_id: VolumeId,
        vm_run_id: &str,
        booted_slots: u32,
    ) -> Result<BootAttachment, Refusal> {
        if vm_run_id.is_empty() {
            return Err(Refusal::EmptyVmRunId);
        }
        if self.gone_sandboxes.contains(&sandbox_id) {
            return Err(Refusal::SandboxGone { sandbox_id });
        }
        if self.failed_sandboxes.contains(&sandbox_id) {
            return Err(Refusal::SandboxFailed { sandbox_id });
        }
        let volume = self.owned(org_id, volume_id)?;
        let (deleting, has_data) = (volume.delete_requested, volume.current_layer.is_some());
        let gone = Refusal::VolumeNotFound { volume_id };
        let access = self
            .mounted_volumes(sandbox_id)
            .get(&volume_id)
            .copied()
            .ok_or(Refusal::NotRequested { volume_id })?;
        if self.taken_by_another(volume_id, sandbox_id) {
            return Err(Refusal::VolumeInUse { volume_id });
        }
        let held = self
            .open()
            .find(|row| row.sandbox_id == sandbox_id && row.volume_id == volume_id)
            .map(|row| (row.id, row.access));
        // Before the repeat below, which hands the attachment's token out again.
        if deleting {
            return Err(Refusal::Unavailable { volume_id });
        }
        if let Some((id, held_access)) = held {
            if id != self.vm_attachment_id(sandbox_id, volume_id, vm_run_id)
                || self.run_over(sandbox_id)
            {
                return Err(Refusal::UnsavedAttachmentOpen {
                    volume_id,
                    attachment_id: id,
                });
            }
            if held_access == Access::Read && access == Access::Write {
                return Err(Refusal::ReadOnly { volume_id });
            }
            return self.boot_view(id, true, None).ok_or(gone);
        }
        if has_data {
            return Err(Refusal::VolumeHasData { volume_id });
        }
        let unavailable = Refusal::Unavailable { volume_id };
        // A save under way does not know a volume that arrives now.
        if self.run_over(sandbox_id) {
            return Err(unavailable);
        }
        let node_id = self.run_node(sandbox_id).ok_or(unavailable)?;
        if self.draining.contains(&node_id) || self.pinned_away(volume_id, node_id) {
            return Err(unavailable);
        }
        if self.too_deep_to_start(volume_id) {
            return Err(Refusal::StackFull { volume_id });
        }
        let taken: BTreeSet<_> = self
            .open()
            .filter(|row| row.sandbox_id == sandbox_id)
            .map(|row| row.slot)
            .collect();
        let slot = (0..i64::from(booted_slots))
            .find(|slot| !taken.contains(slot))
            .filter(|_| taken.len() < MAX_SANDBOX_VOLUMES)
            .ok_or(Refusal::NoFreeSlot { volume_id })?;
        let id = self.vm_attachment_id(sandbox_id, volume_id, vm_run_id);
        self.open_attachment(id, sandbox_id, volume_id, node_id, access, slot);
        self.boot_view(id, false, None).ok_or(gone)
    }

    fn report_start(
        &mut self,
        sandbox_id: SandboxId,
        node_id: NodeId,
        vm_run_id: &str,
        of: StartOf,
        results: &[MountResult],
    ) -> Result<MountAnswer, Refusal> {
        if vm_run_id.is_empty() {
            return Err(Refusal::EmptyVmRunId);
        }
        // A mount of the start that the report leaves out, for any attachment
        // of `of_vm`. One still being added to the running VM is none.
        let of_start = |mount: &MountRow| mount.mounted || !self.added_running.contains(&mount.id);
        if results.is_empty()
            && self
                .live_mounts(sandbox_id)
                .any(|mount| of_start(mount) && !self.confirmed_running.contains(&mount.id))
        {
            return Err(Refusal::BadMountList);
        }
        let mut rows = Vec::new();
        let mut reported = BTreeSet::new();
        for result in results {
            if !reported.insert(result.mount_id) {
                return Err(Refusal::BadMountList);
            }
            let index = self
                .rows
                .mounts
                .iter()
                .position(|row| row.id == result.mount_id && row.sandbox_id == sandbox_id)
                .ok_or(Refusal::NoSuchMount)?;
            rows.push((index, *result));
        }
        if !rows.iter().all(|&(index, result)| {
            self.rows.mounts.get(index).is_some_and(|mount| {
                self.of_vm(sandbox_id, mount.volume_id, vm_run_id, result.attachment_id)
            })
        }) {
            return Err(Refusal::AttachmentConflict);
        }
        let failed = results.iter().any(|result| result.failure.is_some());
        let for_good = results
            .iter()
            .any(|result| result.failure == Some(MountFailure::MountFailed));
        let open = |&(index, result): &(usize, MountResult)| {
            let volume_id = self.rows.mounts.get(index).map(|row| row.volume_id);
            self.attachment(result.attachment_id).is_some_and(|row| {
                !row.ended && row.sandbox_id == sandbox_id && Some(row.volume_id) == volume_id
            })
        };
        let worked = |&(index, result): &(usize, MountResult)| {
            self.rows
                .mounts
                .get(index)
                .is_some_and(|row| row.mounted_by == Some(result.attachment_id))
        };
        let used: BTreeSet<VolumeId> = rows
            .iter()
            .filter_map(|&(index, _)| self.rows.mounts.get(index))
            .map(|row| row.volume_id)
            .chain(self.open_of(sandbox_id).iter().map(|row| row.volume_id))
            .filter(|&volume_id| {
                self.rows
                    .volumes
                    .get(&volume_id)
                    .is_some_and(|volume| volume.current_layer.is_some())
                    || self
                        .rows
                        .mounts
                        .iter()
                        .any(|row| row.volume_id == volume_id && row.mounted)
            })
            .collect();
        let told = |row: &(usize, MountResult)| match row.1.failure {
            Some(_) if !for_good => !open(row),
            Some(_) => self.rows.mounts.get(row.0).is_some_and(|m| m.unmounted) && !worked(row),
            None => failed || worked(row),
        };
        // A later run holds the volume: this report is an old one.
        let superseded = failed
            && !for_good
            && rows.iter().any(|&(index, _)| {
                let volume_id = self.rows.mounts.get(index).map(|row| row.volume_id);
                self.open()
                    .any(|row| row.sandbox_id == sandbox_id && Some(row.volume_id) == volume_id)
            });
        let ends = |row: &(usize, MountResult)| {
            open(row)
                && self
                    .rows
                    .mounts
                    .get(row.0)
                    .is_some_and(|mount| !used.contains(&mount.volume_id))
        };
        let of_vm = self.open_of_vm(sandbox_id, vm_run_id);
        // With `repeat`, a mount added and confirmed since the start is not
        // missed.
        let left_out = |repeat: bool| {
            self.live_mounts(sandbox_id).any(|mount| {
                !reported.contains(&mount.id)
                    && of_start(mount)
                    && !(repeat && self.confirmed_running.contains(&mount.id))
                    && of_vm.iter().any(|&id| {
                        self.attachment(id)
                            .is_some_and(|row| row.volume_id == mount.volume_id)
                    })
            })
        };
        if rows.iter().all(told)
            && (!failed || !rows.iter().any(ends))
            && !superseded
            && !left_out(true)
        {
            return Ok(MountAnswer::AlreadyDone);
        }
        self.placed_on(sandbox_id, node_id)?;
        if !rows.iter().all(open) {
            return Ok(MountAnswer::AttachmentEnded);
        }
        // Every mount of the start.
        if left_out(false) {
            return Err(Refusal::BadMountList);
        }
        if failed
            && self
                .live_mounts(sandbox_id)
                .any(|mount| mount.mounted_by.is_some_and(|id| of_vm.contains(&id)))
        {
            return Err(Refusal::MountAlreadyWorked);
        }
        for &(index, result) in &rows {
            let row = self.rows.mounts.get(index).ok_or(Refusal::NoSuchMount)?;
            if result.failure.is_none() && row.unmounted {
                return Err(Refusal::MountConflict);
            }
        }
        if !failed {
            for &(index, result) in &rows {
                if let Some(row) = self.rows.mounts.get_mut(index) {
                    row.mounted = true;
                    row.mounted_by = Some(result.attachment_id);
                }
            }
            return Ok(MountAnswer::Done);
        }
        for (_, result) in &rows {
            if result.failure == Some(MountFailure::AttachOutcomeUnknown) {
                self.outcome_unknown.insert(result.attachment_id);
            }
        }
        // A used volume may hold writes made before this report.
        for id in of_vm {
            if self
                .attachment(id)
                .is_some_and(|row| !used.contains(&row.volume_id) && !self.may_hold_unknown(row))
            {
                self.end(id);
            }
        }
        // A wake, and a sandbox whose mount ever worked, keep their mounts.
        let ran = self
            .rows
            .mounts
            .iter()
            .any(|row| row.sandbox_id == sandbox_id && row.mounted);
        if !for_good || of == StartOf::Wake || ran {
            return Ok(MountAnswer::Done);
        }
        for &(index, result) in &rows {
            if let Some(row) = self.rows.mounts.get_mut(index)
                && !row.mounted
            {
                row.failure = result.failure;
            }
        }
        for row in &mut self.rows.mounts {
            if row.sandbox_id == sandbox_id {
                row.unmounted = true;
            }
        }
        Ok(MountAnswer::FailedForGood)
    }

    fn start(&mut self, start: StartAttach<'_>) -> Result<Vec<BootAttachment>, Refusal> {
        let StartAttach {
            org_id,
            sandbox_id,
            node_id,
            vm_run_id,
            booted_slots,
            keep,
            resume,
        } = start;
        if vm_run_id.is_empty() {
            return Err(Refusal::EmptyVmRunId);
        }
        if self.gone_sandboxes.contains(&sandbox_id) {
            return Err(Refusal::SandboxGone { sandbox_id });
        }
        if self.failed_sandboxes.contains(&sandbox_id) {
            return Err(Refusal::SandboxFailed { sandbox_id });
        }
        self.open_run_on(sandbox_id, node_id)?;
        if self.rows.attachments.iter().any(|row| {
            row.sandbox_id == sandbox_id
                && row.ended
                && self.of_vm(sandbox_id, row.volume_id, vm_run_id, row.id)
        }) {
            return Err(Refusal::RunEnded);
        }
        let volumes = self.mounted_volumes(sandbox_id);
        if let Some(&(volume_id, _)) = keep.iter().find(|(id, _)| !volumes.contains_key(id)) {
            return Err(Refusal::NotRequested { volume_id });
        }
        if let Some(&volume_id) = volumes.keys().find(|id| self.pinned_away(**id, node_id)) {
            return Err(Refusal::PinnedToAnotherNode { volume_id });
        }
        let mut wanted: BTreeMap<_, _> = keep.iter().copied().collect();
        if let Some(artifact) = resume {
            for (volume_id, slot) in self.saved_slots(sandbox_id, artifact, &volumes)? {
                if wanted
                    .insert(volume_id, slot)
                    .is_some_and(|kept| kept != slot)
                {
                    return Err(Refusal::AttachmentConflict);
                }
            }
        }
        // Also a disk whose mount has ended: nothing of an old run may be open.
        if let Some(row) = self
            .open_of(sandbox_id)
            .into_iter()
            .find(|row| !self.of_vm(sandbox_id, row.volume_id, vm_run_id, row.attachment_id))
        {
            return Err(Refusal::UnsavedAttachmentOpen {
                volume_id: row.volume_id,
                attachment_id: row.attachment_id,
            });
        }
        let mut taken = BTreeSet::new();
        for (&volume_id, &slot) in &wanted {
            if slot < 0 || slot >= i64::from(booted_slots) || !taken.insert(slot) {
                return Err(Refusal::NoFreeSlot { volume_id });
            }
        }
        let held: BTreeMap<_, _> = self
            .open()
            .filter(|row| row.sandbox_id == sandbox_id)
            .map(|row| (row.volume_id, row.clone()))
            .collect();
        // A kept slot that another volume of this run holds is not free.
        if let Some((&volume_id, _)) = wanted.iter().find(|&(volume_id, slot)| {
            held.values()
                .any(|row| row.slot == *slot && row.volume_id != *volume_id)
        }) {
            return Err(Refusal::NoFreeSlot { volume_id });
        }
        taken.extend(held.values().map(|row| row.slot));
        let closed = || {
            let mounts = self.rows.mounts.iter();
            mounts.filter(|mount| mount.sandbox_id == sandbox_id)
        };
        if volumes.is_empty()
            && closed().next().is_some()
            && (self.creating_sandboxes.contains(&sandbox_id)
                || closed().any(|m| m.mounted || !self.added_running.contains(&m.id)))
        {
            return Err(Refusal::MountsClosed { sandbox_id });
        }
        let mut ids = Vec::new();
        let mut repeats = BTreeSet::new();
        let mut goes_on = BTreeMap::new();
        for (&volume_id, &access) in &volumes {
            let unavailable = Refusal::Unavailable { volume_id };
            let deleting = self.owned(org_id, volume_id)?.delete_requested;
            let kept = wanted.get(&volume_id).copied();
            if deleting {
                return Err(unavailable);
            }
            if let Some(row) = held.get(&volume_id) {
                if row.id != self.vm_attachment_id(sandbox_id, volume_id, vm_run_id) {
                    return Err(Refusal::UnsavedAttachmentOpen {
                        volume_id,
                        attachment_id: row.id,
                    });
                }
                if row.access == Access::Read && access == Access::Write {
                    return Err(Refusal::ReadOnly { volume_id });
                }
                if kept.is_some_and(|slot| slot != row.slot) || row.slot >= i64::from(booted_slots)
                {
                    return Err(Refusal::AttachmentConflict);
                }
                ids.push(row.id);
                repeats.insert(row.id);
                if row.access == Access::Write
                    && !self.worked_under(row.id)
                    && let Some(from) = self.restart_from(sandbox_id, node_id, volume_id, row.id)?
                {
                    goes_on.insert(row.id, from);
                }
                continue;
            }
            if self.taken_by_another(volume_id, sandbox_id) {
                return Err(Refusal::VolumeInUse { volume_id });
            }
            if self.draining.contains(&node_id) {
                return Err(unavailable);
            }
            if self.too_deep_to_start(volume_id) {
                return Err(Refusal::StackFull { volume_id });
            }
            let slot = match kept {
                Some(slot) => slot,
                None => (0..i64::from(booted_slots))
                    .find(|slot| !taken.contains(slot))
                    .ok_or(Refusal::NoFreeSlot { volume_id })?,
            };
            taken.insert(slot);
            if self
                .open()
                .filter(|row| row.sandbox_id == sandbox_id)
                .count()
                >= MAX_SANDBOX_VOLUMES
            {
                return Err(Refusal::NoFreeSlot { volume_id });
            }
            let id = self.vm_attachment_id(sandbox_id, volume_id, vm_run_id);
            if access == Access::Write
                && let Some(from) = self.restart_from(sandbox_id, node_id, volume_id, id)?
            {
                goes_on.insert(id, from);
            }
            self.open_attachment(id, sandbox_id, volume_id, node_id, access, slot);
            ids.push(id);
        }
        Ok(ids
            .into_iter()
            .filter_map(|id| self.boot_view(id, repeats.contains(&id), goes_on.get(&id).copied()))
            .collect())
    }

    /// The mount that a node's answer is about, if its attachment is open.
    fn answered(
        &self,
        mount_id: SandboxMountId,
        attachment_id: VolumeAttachmentId,
    ) -> Result<Option<usize>, Refusal> {
        let index = self
            .rows
            .mounts
            .iter()
            .position(|row| row.id == mount_id)
            .ok_or(Refusal::NoSuchMount)?;
        let attachment = self.attachment(attachment_id).ok_or(Refusal::NoSuchMount)?;
        let fits = self.rows.mounts.get(index).is_some_and(|mount| {
            mount.volume_id == attachment.volume_id && mount.sandbox_id == attachment.sandbox_id
        });
        if !fits {
            return Err(Refusal::NoSuchMount);
        }
        Ok((!attachment.ended).then_some(index))
    }

    /// Why the merged layer cannot replace its run under the top `top`. The
    /// same rules serve the check before a seal and the save.
    fn merged_refusal(
        &self,
        volume_id: VolumeId,
        top: Option<Uuid>,
        merged: &MergedLayer,
    ) -> Option<MergedUnusable> {
        use MergedUnusable as No;
        if top != Some(merged.run_top) {
            return Some(No::RunNotAtTop);
        }
        let stack = self.stack(merged.run_top);
        // How many layers stay under the merged one.
        let below = match merged.parent_id {
            None => 0,
            Some(parent) if self.row(parent).is_none() => return Some(No::ParentNotRecorded),
            Some(parent) => match stack.iter().position(|layer| layer.id == parent) {
                Some(index) if parent != merged.run_top => index + 1,
                _ => return Some(No::ParentNotBelowRun),
            },
        };
        let ours = volume_id.as_uuid();
        let run = stack.get(below..).unwrap_or_default();
        if run.iter().any(|layer| layer.volume_id != ours) {
            return Some(No::SourceLayers);
        }
        if stack.iter().any(|layer| self.deleting(layer.id)) {
            return Some(No::MarkedForDelete);
        }
        if stack
            .iter()
            .any(|layer| layer.backup_completed_at.is_none())
        {
            return Some(No::RunNotStored);
        }
        let Some(row) = self.row(merged.layer.id) else {
            return Some(No::NotRegistered);
        };
        if row.layer.volume_id != ours {
            Some(No::OtherVolume)
        } else if !same_file(&row.layer, &merged.layer)
            || row.layer.storage != merged.layer.storage
            || row.layer.parent_id != merged.parent_id
        {
            Some(No::OtherContent)
        } else if self.deleting(merged.layer.id) {
            Some(No::MarkedForDelete)
        } else {
            None
        }
    }

    /// Whether the row of `new` sits where a save on `built_on`, with a merged
    /// layer or without one, would have put it.
    fn sits_on(&self, new: Uuid, built_on: Option<Uuid>) -> bool {
        let Some(parent) = self.row(new).map(|row| row.layer.parent_id) else {
            return false;
        };
        if parent == built_on {
            return true;
        }
        // A merged layer is not in the run's stack, and what it sits on is
        // below the run's top.
        let (Some(parent), Some(top)) = (parent, built_on) else {
            return false;
        };
        let run: Vec<_> = self.stack(top).iter().map(|layer| layer.id).collect();
        !run.contains(&parent)
            && self.row(parent).is_some_and(|row| {
                row.layer
                    .parent_id
                    .is_none_or(|under| under != top && run.contains(&under))
            })
    }

    fn run_over(&self, sandbox_id: SandboxId) -> bool {
        self.going_down_sandboxes.contains(&sandbox_id)
            || self.idle_sandboxes.contains(&sandbox_id)
            || !self.runs.contains_key(&sandbox_id)
    }

    fn placed_on(&self, sandbox_id: SandboxId, node_id: NodeId) -> Result<(), Refusal> {
        match self.runs.get(&sandbox_id).copied() {
            Some(Some(node)) if node == node_id => Ok(()),
            Some(None) => Err(Refusal::NotPlacedYet { sandbox_id }),
            _ => Err(Refusal::NotOnSandboxNode {
                sandbox_id,
                node_id,
            }),
        }
    }

    /// [`Self::placed_on`] for a new claim: a removed sandbox, or one with no
    /// open run, keeps its placement and still gets none.
    fn open_run_on(&self, sandbox_id: SandboxId, node_id: NodeId) -> Result<(), Refusal> {
        if self.gone_sandboxes.contains(&sandbox_id) {
            return Err(Refusal::SandboxGone { sandbox_id });
        }
        if self.idle_sandboxes.contains(&sandbox_id) {
            return Err(Refusal::NotOnSandboxNode {
                sandbox_id,
                node_id,
            });
        }
        self.placed_on(sandbox_id, node_id)
    }

    fn run_node(&self, sandbox_id: SandboxId) -> Option<NodeId> {
        self.runs.get(&sandbox_id).copied().flatten()
    }

    /// The id of this VM's open attachment, or of the next one it gets: an
    /// ended id is not opened again.
    /// Whether `id` is an attachment id of this VM for this volume. A VM gets
    /// a further one only after the one before has its row.
    fn of_vm(
        &self,
        sandbox_id: SandboxId,
        volume_id: VolumeId,
        vm_run_id: &str,
        id: VolumeAttachmentId,
    ) -> bool {
        let had = self
            .rows
            .attachments
            .iter()
            .filter(|row| row.sandbox_id == sandbox_id && row.volume_id == volume_id)
            .count();
        (0..)
            .take(had)
            .any(|n| attachment_id(sandbox_id, volume_id, vm_run_id, n) == id)
    }

    fn vm_attachment_id(
        &self,
        sandbox_id: SandboxId,
        volume_id: VolumeId,
        vm_run_id: &str,
    ) -> VolumeAttachmentId {
        let mut n = 0;
        loop {
            let id = attachment_id(sandbox_id, volume_id, vm_run_id, n);
            if !self.attachment(id).is_some_and(|row| row.ended) {
                return id;
            }
            n += 1;
        }
    }

    /// The slot of each volume of the saved state that a start resumes from.
    fn saved_slots(
        &self,
        sandbox_id: SandboxId,
        artifact: LocalArtifactId,
        volumes: &BTreeMap<VolumeId, Access>,
    ) -> Result<Vec<(VolumeId, i64)>, Refusal> {
        let rows: Vec<_> = self
            .rows
            .saved_states
            .iter()
            .filter(|row| row.sandbox_id == sandbox_id && row.local_artifact_id == artifact)
            .collect();
        if rows.is_empty()
            && let Some(&volume_id) = volumes.keys().next()
        {
            return Err(Refusal::SavedStateEnded { volume_id });
        }
        let saved: BTreeSet<_> = rows.iter().map(|row| row.volume_id).collect();
        saved
            .into_iter()
            .map(|volume_id| {
                if !volumes.contains_key(&volume_id) {
                    return Err(Refusal::SavedMismatch { volume_id });
                }
                let row = rows
                    .iter()
                    .find(|row| row.volume_id == volume_id && !row.deleted)
                    .ok_or(Refusal::SavedStateEnded { volume_id })?;
                if self.volume(volume_id)?.current_layer != Some(row.layer_id) {
                    return Err(Refusal::SavedMismatch { volume_id });
                }
                Ok((volume_id, row.slot))
            })
            .collect()
    }

    #[expect(clippy::too_many_arguments, reason = "the arguments of save_layer")]
    fn save(
        &mut self,
        node_id: NodeId,
        vm_run_id: &str,
        claim: &WriteClaim,
        built_on: Option<LayerId>,
        new: &NewLayer,
        bucket: Option<&LayerBucket>,
        merged: Option<&MergedLayer>,
    ) -> Result<SaveLayer, Refusal> {
        if vm_run_id.is_empty() {
            return Err(Refusal::EmptyVmRunId);
        }
        well_formed(new)?;
        if let Some(merged) = merged {
            well_formed(&merged.layer)?;
        }
        let volume_id = claim.volume_id;
        let built_on_id = built_on.map(LayerId::as_uuid);
        let parent = merged.map_or(built_on_id, |merged| Some(merged.layer.id));
        if let Some(row) = self.row(new.id) {
            let same_merged = merged.is_none_or(|merged| {
                self.row(merged.layer.id).is_some_and(|row| {
                    same_file(&row.layer, &merged.layer)
                        && row.layer.storage == merged.layer.storage
                        && row.layer.parent_id == merged.parent_id
                })
            });
            let LayerStorage::S3 { object_key, .. } = &row.layer.storage;
            let same = same_file(&row.layer, new)
                && new.names_no_other_object(Some(object_key))
                && row.layer.volume_id == volume_id.as_uuid()
                && row.layer.parent_id == parent
                && same_merged;
            if !same {
                return Err(Refusal::LayerConflict {
                    layer_id: layer_id(new.id),
                });
            }
            // Before any answer for a repeat: a caller ends the attachment on
            // it, which only the run that made the attachment may cause.
            let claimed = self
                .attachment(claim.attachment_id)
                .filter(|row| row.volume_id == volume_id);
            if claimed.is_some_and(|row| {
                !self.of_vm(row.sandbox_id, volume_id, vm_run_id, claim.attachment_id)
            }) {
                return Err(Refusal::VmRunMismatch {
                    attachment_id: claim.attachment_id,
                });
            }
            // The node may drop its file on a yes, and this one may be the
            // only copy of a layer that was given up.
            if row.layer.delete_requested_at.is_some() && row.layer.backup_completed_at.is_none() {
                return Err(Refusal::LayerBeingDeleted {
                    layer_id: layer_id(new.id),
                });
            }
            // A marked layer never becomes current: the sweep may take it.
            if row.was_current || row.layer.delete_requested_at.is_some() {
                return Ok(SaveLayer::AlreadyDone);
            }
        }
        let Some(attachment) = self
            .attachment(claim.attachment_id)
            .filter(|row| !row.ended && row.volume_id == volume_id)
        else {
            return Ok(SaveLayer::AttachmentEnded);
        };
        let (sandbox_id, access) = (attachment.sandbox_id, attachment.access);
        if !self.of_vm(sandbox_id, volume_id, vm_run_id, claim.attachment_id) {
            return Err(Refusal::VmRunMismatch {
                attachment_id: claim.attachment_id,
            });
        }
        // The run id stands in for the node where no run names it.
        if !matches!(self.runs.get(&sandbox_id), None | Some(None)) {
            self.placed_on(sandbox_id, node_id)?;
        }
        let volume = self.volume(volume_id)?;
        if volume.fencing_token != claim.fencing_token {
            return Ok(SaveLayer::StaleToken);
        }
        if access == Access::Read {
            return Err(Refusal::ReadOnly { volume_id });
        }
        if built_on_id.is_some_and(|id| self.row(id).is_none()) {
            return Ok(SaveLayer::ParentNotRecorded);
        }
        if volume.current_layer != built_on {
            return Ok(SaveLayer::WrongBaseLayer);
        }
        if self.mount_running(sandbox_id) {
            return Ok(SaveLayer::MountRunning);
        }
        if let Some(merged) = merged {
            if let Some(why) = self.merged_refusal(volume_id, built_on_id, merged) {
                return Ok(SaveLayer::MergedUnusable(why));
            }
            let stored = self
                .row(merged.layer.id)
                .is_some_and(|row| row.layer.backup_completed_at.is_some());
            if !stored {
                return Ok(SaveLayer::MergedUnusable(MergedUnusable::RunNotStored));
            }
        }
        if self.row(new.id).is_none() {
            Self::made_by(node_id, new)?;
            let new = &self.placed_in(bucket, volume_id, new)?;
            if let Some(refusal) = self.parent_refusal(volume_id, parent) {
                return Err(refusal);
            }
            self.add_layer(volume_id, parent, new);
        }
        self.make_current(volume_id, new.id);
        Ok(SaveLayer::Done)
    }

    fn check_seal(
        &mut self,
        sandbox_id: SandboxId,
        node_id: NodeId,
        kind: SealKind,
        volumes: &[SealVolume<'_>],
    ) -> Result<SealCheck, Refusal> {
        for seal in volumes {
            let volume_id = seal.claim.volume_id;
            let Some(access) = self
                .attachment(seal.claim.attachment_id)
                .filter(|row| {
                    !row.ended && row.volume_id == volume_id && row.sandbox_id == sandbox_id
                })
                .map(|row| row.access)
            else {
                return Ok(SealCheck::AttachmentEnded { volume_id });
            };
            self.placed_on(sandbox_id, node_id)?;
            let volume = self.volume(volume_id)?;
            if volume.fencing_token != seal.claim.fencing_token {
                return Ok(SealCheck::StaleToken { volume_id });
            }
            if access == Access::Read {
                return Err(Refusal::ReadOnly { volume_id });
            }
            if self.volume_mount_running(sandbox_id, volume_id) {
                let why = NotYet::MountRunning;
                return Ok(SealCheck::NotYet { volume_id, why });
            }
            let volume = self.volume(volume_id)?;
            if volume.current_layer != seal.built_on {
                let why = NotYet::BuiltOnNotCurrent;
                return Ok(SealCheck::NotYet { volume_id, why });
            }
            let top = seal.built_on.map(LayerId::as_uuid);
            let mut under = top.map_or(0, |top| self.stack(top).len());
            if let Some(merged) = seal.merged {
                match self.merged_refusal(volume_id, top, merged) {
                    Some(MergedUnusable::RunNotStored) => {
                        let why = NotYet::RunNotStored;
                        return Ok(SealCheck::NotYet { volume_id, why });
                    }
                    Some(why) => return Ok(SealCheck::MergedUnusable { volume_id, why }),
                    None => {}
                }
                under = merged.parent_id.map_or(0, |id| self.stack(id).len()) + 1;
            }
            if under >= kind.stack_limit() {
                return Ok(SealCheck::StackFull { volume_id });
            }
        }
        for merged in volumes.iter().filter_map(|seal| seal.merged) {
            if let Some(row) = self.row_mut(merged.layer.id) {
                row.layer
                    .backup_completed_at
                    .get_or_insert_with(OffsetDateTime::now_utc);
            }
        }
        Ok(SealCheck::Proceed)
    }

    fn clear(
        &mut self,
        volume_id: VolumeId,
        fencing_token: FencingToken,
        merged: Uuid,
        attachment_id: VolumeAttachmentId,
        object_key: &str,
    ) -> ClearMerged {
        use ClearRefusal as No;
        let Some(row) = self.row(merged) else {
            return ClearMerged::Refused(No::NotRegistered);
        };
        if row.layer.volume_id != volume_id.as_uuid() {
            return ClearMerged::Refused(No::OtherVolume);
        }
        let LayerStorage::S3 {
            object_key: key, ..
        } = &row.layer.storage;
        if key != object_key {
            return ClearMerged::Refused(No::OtherObjectKey);
        }
        if row.layer.delete_requested_at.is_some() {
            return ClearMerged::Cleared;
        }
        let open = self
            .attachment(attachment_id)
            .is_some_and(|row| !row.ended && row.volume_id == volume_id);
        let current = self.rows.volumes.get(&volume_id);
        if open && current.is_some_and(|volume| volume.fencing_token != fencing_token) {
            return ClearMerged::Refused(No::StaleToken);
        }
        if self.release(merged) == Release::MarkedForDelete {
            ClearMerged::Cleared
        } else {
            ClearMerged::StillHeld
        }
    }

    /// The volume's current layer is already this file.
    fn recorded_current(&self, volume_id: VolumeId, new: &NewLayer) -> bool {
        self.rows
            .volumes
            .get(&volume_id)
            .is_some_and(|volume| volume.current_layer == Some(layer_id(new.id)))
            && self
                .row(new.id)
                .is_some_and(|row| same_file(&row.layer, new))
    }

    /// The first new layer that has a row with another file or parent.
    fn other_content(&self, volumes: &[SavedVolume]) -> Option<LayerId> {
        volumes.iter().find_map(|saved| {
            let new = saved.new_layer.as_ref()?;
            let row = self.row(new.id)?;
            let same = same_file(&row.layer, new)
                && row.layer.volume_id == saved.volume_id.as_uuid()
                && self.sits_on(new.id, saved.built_on.map(LayerId::as_uuid));
            (!same).then(|| layer_id(new.id))
        })
    }

    /// Every open attachment that the report names is of the VM run. Asked
    /// before a repeat is answered.
    fn named_are_of_run(
        &self,
        sandbox_id: SandboxId,
        vm_run_id: &str,
        volumes: &[SavedVolume],
    ) -> Result<(), Refusal> {
        if vm_run_id.is_empty() {
            return Err(Refusal::EmptyVmRunId);
        }
        for saved in volumes {
            let id = saved.attachment_id;
            let open = self.attachment(id).filter(|row| !row.ended);
            if let Some(row) = open
                && !self.of_vm(sandbox_id, row.volume_id, vm_run_id, id)
            {
                return Err(Refusal::NotOfRun { attachment_id: id });
            }
        }
        Ok(())
    }

    fn record(
        &mut self,
        sandbox_id: SandboxId,
        node_id: NodeId,
        local_artifact_id: LocalArtifactId,
        origin: SavedOrigin,
        volumes: &[SavedVolume],
        bucket: Option<&LayerBucket>,
    ) -> Result<SaveOutcome, Refusal> {
        for new in volumes.iter().filter_map(|saved| saved.new_layer.as_ref()) {
            well_formed(new)?;
        }
        let mut new_ids = BTreeSet::new();
        for new in volumes.iter().filter_map(|saved| saved.new_layer.as_ref()) {
            if !new_ids.insert(new.id) {
                return Err(Refusal::LayerConflict {
                    layer_id: layer_id(new.id),
                });
            }
        }
        let target = |saved: &SavedVolume| {
            saved
                .new_layer
                .as_ref()
                .map(|new| layer_id(new.id))
                .or(saved.built_on)
        };
        let rows: Vec<_> = self
            .rows
            .saved_states
            .iter()
            .filter(|row| row.local_artifact_id == local_artifact_id)
            .collect();
        if !rows.is_empty() {
            if rows.iter().any(|row| row.deleted) {
                return Ok(SaveOutcome::SavedStateEnded);
            }
            let named: BTreeSet<_> = volumes.iter().map(|saved| saved.volume_id).collect();
            let same = named.len() == volumes.len()
                && rows.len() == volumes.len()
                && volumes.iter().all(|saved| {
                    rows.iter().any(|row| {
                        row.sandbox_id == sandbox_id
                            && row.origin == origin
                            && row.volume_id == saved.volume_id
                            && Some(row.layer_id) == target(saved)
                    })
                });
            if let Some(layer_id) = self.other_content(volumes) {
                return Err(Refusal::LayerConflict { layer_id });
            }
            return Ok(if same {
                SaveOutcome::AlreadyDone
            } else {
                SaveOutcome::VolumeSetMismatch
            });
        }
        self.placed_on(sandbox_id, node_id)?;
        if self.mount_running(sandbox_id) {
            return Ok(SaveOutcome::MountRunning);
        }
        if let Some(layer_id) = self.other_content(volumes) {
            return Err(Refusal::LayerConflict { layer_id });
        }
        // A new layer that has its row is in already: what is refused then is
        // the state, not the layer.
        let has_row = |state: &Self, saved: &SavedVolume| {
            saved
                .new_layer
                .as_ref()
                .is_some_and(|new| state.row(new.id).is_some())
        };
        // Before any answer that says a layer is in: one that was given up,
        // with no stored file, is not.
        for new in volumes.iter().filter_map(|saved| saved.new_layer.as_ref()) {
            if self.row(new.id).is_some_and(|row| {
                row.layer.delete_requested_at.is_some() && row.layer.backup_completed_at.is_none()
            }) {
                return Err(Refusal::LayerBeingDeleted {
                    layer_id: layer_id(new.id),
                });
            }
        }
        let mut slots = Vec::new();
        for saved in volumes {
            let volume_id = saved.volume_id;
            let Some(row) = self.attachment(saved.attachment_id).filter(|row| {
                !row.ended && row.volume_id == volume_id && row.sandbox_id == sandbox_id
            }) else {
                return Ok(if has_row(self, saved) {
                    let why = StateRefused::AttachmentEnded;
                    SaveOutcome::StateRefused { volume_id, why }
                } else {
                    SaveOutcome::AttachmentEnded { volume_id }
                });
            };
            slots.push((row.slot, row.access));
        }
        let named: BTreeSet<_> = volumes.iter().map(|saved| saved.attachment_id).collect();
        let open: BTreeSet<_> = self
            .open_of(sandbox_id)
            .iter()
            .map(|row| row.attachment_id)
            .collect();
        if named.len() != volumes.len() || named != open {
            return Ok(SaveOutcome::VolumeSetMismatch);
        }
        for (saved, (_, access)) in volumes.iter().zip(&slots) {
            let volume_id = saved.volume_id;
            let volume = self.volume(volume_id)?;
            if volume.fencing_token != saved.fencing_token {
                return Ok(if has_row(self, saved) {
                    let why = StateRefused::StaleToken;
                    SaveOutcome::StateRefused { volume_id, why }
                } else {
                    SaveOutcome::StaleToken { volume_id }
                });
            }
            if saved
                .built_on
                .is_some_and(|id| self.row(id.as_uuid()).is_none())
            {
                return Ok(SaveOutcome::ParentNotRecorded { volume_id });
            }
            let recorded = saved
                .new_layer
                .as_ref()
                .is_some_and(|new| self.recorded_current(volume_id, new));
            if !recorded && has_row(self, saved) {
                let why = StateRefused::NotCurrent;
                return Ok(SaveOutcome::StateRefused { volume_id, why });
            }
            if (!recorded && volume.current_layer != saved.built_on) || target(saved).is_none() {
                return Ok(SaveOutcome::WrongBuiltOnLayer { volume_id });
            }
            if saved.new_layer.is_some() && !recorded {
                if *access == Access::Read {
                    return Err(Refusal::ReadOnly { volume_id });
                }
                let parent = saved.built_on.map(LayerId::as_uuid);
                if let Some(refusal) = self.parent_refusal(volume_id, parent) {
                    return Err(refusal);
                }
            }
        }
        for (saved, (slot, _)) in volumes.iter().zip(slots) {
            let volume_id = saved.volume_id;
            if let Some(new) = &saved.new_layer
                && !self.recorded_current(volume_id, new)
            {
                if !has_row(self, saved) {
                    Self::made_by(node_id, new)?;
                }
                let new = self.placed_in(bucket, volume_id, new)?;
                self.add_layer(volume_id, saved.built_on.map(LayerId::as_uuid), &new);
                self.make_current(volume_id, new.id);
            }
            let Some(layer_id) = target(saved) else {
                return Ok(SaveOutcome::WrongBuiltOnLayer { volume_id });
            };
            self.rows.saved_states.push(SavedStateRow {
                id: SnapshotId::new(),
                volume_id,
                layer_id,
                origin,
                sandbox_id,
                local_artifact_id,
                slot,
                deleted: false,
            });
        }
        if origin == SavedOrigin::Suspend {
            // The writer ends first, so that the replaced state's layers are
            // held by nothing when they are released.
            self.end_sandbox(sandbox_id);
            self.end_saved(|row| {
                row.sandbox_id == sandbox_id
                    && row.origin == SavedOrigin::Suspend
                    && row.local_artifact_id != local_artifact_id
            });
        }
        Ok(SaveOutcome::Done)
    }

    fn give_up(
        &mut self,
        node_id: NodeId,
        lost: LayerId,
        locked: &LostLayerUsers,
    ) -> Result<LostLayerOutcome, Refusal> {
        let not_theirs = Refusal::NotThisNodesLayer { layer_id: lost };
        let layer = self.row(lost.as_uuid()).ok_or(not_theirs)?.layer.clone();
        if layer.source_node_id != node_id.as_uuid() {
            return Err(not_theirs);
        }
        if layer.backup_completed_at.is_some() {
            return Ok(LostLayerOutcome::Stored);
        }
        if layer.delete_requested_at.is_some() {
            return Ok(LostLayerOutcome::AlreadyDone);
        }
        if self.users(layer.id) != *locked {
            return Ok(LostLayerOutcome::UsersChanged);
        }
        let gone = self.and_above(layer.id);
        let volumes: Vec<_> = self
            .rows
            .volumes
            .iter()
            .filter_map(|(id, volume)| {
                let current = volume.current_layer.filter(|_| !volume.delete_requested)?;
                gone.contains(&current.as_uuid()).then_some((*id, current))
            })
            .collect();
        if self
            .open()
            .any(|row| volumes.iter().any(|(id, _)| *id == row.volume_id))
        {
            return Ok(LostLayerOutcome::StillAttached);
        }
        if gone.iter().any(|id| self.held(*id)) {
            return Ok(LostLayerOutcome::StillAttached);
        }
        let mut ended_snapshots = Vec::new();
        for row in &mut self.rows.saved_states {
            if !row.deleted && gone.contains(&row.layer_id.as_uuid()) {
                row.deleted = true;
                ended_snapshots.push(row.id);
            }
        }
        let to = layer.parent_id.map(layer_id);
        let mut moved_back = Vec::new();
        for (volume_id, from) in volumes {
            self.set_current(volume_id, to);
            let sandbox_id = self
                .rows
                .attachments
                .iter()
                .rev()
                .find(|row| row.volume_id == volume_id)
                .map(|row| row.sandbox_id)
                .filter(|id| !self.gone_sandboxes.contains(id));
            moved_back.push(MovedBack {
                volume_id,
                sandbox_id,
                from,
                to,
                fencing_token: self.raise_token(volume_id),
            });
        }
        let now = OffsetDateTime::now_utc();
        for row in &mut self.rows.layers {
            if gone.contains(&row.layer.id) && row.layer.delete_requested_at.is_none() {
                row.layer.delete_requested_at = Some(now);
            }
        }
        Ok(LostLayerOutcome::Done {
            ended_snapshots,
            moved_back,
        })
    }

    fn types(
        &self,
        ids: impl IntoIterator<Item = VolumeId>,
    ) -> Result<Vec<(VolumeId, String)>, Refusal> {
        ids.into_iter()
            .map(|id| {
                let volume = self.rows.volumes.get(&id).ok_or(unavailable(id))?;
                Ok((id, volume.volume_type.clone()))
            })
            .collect()
    }
}

impl MemTx {
    /// Runs one step on a copy of the rows, and keeps the copy only if the
    /// step succeeds and `wrote` says that it changed something.
    fn step<T>(
        &mut self,
        name: &'static str,
        wrote: impl FnOnce(&T) -> bool,
        run: impl FnOnce(&mut State) -> Result<T, Refusal>,
    ) -> Result<T, StepError> {
        let mut next = self.work.clone();
        let out = run(&mut next)?;
        if wrote(&out) {
            self.work = next;
            self.wrote.push(name);
        }
        Ok(out)
    }
}

impl VolumeSteps for MemTx {
    fn postgres(&mut self) -> Option<&mut Tx<'static>> {
        None
    }

    async fn attach_for_new_vm(
        &mut self,
        sandbox_id: SandboxId,
        node_id: NodeId,
        vm_run_id: &str,
        slots: u32,
        new: &[VolumeId],
        saved: &[SavedState],
    ) -> Result<Attach, StepError> {
        self.step(
            "attach_for_new_vm",
            |out| matches!(out, Attach::Done(_)),
            |state| state.attach(sandbox_id, node_id, vm_run_id, slots, new, saved),
        )
    }

    async fn request_mounts(&mut self, request: &MountRequest<'_>) -> Result<Requested, StepError> {
        self.step(
            "request_mounts",
            |out| *out == Requested::Done,
            |state| state.request(request),
        )
    }

    async fn ensure_attachment(
        &mut self,
        org_id: OrgId,
        sandbox_id: SandboxId,
        volume_id: VolumeId,
        vm_run_id: &str,
        booted_slots: u32,
    ) -> Result<BootAttachment, StepError> {
        // A repeat leaves the rows as they are, so writing them back is harmless.
        self.step(
            "ensure_attachment",
            |_| true,
            |state| state.ensure(org_id, sandbox_id, volume_id, vm_run_id, booted_slots),
        )
    }

    async fn attach_for_start(
        &mut self,
        start: StartAttach<'_>,
    ) -> Result<Vec<BootAttachment>, StepError> {
        self.step(
            "attach_for_start",
            |attached: &Vec<BootAttachment>| !attached.is_empty(),
            |state| state.start(start),
        )
    }

    async fn report_start_mounts(
        &mut self,
        sandbox_id: SandboxId,
        node_id: NodeId,
        vm_run_id: &str,
        of: StartOf,
        results: &[MountResult],
    ) -> Result<MountAnswer, StepError> {
        self.step(
            "report_start_mounts",
            |out| matches!(out, MountAnswer::Done | MountAnswer::FailedForGood),
            |state| state.report_start(sandbox_id, node_id, vm_run_id, of, results),
        )
    }

    async fn confirm_mounted(
        &mut self,
        mount_id: SandboxMountId,
        attachment_id: VolumeAttachmentId,
    ) -> Result<MountAnswer, StepError> {
        self.step(
            "confirm_mounted",
            |out| *out == MountAnswer::Done,
            |state| {
                let Some(index) = state.answered(mount_id, attachment_id)? else {
                    return Ok(MountAnswer::AttachmentEnded);
                };
                let mount = state
                    .rows
                    .mounts
                    .get_mut(index)
                    .ok_or(Refusal::NoSuchMount)?;
                if mount.mounted {
                    Ok(MountAnswer::AlreadyDone)
                } else if mount.unmounted {
                    Err(Refusal::MountConflict)
                } else {
                    mount.mounted = true;
                    mount.mounted_by = Some(attachment_id);
                    state.confirmed_running.insert(mount_id);
                    Ok(MountAnswer::Done)
                }
            },
        )
    }

    async fn fail_mount(
        &mut self,
        mount_id: SandboxMountId,
        attachment_id: VolumeAttachmentId,
        reason: MountFailure,
    ) -> Result<MountAnswer, StepError> {
        self.step(
            "fail_mount",
            // A repeat of an unknown outcome still writes it down.
            |out| {
                *out == MountAnswer::Done
                    || (reason == MountFailure::AttachOutcomeUnknown
                        && *out == MountAnswer::AlreadyDone)
            },
            |state| {
                let Some(index) = state.answered(mount_id, attachment_id)? else {
                    return Ok(MountAnswer::AttachmentEnded);
                };
                let mount = state
                    .rows
                    .mounts
                    .get_mut(index)
                    .ok_or(Refusal::NoSuchMount)?;
                if mount.mounted {
                    return Err(Refusal::MountAlreadyWorked);
                }
                let answer = if mount.unmounted {
                    MountAnswer::AlreadyDone
                } else {
                    mount.failure = Some(reason);
                    mount.unmounted = true;
                    MountAnswer::Done
                };
                if reason == MountFailure::AttachOutcomeUnknown {
                    state.outcome_unknown.insert(attachment_id);
                }
                Ok(answer)
            },
        )
    }

    async fn cancel_mount(&mut self, mount_id: SandboxMountId) -> Result<MountAnswer, StepError> {
        self.step(
            "cancel_mount",
            |out| *out == MountAnswer::Done,
            |state| {
                let mount = state
                    .rows
                    .mounts
                    .iter_mut()
                    .find(|row| row.id == mount_id)
                    .ok_or(Refusal::NoSuchMount)?;
                if mount.mounted {
                    Err(Refusal::MountAlreadyWorked)
                } else if mount.unmounted {
                    Ok(MountAnswer::AlreadyDone)
                } else {
                    mount.unmounted = true;
                    Ok(MountAnswer::Done)
                }
            },
        )
    }

    async fn end_attachments(
        &mut self,
        ids: &[VolumeAttachmentId],
        proof: EndProof,
    ) -> Result<Ended, StepError> {
        self.step(
            "end_attachments",
            |answer: &Ended| !answer.ended.is_empty(),
            |state| Ok::<_, Refusal>(state.end_by(ids, proof)),
        )
    }

    async fn end_sandbox_attachments(
        &mut self,
        sandbox_id: SandboxId,
        proof: EndProof,
    ) -> Result<Ended, StepError> {
        self.step(
            "end_sandbox_attachments",
            |answer: &Ended| !answer.ended.is_empty(),
            |state| {
                state.deleted_for_good(sandbox_id)?;
                let ids = state.open_ids(sandbox_id);
                Ok::<_, Refusal>(state.end_by(&ids, proof))
            },
        )
    }

    async fn delete_sandbox_volumes(
        &mut self,
        sandbox_id: SandboxId,
        proof: EndProof,
    ) -> Result<SandboxVolumesDeleted, StepError> {
        self.step(
            "delete_sandbox_volumes",
            |answer: &SandboxVolumesDeleted| *answer != SandboxVolumesDeleted::default(),
            |state| Ok::<_, Refusal>(state.delete_sandbox(sandbox_id, proof)),
        )
    }

    async fn end_attachments_of_sandboxes(
        &mut self,
        sandbox_ids: &[SandboxId],
    ) -> Result<Ended, StepError> {
        self.step(
            "end_attachments_of_sandboxes",
            |answer: &Ended| !answer.ended.is_empty(),
            |state| {
                let ids: Vec<_> = sandbox_ids
                    .iter()
                    .flat_map(|id| state.open_ids(*id))
                    .collect();
                Ok::<_, Refusal>(state.end_by(&ids, EndProof::MachineLost))
            },
        )
    }

    async fn close_unplaced_start(
        &mut self,
        sandbox_id: SandboxId,
        of: StartOf,
    ) -> Result<u64, StepError> {
        self.step(
            "close_unplaced_start",
            |closed| *closed > 0,
            |state| state.close_unplaced(sandbox_id, of),
        )
    }

    async fn volume_delete_nodes(&mut self, volume_id: VolumeId) -> Result<DeleteNodes, StepError> {
        let mut answer = DeleteNodes::default();
        answer.nodes.extend(
            self.work
                .rows
                .layers
                .iter()
                .filter(|row| row.layer.volume_id == volume_id.as_uuid())
                .map(|row| NodeId::from_uuid(row.layer.source_node_id)),
        );
        for row in &self.work.rows.attachments {
            if row.volume_id != volume_id {
                continue;
            }
            answer.nodes.insert(row.node_id);
            if !row.ended {
                answer.nodes.extend(self.work.on_node(row));
            }
            answer.unnamed_attachments.insert(row.id);
        }
        Ok(answer)
    }

    async fn sandboxes_with_leftover_volumes(
        &mut self,
        after: Option<VolumeAttachmentId>,
        limit: i64,
    ) -> Result<Vec<Leftover>, StepError> {
        let state = &self.work;
        let mut rows: Vec<_> = state
            .open()
            .filter(|row| {
                state.gone_sandboxes.contains(&row.sandbox_id)
                    || state.idle_sandboxes.contains(&row.sandbox_id)
                    || (state.run_rows.contains_key(&row.sandbox_id)
                        && !state.runs.contains_key(&row.sandbox_id))
            })
            .filter(|row| after.is_none_or(|after| row.id > after))
            .collect();
        rows.sort_by_key(|row| row.id);
        Ok(rows
            .into_iter()
            .take(usize::try_from(limit).unwrap_or(0))
            .map(|row| Leftover {
                sandbox_id: row.sandbox_id,
                attachment_id: row.id,
                volume_id: row.volume_id,
                fencing_token: state
                    .rows
                    .volumes
                    .get(&row.volume_id)
                    .map_or(0, |volume| volume.fencing_token),
                node_id: row.node_id,
                attached_at: row.created_at,
                sandbox_gone: state.gone_sandboxes.contains(&row.sandbox_id),
            })
            .collect())
    }

    async fn clean_up_gone_sandbox_volumes(
        &mut self,
        sandbox_id: SandboxId,
    ) -> Result<u64, StepError> {
        self.step(
            "clean_up_gone_sandbox_volumes",
            |ended| *ended != 0,
            |state| {
                if !state.gone_sandboxes.contains(&sandbox_id) {
                    return Ok(0);
                }
                if let Some(row) = state.open().find(|row| row.sandbox_id == sandbox_id) {
                    return Err(Refusal::AttachmentOpen {
                        volume_id: row.volume_id,
                    });
                }
                let mut ended = 0;
                for mount in &mut state.rows.mounts {
                    if mount.sandbox_id == sandbox_id && !mount.unmounted {
                        mount.unmounted = true;
                        ended += 1;
                    }
                }
                Ok(ended)
            },
        )
    }

    async fn check_start(
        &mut self,
        sandbox_id: SandboxId,
        vm_run_id: Option<&str>,
    ) -> Result<(), StepError> {
        if vm_run_id == Some("") {
            return Err(Refusal::EmptyVmRunId.into());
        }
        let state = &self.work;
        let earlier = state.open_of(sandbox_id).into_iter().find(|open| {
            !vm_run_id
                .is_some_and(|vm| state.of_vm(sandbox_id, open.volume_id, vm, open.attachment_id))
        });
        match earlier {
            Some(open) => Err(Refusal::UnsavedAttachmentOpen {
                volume_id: open.volume_id,
                attachment_id: open.attachment_id,
            }
            .into()),
            None => Ok(()),
        }
    }

    async fn open_attachments(
        &mut self,
        sandbox_id: SandboxId,
    ) -> Result<Vec<OpenAttachment>, StepError> {
        Ok(self.work.open_of(sandbox_id))
    }

    async fn save_layer(
        &mut self,
        node_id: NodeId,
        vm_run_id: &str,
        claim: &WriteClaim,
        built_on: Option<LayerId>,
        new: &NewLayer,
        bucket: Option<&LayerBucket>,
        merged: Option<&MergedLayer>,
    ) -> Result<SaveLayer, StepError> {
        self.step(
            "save_layer",
            |out| *out == SaveLayer::Done,
            |state| state.save(node_id, vm_run_id, claim, built_on, new, bucket, merged),
        )
    }

    async fn check_before_seal(
        &mut self,
        sandbox_id: SandboxId,
        node_id: NodeId,
        kind: SealKind,
        volumes: &[SealVolume<'_>],
    ) -> Result<SealCheck, StepError> {
        let merged = volumes.iter().any(|seal| seal.merged.is_some());
        self.step(
            "check_before_seal",
            |out| *out == SealCheck::Proceed && merged,
            |state| state.check_seal(sandbox_id, node_id, kind, volumes),
        )
    }

    async fn clear_merged_layer(
        &mut self,
        volume_id: VolumeId,
        fencing_token: FencingToken,
        merged_layer_id: LayerId,
        attachment_id: VolumeAttachmentId,
        object_key: &str,
    ) -> Result<ClearMerged, StepError> {
        self.step(
            "clear_merged_layer",
            |out| *out == ClearMerged::Cleared,
            |state| {
                let id = merged_layer_id.as_uuid();
                Ok(state.clear(volume_id, fencing_token, id, attachment_id, object_key))
            },
        )
    }

    async fn sweep_unused_layers(&mut self, limit: u32) -> Result<u64, StepError> {
        self.step(
            "sweep_unused_layers",
            |count| *count > 0,
            |state| Ok(state.sweep(limit)),
        )
    }

    async fn saved_states_all_ended(
        &mut self,
        local_artifact_id: LocalArtifactId,
    ) -> Result<bool, StepError> {
        let mut rows = self
            .work
            .rows
            .saved_states
            .iter()
            .filter(|row| row.local_artifact_id == local_artifact_id)
            .peekable();
        Ok(rows.peek().is_some() && rows.all(|row| row.deleted))
    }

    async fn record_saved_state(
        &mut self,
        sandbox_id: SandboxId,
        node_id: NodeId,
        vm_run_id: &str,
        local_artifact_id: LocalArtifactId,
        origin: SavedOrigin,
        volumes: &[SavedVolume],
        bucket: Option<&LayerBucket>,
    ) -> Result<SaveOutcome, StepError> {
        self.step(
            "record_saved_state",
            |out| *out == SaveOutcome::Done,
            |state| {
                state.named_are_of_run(sandbox_id, vm_run_id, volumes)?;
                state.record(
                    sandbox_id,
                    node_id,
                    local_artifact_id,
                    origin,
                    volumes,
                    bucket,
                )
            },
        )
    }

    async fn end_saved_state(
        &mut self,
        sandbox_id: SandboxId,
        node_id: NodeId,
        local_artifact_id: LocalArtifactId,
    ) -> Result<EndSavedState, StepError> {
        self.step(
            "end_saved_state",
            |out| matches!(out, EndSavedState::Ended(_)),
            |state| {
                let matches = |row: &SavedStateRow| {
                    row.sandbox_id == sandbox_id && row.local_artifact_id == local_artifact_id
                };
                let rows = state.rows.saved_states.iter().filter(|row| matches(row));
                let (known, live) = rows.fold((false, false), |(_, live), row| {
                    (true, live || !row.deleted)
                });
                // A stopped sandbox has no node: with nothing to end, do not
                // ask for one.
                if (known && !live) || (!known && state.open_of(sandbox_id).is_empty()) {
                    return Ok(EndSavedState::AlreadyEnded);
                }
                state.placed_on(sandbox_id, node_id)?;
                Ok(if !known {
                    state.end_before_save(sandbox_id, local_artifact_id)
                } else if state.in_use.contains(&local_artifact_id) {
                    EndSavedState::InUse
                } else {
                    EndSavedState::Ended(state.end_saved(matches))
                })
            },
        )
    }

    async fn end_sandbox_saved_states(&mut self, sandbox_id: SandboxId) -> Result<u64, StepError> {
        self.step(
            "end_sandbox_saved_states",
            |count| *count > 0,
            |state| Ok(state.end_saved(|row| row.sandbox_id == sandbox_id)),
        )
    }

    async fn saved_states(
        &mut self,
        local_artifact_id: LocalArtifactId,
    ) -> Result<Vec<SavedState>, StepError> {
        Ok(self
            .work
            .rows
            .saved_states
            .iter()
            .filter(|row| !row.deleted && row.local_artifact_id == local_artifact_id)
            .map(|row| SavedState {
                volume_id: row.volume_id,
                layer_id: row.layer_id,
                slot: Some(row.slot),
            })
            .collect())
    }

    async fn layer_stack(&mut self, top: Uuid) -> Result<Vec<Layer>, StepError> {
        Ok(self.work.stack(top))
    }

    async fn insert_layer(
        &mut self,
        volume_id: Uuid,
        parent_id: Option<Uuid>,
        new: &NewLayer,
        bucket: &LayerBucket,
    ) -> Result<InsertLayer, StepError> {
        self.step(
            "insert_layer",
            |out| *out == InsertLayer::Inserted,
            |state| {
                well_formed(new)?;
                let new = &state.registered(bucket, VolumeId::from_uuid(volume_id), new)?;
                if let Some(row) = state.row(new.id) {
                    let same = same_file(&row.layer, new)
                        && row.layer.storage == new.storage
                        && row.layer.volume_id == volume_id
                        && row.layer.parent_id == parent_id;
                    return Ok(if same {
                        InsertLayer::AlreadyDone
                    } else {
                        InsertLayer::OtherLayer
                    });
                }
                let volume = VolumeId::from_uuid(volume_id);
                Ok(match state.parent_refusal(volume, parent_id) {
                    Some(Refusal::StackFull { .. }) => InsertLayer::StackFull,
                    Some(_) => InsertLayer::ParentBeingDeleted,
                    None => {
                        state.add_layer(volume, parent_id, new);
                        InsertLayer::Inserted
                    }
                })
            },
        )
    }

    async fn mark_layer_backed_up(
        &mut self,
        id: Uuid,
        node_id: Uuid,
        content_sha256: &str,
    ) -> Result<MarkBackedUp, StepError> {
        self.step(
            "mark_layer_backed_up",
            |out| *out == MarkBackedUp::Done,
            |state| {
                let Some(row) = state.row(id) else {
                    return Ok(MarkBackedUp::NotFound);
                };
                let layer = &row.layer;
                if state.deleting(id) {
                    return Ok(MarkBackedUp::BeingDeleted);
                }
                if layer.source_node_id != node_id {
                    return Ok(MarkBackedUp::OtherNode);
                }
                if layer.content_sha256 != content_sha256 {
                    return Ok(MarkBackedUp::OtherDigest);
                }
                if layer.backup_completed_at.is_some() {
                    return Ok(MarkBackedUp::AlreadyDone);
                }
                if let Some(below) = state
                    .stack(id)
                    .iter()
                    .find(|below| below.id != id && below.backup_completed_at.is_none())
                {
                    return Ok(MarkBackedUp::BelowNotBackedUp { layer_id: below.id });
                }
                if let Some(row) = state.row_mut(id) {
                    row.layer.backup_completed_at = Some(OffsetDateTime::now_utc());
                }
                Ok(MarkBackedUp::Done)
            },
        )
    }

    async fn insert_merged_layer(
        &mut self,
        claim: &WriteClaim,
        parent_id: Option<Uuid>,
        merged: &NewLayer,
        bucket: &LayerBucket,
    ) -> Result<InsertMerged, StepError> {
        self.step(
            "insert_merged_layer",
            |out| *out == InsertMerged::Inserted,
            |state| {
                well_formed(merged)?;
                let merged = &state.registered(bucket, claim.volume_id, merged)?;
                if let Some(row) = state.row(merged.id) {
                    let same = same_file(&row.layer, merged)
                        && row.layer.storage == merged.storage
                        && row.layer.volume_id == claim.volume_id.as_uuid()
                        && row.layer.parent_id == parent_id;
                    return Ok(if same {
                        InsertMerged::AlreadyDone
                    } else {
                        InsertMerged::OtherLayer
                    });
                }
                let Some(access) = state
                    .attachment(claim.attachment_id)
                    .filter(|row| !row.ended && row.volume_id == claim.volume_id)
                    .map(|row| row.access)
                else {
                    return Ok(InsertMerged::AttachmentEnded);
                };
                if state.volume(claim.volume_id)?.fencing_token != claim.fencing_token {
                    return Ok(InsertMerged::StaleToken);
                }
                if access != Access::Write {
                    return Ok(InsertMerged::ReadOnly);
                }
                if let Some(parent) = parent_id {
                    if state.row(parent).is_none() {
                        return Ok(InsertMerged::NoSuchParent);
                    }
                    let under_current = state
                        .rows
                        .volumes
                        .get(&claim.volume_id)
                        .and_then(|volume| volume.current_layer)
                        .is_some_and(|top| {
                            state
                                .stack(top.as_uuid())
                                .iter()
                                .any(|layer| layer.id == parent)
                        });
                    if !under_current {
                        return Ok(InsertMerged::ParentNotInVolume);
                    }
                    if state.deleting(parent) {
                        return Ok(InsertMerged::ParentBeingDeleted);
                    }
                    if state
                        .row(parent)
                        .is_some_and(|row| row.layer.backup_completed_at.is_none())
                    {
                        return Ok(InsertMerged::ParentNotBackedUp);
                    }
                }
                state.add_layer(claim.volume_id, parent_id, merged);
                Ok(InsertMerged::Inserted)
            },
        )
    }

    async fn layers_to_back_up(
        &mut self,
        source_node_id: Uuid,
        after_layer_id: Option<Uuid>,
        limit: u32,
    ) -> Result<BackupPage, StepError> {
        let state = &self.work;
        // Only what a volume's list holds: not a layer that is only registered.
        let listed: BTreeSet<Uuid> = state
            .rows
            .volumes
            .values()
            .filter(|volume| !volume.delete_requested)
            .filter_map(|volume| volume.current_layer)
            .chain(
                state
                    .rows
                    .saved_states
                    .iter()
                    .filter(|row| !row.deleted)
                    .map(|row| row.layer_id),
            )
            .flat_map(|top| state.stack(top.as_uuid()))
            .map(|layer| layer.id)
            .collect();
        let mut layers: Vec<_> = state
            .unstored()
            .filter(|row| {
                listed.contains(&row.layer.id)
                    && row.layer.source_node_id == source_node_id
                    && !state.deleting(row.layer.id)
                    && after_layer_id.is_none_or(|after| row.layer.id > after)
            })
            .map(|row| row.layer.clone())
            .collect();
        layers.sort_by_key(|layer| layer.id);
        let limit = limit as usize;
        let has_more = layers.len() > limit;
        layers.truncate(limit);
        Ok(BackupPage { layers, has_more })
    }

    async fn release_layer_if_unused(&mut self, id: Uuid) -> Result<Release, StepError> {
        self.step(
            "release_layer_if_unused",
            |out| *out == Release::MarkedForDelete,
            |state| Ok(state.release_down(id).0),
        )
    }

    async fn release_layers_of_volume(
        &mut self,
        volume_id: Uuid,
        former_current: Option<Uuid>,
    ) -> Result<u64, StepError> {
        self.step(
            "release_layers_of_volume",
            |count| *count > 0,
            |state| {
                let ids: Vec<_> = state
                    .rows
                    .layers
                    .iter()
                    .filter(|row| {
                        Some(row.layer.id) == former_current || row.layer.volume_id == volume_id
                    })
                    .map(|row| row.layer.id)
                    .collect();
                // With what is below them, which may be of another volume.
                let ids: BTreeSet<_> = ids
                    .into_iter()
                    .flat_map(|id| state.stack(id))
                    .map(|layer| layer.id)
                    .collect();
                let mut marked = 0;
                loop {
                    // A marked child frees its parent, so go round again.
                    let before = marked;
                    for id in &ids {
                        marked += state.release_down(*id).1;
                    }
                    if marked == before {
                        return Ok(marked);
                    }
                }
            },
        )
    }

    async fn volume_has_layers_waiting_for_delete(
        &mut self,
        volume_id: Uuid,
    ) -> Result<bool, StepError> {
        Ok(self.work.rows.layers.iter().any(|row| {
            row.layer.volume_id == volume_id
                && row.layer.delete_requested_at.is_some()
                && row.layer.deleted_at.is_none()
        }))
    }

    async fn stack_backup_state(&mut self, top: Uuid) -> Result<Vec<(Uuid, bool)>, StepError> {
        Ok(self
            .work
            .stack(top)
            .into_iter()
            .map(|layer| (layer.id, layer.backup_completed_at.is_some()))
            .collect())
    }

    async fn node_volume_need(
        &mut self,
        sandbox_id: SandboxId,
    ) -> Result<NodeVolumeNeed, StepError> {
        if self.work.failing_need.contains(&sandbox_id) {
            return Err(StepError::Database(DbError::from(
                sqlx::Error::PoolTimedOut,
            )));
        }
        if let Some(need) = self.work.need.get(&sandbox_id) {
            return Ok(*need);
        }
        let types = self
            .work
            .types(self.work.mounted_volumes(sandbox_id).into_keys())?;
        if types.iter().any(|(_, kind)| kind != "s3" && kind != "ebs") {
            return Err(StepError::UnknownVolumeType);
        }
        Ok(if types.iter().any(|(_, kind)| kind == "s3") {
            NodeVolumeNeed::ServeS3Volumes
        } else {
            NodeVolumeNeed::Nothing
        })
    }

    async fn sandbox_volume_types(
        &mut self,
        sandbox_id: SandboxId,
    ) -> Result<Vec<(VolumeId, String)>, StepError> {
        Ok(self
            .work
            .types(self.work.mounted_volumes(sandbox_id).into_keys())?)
    }

    async fn volume_types(
        &mut self,
        ids: &[VolumeId],
    ) -> Result<Vec<(VolumeId, String)>, StepError> {
        Ok(self.work.types(ids.iter().copied())?)
    }

    async fn node_pin(&mut self, by: PinBy<'_>) -> Result<BTreeSet<NodeId>, StepError> {
        let ids: Vec<_> = match by {
            PinBy::Sandbox(sandbox_id) => {
                self.work.mounted_volumes(sandbox_id).into_keys().collect()
            }
            PinBy::Volumes(ids) => ids.to_vec(),
        };
        let mut pin = BTreeSet::new();
        for id in ids {
            pin.extend(self.work.attached_nodes(id)?);
            let top = self
                .work
                .rows
                .volumes
                .get(&id)
                .and_then(|v| v.current_layer);
            pin.extend(
                top.map(|top| self.work.stack(top.as_uuid()))
                    .unwrap_or_default()
                    .iter()
                    .filter(|layer| layer.backup_completed_at.is_none())
                    .map(|layer| NodeId::from_uuid(layer.source_node_id)),
            );
        }
        Ok(pin)
    }

    async fn node_holds(
        &mut self,
        node_id: NodeId,
        sandbox_ids: &[SandboxId],
    ) -> Result<NodeHolds, StepError> {
        Ok(NodeHolds {
            attachments: self
                .work
                .open()
                .filter(|row| sandbox_ids.contains(&row.sandbox_id))
                .map(|row| (row.sandbox_id, self.work.view(row)))
                .collect(),
            layers: self
                .work
                .unstored()
                .filter(|row| row.layer.source_node_id == node_id.as_uuid())
                .map(|row| layer_id(row.layer.id))
                .collect(),
        })
    }

    async fn node_volume_holds(&mut self, node_id: NodeId) -> Result<NodeVolumeHolds, StepError> {
        // A removed sandbox whose run is still active counts.
        let attachments = self.work.open().filter(|row| {
            !self.work.idle_sandboxes.contains(&row.sandbox_id)
                && self.work.run_node(row.sandbox_id) == Some(node_id)
        });
        let layers = self
            .work
            .unstored()
            .filter(|row| row.layer.source_node_id == node_id.as_uuid());
        Ok(NodeVolumeHolds {
            open_attachments: attachments.count() as i64,
            unstored_layers: layers.count() as i64,
        })
    }

    async fn nodes_with_unstored_layers(
        &mut self,
        after: Option<NodeId>,
        limit: i64,
    ) -> Result<Vec<NodeId>, StepError> {
        let nodes: BTreeSet<_> = self
            .work
            .unstored()
            .map(|row| NodeId::from_uuid(row.layer.source_node_id))
            .filter(|node| after.is_none_or(|after| *node > after))
            .collect();
        let limit = usize::try_from(limit).unwrap_or(0);
        Ok(nodes.into_iter().take(limit).collect())
    }

    async fn next_lost_layer(&mut self, node_id: NodeId) -> Result<Option<LayerId>, StepError> {
        Ok(self.work.next_lost(node_id))
    }

    async fn lost_layer_users(&mut self, layer_id: LayerId) -> Result<LostLayerUsers, StepError> {
        Ok(self.work.users(layer_id.as_uuid()))
    }

    async fn give_up_lost_layer(
        &mut self,
        node_id: NodeId,
        layer_id: LayerId,
        locked: &LostLayerUsers,
    ) -> Result<LostLayerOutcome, StepError> {
        self.step(
            "give_up_lost_layer",
            |out| matches!(out, LostLayerOutcome::Done { .. }),
            |state| state.give_up(node_id, layer_id, locked),
        )
    }

    async fn fork_volume(
        &mut self,
        _source: VolumeId,
        _layer_id: LayerId,
        _new_volume: VolumeId,
    ) -> Result<Done, StepError> {
        Err(StepError::NotBuilt {
            step: "fork_volume",
        })
    }
}
