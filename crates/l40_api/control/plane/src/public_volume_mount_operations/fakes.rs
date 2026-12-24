//! Stand-ins for the three seams of a volume mount: a state store that lives
//! in memory, and sandbox records and a node that answer as they are told.
//! They hold the rules that the real ones must hold, and count their calls
//! for tests. The store also holds the claim of each operation and the end
//! that a call wrote to it, as the operation store of a deployment does.

use std::{
    collections::{HashMap, HashSet},
    sync::{Mutex, MutexGuard},
    time::Duration,
};

use pplx_space_accounts::{NodeId, OrgId, UserId};
use pplx_space_guest_process::validate_volume_mount_paths;
use pplx_space_public_api::{
    IdempotencyKey, OperationId, PublicErrorCode, PublicSandboxId, PublicVolumeId,
    RequestFingerprint,
};

use uuid::Uuid;

use super::{
    FileSystemOwner, MakeFileSystemCommand, MountEnd, MountOutcome, MountPathCheck, MountRecord,
    MountReservation, MountReservationKey, MountSlot, MountStateError, MountStateFuture,
    MountStateStore, MountTarget, MountTargetError, MountTargets, NodeAsked, NodeDetail,
    OperationFailure, OperationSuccess, ReserveMountError, ReservedMount, VolumeAttachment,
    VolumeFailureReason, VolumeMount, VolumeMountNode, VolumeMountNodeError, VolumeMountNodeFuture,
    VolumeMountNodeRequest, VolumeState,
    admission::{
        MountAdmission, MountAdmissionRequest, MountAdmissionStore, MountAdmissionUnavailable,
        SandboxMountFacts, admit_mount, refused_reservation,
    },
};
use crate::public_operation_driver::OperationEnd;

/// How often each call of the store was made, answered or not.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MountStateCalls {
    pub reserve: usize,
    pub reservation: usize,
    pub mark_node_asked: usize,
    pub confirm_formatted: usize,
    pub confirm: usize,
    pub fail: usize,
    pub cancel: usize,
    pub admit: usize,
}

/// An `attach_volume` operation that the store accepted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdmittedMountOperation {
    pub operation_id: OperationId,
    pub org_id: OrgId,
    pub actor_user_id: UserId,
    /// The payload of the operation.
    pub mount: VolumeMount,
    /// What the reservation gave the mount.
    pub reserved: ReservedMount,
}

/// The end of an operation, as the call that ended its mount wrote it.
#[derive(Debug, Clone, PartialEq)]
pub enum StoredOperationEnd {
    Succeeded(OperationSuccess),
    Failed(OperationFailure),
}

impl StoredOperationEnd {
    pub fn claim_token(&self) -> &str {
        match self {
            Self::Succeeded(end) => &end.claim_token,
            Self::Failed(end) => &end.claim_token,
        }
    }

    /// What the call that wrote this end answers. The store measures no
    /// time, so every operation ran for none.
    fn ended(&self) -> OperationEnd {
        match self {
            Self::Succeeded(_) => OperationEnd::Succeeded { duration_ms: 0.0 },
            Self::Failed(end) => OperationEnd::Failed {
                terminal_error_code: end.terminal_error_code.clone(),
                duration_ms: 0.0,
            },
        }
    }
}

/// The end of a failed operation under `claim_token`, for a call of a test
/// that fails or cancels a mount.
pub fn failure_under(claim_token: &str) -> OperationFailure {
    OperationFailure {
        claim_token: claim_token.to_owned(),
        progress_message: "the mount failed".to_owned(),
        terminal_error_code: PublicErrorCode::OperationFailed,
        terminal_error_json: serde_json::json!({ "message": "the mount failed" }),
    }
}

/// The end of an operation that succeeded under `claim_token`, for a call
/// of a test that confirms a mount.
pub fn success_under(claim_token: &str) -> OperationSuccess {
    OperationSuccess {
        claim_token: claim_token.to_owned(),
        progress_message: "the volume is mounted".to_owned(),
        result_json: serde_json::json!({ "mounted": true }),
    }
}

type RequestKey = (OrgId, &'static str, &'static str, IdempotencyKey);

#[derive(Default)]
struct Inner {
    volumes: HashMap<(OrgId, PublicVolumeId), VolumeState>,
    /// The slot of each volume that is not `available`.
    slots: HashMap<(OrgId, PublicVolumeId), (PublicSandboxId, MountSlot)>,
    /// The count of the reservations of each volume.
    counters: HashMap<(OrgId, PublicVolumeId), u64>,
    /// The node that is asked to work on each volume that is not
    /// `available`.
    asked: HashMap<(OrgId, PublicVolumeId), NodeId>,
    /// The UUID of the file system of each volume that was given one, and
    /// whether the file system is made. A volume keeps both for good.
    file_systems: HashMap<(OrgId, PublicVolumeId), (Uuid, bool)>,
    /// The owner of the file system of each volume that was given one. A
    /// volume keeps the first.
    owners: HashMap<(OrgId, PublicVolumeId), FileSystemOwner>,
    sandboxes: HashMap<(OrgId, PublicSandboxId), SandboxMountFacts>,
    /// The sandboxes that were deleted.
    deleted_sandboxes: HashSet<(OrgId, PublicSandboxId)>,
    requests: HashMap<RequestKey, (RequestFingerprint, OperationId)>,
    operations: Vec<AdmittedMountOperation>,
    /// The claim that holds each operation that is claimed and not ended.
    claims: HashMap<OperationId, String>,
    /// The end of each operation that a call of the store ended.
    ends: HashMap<OperationId, StoredOperationEnd>,
    unavailable: bool,
    /// How many more calls that record are answered; `None` is every one.
    records_left: Option<usize>,
    calls: MountStateCalls,
}

/// A [`MountStateStore`] in memory.
#[derive(Default)]
pub struct InMemoryMountStateStore {
    inner: Mutex<Inner>,
}

impl InMemoryMountStateStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// Add an `available` volume that no operation has touched.
    pub fn add_volume(&self, org_id: OrgId, volume_id: PublicVolumeId) {
        self.lock().volumes.insert(
            (org_id, volume_id),
            VolumeState::Available {
                latest_operation_id: None,
            },
        );
    }

    /// Take the volume away, with all that the store holds for it.
    pub fn remove_volume(&self, org_id: OrgId, volume_id: PublicVolumeId) {
        let mut inner = self.lock();
        let volume = (org_id, volume_id);
        inner.volumes.remove(&volume);
        inner.slots.remove(&volume);
        inner.counters.remove(&volume);
        inner.asked.remove(&volume);
        inner.file_systems.remove(&volume);
        inner.owners.remove(&volume);
    }

    pub fn state(&self, org_id: OrgId, volume_id: PublicVolumeId) -> Option<VolumeState> {
        self.lock().volumes.get(&(org_id, volume_id)).cloned()
    }

    /// Claim the operation under a new claim and return that claim. The
    /// claim that held the operation holds it no more. An operation that
    /// has ended is not claimed: the claim that comes back holds nothing.
    pub fn claim(&self, operation_id: OperationId) -> String {
        let claim_token = Uuid::now_v7().to_string();
        self.claim_as(operation_id, &claim_token);
        claim_token
    }

    /// As [`Self::claim`], under the claim `claim_token`.
    pub fn claim_as(&self, operation_id: OperationId, claim_token: &str) {
        let mut inner = self.lock();
        if !inner.ends.contains_key(&operation_id) {
            inner.claims.insert(operation_id, claim_token.to_owned());
        }
    }

    /// The claim that holds the operation.
    pub fn claim_of(&self, operation_id: OperationId) -> Option<String> {
        self.lock().claims.get(&operation_id).cloned()
    }

    /// The end that a call of the store wrote to the operation.
    pub fn operation_end(&self, operation_id: OperationId) -> Option<StoredOperationEnd> {
        self.lock().ends.get(&operation_id).cloned()
    }

    /// Set what the store knows about a sandbox. A sandbox that was never
    /// set does not exist for [`MountAdmissionStore::admit`].
    pub fn set_sandbox(
        &self,
        org_id: OrgId,
        sandbox_id: PublicSandboxId,
        facts: SandboxMountFacts,
    ) {
        self.lock().sandboxes.insert((org_id, sandbox_id), facts);
    }

    /// Delete the sandbox. From then no mount of it is admitted, and each
    /// call that moves a mount of it on is refused as
    /// [`MountStateError::SandboxGone`] and changes nothing. The calls that
    /// end a mount still run.
    pub fn delete_sandbox(&self, org_id: OrgId, sandbox_id: PublicSandboxId) {
        let mut inner = self.lock();
        inner.sandboxes.remove(&(org_id, sandbox_id));
        inner.deleted_sandboxes.insert((org_id, sandbox_id));
    }

    /// Give the volume the UUID of a file system, as an earlier mount of it
    /// left it. `made_for` is the owner that the file system was made for;
    /// `None` is a file system that is not made.
    pub fn set_file_system(
        &self,
        org_id: OrgId,
        volume_id: PublicVolumeId,
        filesystem_uuid: Uuid,
        made_for: Option<FileSystemOwner>,
    ) {
        let mut inner = self.lock();
        let volume = (org_id, volume_id);
        inner
            .file_systems
            .insert(volume, (filesystem_uuid, made_for.is_some()));
        match made_for {
            Some(owner) => inner.owners.insert(volume, owner),
            None => inner.owners.remove(&volume),
        };
    }

    /// The UUID of the file system of the volume, and whether it is made.
    pub fn file_system(&self, org_id: OrgId, volume_id: PublicVolumeId) -> Option<(Uuid, bool)> {
        self.lock().file_systems.get(&(org_id, volume_id)).copied()
    }

    /// The owner that the store holds for the file system of the volume.
    pub fn owner(&self, org_id: OrgId, volume_id: PublicVolumeId) -> Option<FileSystemOwner> {
        self.lock().owners.get(&(org_id, volume_id)).copied()
    }

    /// The node that is asked to work on the volume.
    pub fn asked_node(&self, org_id: OrgId, volume_id: PublicVolumeId) -> Option<NodeId> {
        self.lock().asked.get(&(org_id, volume_id)).copied()
    }

    /// The slot that the volume holds, if it holds one.
    pub fn slot(&self, org_id: OrgId, volume_id: PublicVolumeId) -> Option<MountSlot> {
        self.lock()
            .slots
            .get(&(org_id, volume_id))
            .map(|(_, slot)| *slot)
    }

    /// The operations that [`MountAdmissionStore::admit`] stored, in order.
    pub fn operations(&self) -> Vec<AdmittedMountOperation> {
        self.lock().operations.clone()
    }

    /// The number of requests that are recorded under an idempotency key.
    pub fn recorded_requests(&self) -> usize {
        self.lock().requests.len()
    }

    /// While set, every call answers that the store is unavailable and
    /// changes nothing.
    pub fn set_unavailable(&self, unavailable: bool) {
        self.lock().unavailable = unavailable;
    }

    /// While set, the store reads and admits, and every call that records
    /// for a mount in progress answers that the store is unavailable and
    /// changes nothing.
    pub fn set_records_unavailable(&self, unavailable: bool) {
        self.lock().records_left = unavailable.then_some(0);
    }

    /// Answer the next `count` calls that record for a mount in progress,
    /// and none after them, as [`Self::set_records_unavailable`] does.
    pub fn answer_records(&self, count: usize) {
        self.lock().records_left = Some(count);
    }

    pub fn calls(&self) -> MountStateCalls {
        self.lock().calls
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().expect("mount state lock is not poisoned")
    }

    /// Reserve the volume, or refuse and change nothing.
    fn reserve_in(
        inner: &mut Inner,
        reservation: MountReservation,
    ) -> Result<ReservedMount, ReserveMountError> {
        let MountReservation {
            org_id,
            operation_id,
            mount,
            slots,
        } = reservation;
        let key = (org_id, mount.volume_id);
        let Some(state) = inner.volumes.get(&key) else {
            return Err(ReserveMountError::VolumeNotFound);
        };
        // The rule of one mount for each volume. A volume that could serve
        // more would pass here in the states that hold an attachment.
        if !matches!(state, VolumeState::Available { .. }) {
            return Err(ReserveMountError::VolumeInUse);
        }
        let overlaps = inner
            .volumes
            .iter()
            .filter(|((org, _), _)| *org == org_id)
            .flat_map(|(_, state)| attachments(state))
            .filter(|attachment| attachment.sandbox_id == mount.sandbox_id)
            .any(|attachment| {
                validate_volume_mount_paths(&[&attachment.path, &mount.path], &[]).is_err()
            });
        if overlaps {
            return Err(ReserveMountError::PathOverlap);
        }
        let held = |slot: MountSlot| {
            inner
                .slots
                .iter()
                .any(|((org, _), taken)| *org == org_id && *taken == (mount.sandbox_id, slot))
        };
        let Some(slot) = (0..slots).map(MountSlot::new).find(|slot| !held(*slot)) else {
            return Err(ReserveMountError::NoFreeSlot);
        };
        inner.slots.insert(key, (mount.sandbox_id, slot));
        let operation_counter = {
            let counter = inner.counters.entry(key).or_default();
            *counter += 1;
            *counter
        };
        inner.volumes.insert(
            key,
            VolumeState::Attaching {
                latest_operation_id: operation_id,
                attachments: vec![VolumeAttachment {
                    sandbox_id: mount.sandbox_id,
                    path: mount.path,
                    subpath: mount.subpath,
                    access: mount.access,
                    operation_id,
                }],
            },
        );
        Ok(ReservedMount {
            slot,
            operation_counter,
        })
    }

    fn try_admit(
        &self,
        request: MountAdmissionRequest,
    ) -> Result<MountAdmission, MountAdmissionUnavailable> {
        let mut inner = self.lock();
        inner.calls.admit += 1;
        if inner.unavailable {
            return Err(MountAdmissionUnavailable);
        }
        let MountAdmissionRequest {
            org_id,
            actor_user_id,
            sandbox_id,
            volume_id,
            path,
            subpath,
            access,
            method,
            path_template,
            idempotency_key,
            request_fingerprint,
        } = request;
        let request_key = (
            org_id,
            method.as_str(),
            path_template.as_str(),
            idempotency_key,
        );
        if let Some((fingerprint, operation_id)) = inner.requests.get(&request_key) {
            return Ok(if *fingerprint == request_fingerprint {
                MountAdmission::Replayed {
                    operation_id: *operation_id,
                }
            } else {
                MountAdmission::IdempotencyConflict
            });
        }
        let Some(facts) = inner.sandboxes.get(&(org_id, sandbox_id)).copied() else {
            return Ok(MountAdmission::SandboxNotFound);
        };
        let slots = match admit_mount(facts) {
            Ok(slots) => slots,
            Err(refusal) => return Ok(MountAdmission::Refused(refusal)),
        };
        let operation_id = OperationId::new();
        let mount = VolumeMount {
            volume_id,
            sandbox_id,
            path,
            subpath,
            access,
        };
        let reservation = MountReservation {
            org_id,
            operation_id,
            mount: mount.clone(),
            slots,
        };
        let reserved = match Self::reserve_in(&mut inner, reservation) {
            Ok(reserved) => reserved,
            Err(error) => return refused_reservation(error),
        };
        inner
            .requests
            .insert(request_key, (request_fingerprint, operation_id));
        inner.operations.push(AdmittedMountOperation {
            operation_id,
            org_id,
            actor_user_id,
            mount,
            reserved,
        });
        Ok(MountAdmission::Accepted { operation_id })
    }

    /// Whether a call that records is answered now.
    fn records(inner: &mut Inner) -> Result<(), MountStateError> {
        if inner.unavailable {
            return Err(MountStateError::Unavailable);
        }
        match &mut inner.records_left {
            None => Ok(()),
            Some(0) => Err(MountStateError::Unavailable),
            Some(left) => {
                *left -= 1;
                Ok(())
            }
        }
    }

    /// Whether the sandbox that the volume of `key` is bound to is deleted.
    fn sandbox_gone(inner: &Inner, key: &MountReservationKey) -> bool {
        inner
            .volumes
            .get(&(key.org_id, key.volume_id))
            .is_some_and(|state| {
                attachments(state).iter().any(|attachment| {
                    inner
                        .deleted_sandboxes
                        .contains(&(key.org_id, attachment.sandbox_id))
                })
            })
    }

    /// Whether the volume is `attaching` under the operation of `key`.
    fn attaching(inner: &Inner, key: &MountReservationKey) -> bool {
        matches!(
            inner.volumes.get(&(key.org_id, key.volume_id)),
            Some(VolumeState::Attaching { latest_operation_id, .. })
                if *latest_operation_id == key.operation_id
        )
    }

    /// Whether a call that moves the mount of `key` on may write: the volume
    /// is `attaching` under the operation, `claim_token` holds the operation
    /// and the sandbox is not deleted.
    fn moves_on(
        inner: &Inner,
        key: &MountReservationKey,
        claim_token: &str,
    ) -> Result<(), MountStateError> {
        if !inner.volumes.contains_key(&(key.org_id, key.volume_id)) {
            return Err(MountStateError::VolumeNotFound);
        }
        if !Self::attaching(inner, key) {
            return Err(MountStateError::NotReserved);
        }
        if inner.claims.get(&key.operation_id).map(String::as_str) != Some(claim_token) {
            return Err(MountStateError::ClaimLost);
        }
        if Self::sandbox_gone(inner, key) {
            return Err(MountStateError::SandboxGone);
        }
        Ok(())
    }

    /// Record `outcome` for a volume that is `attaching` under the operation
    /// of `key` and write `end` to the operation, both or neither. An
    /// outcome that is recorded for the operation stands and is the answer.
    fn end(
        inner: &mut Inner,
        key: &MountReservationKey,
        outcome: MountOutcome,
        end: StoredOperationEnd,
    ) -> Result<MountEnd, MountStateError> {
        Self::records(inner)?;
        let operation_id = key.operation_id;
        let volume = (key.org_id, key.volume_id);
        let attachments = match inner.volumes.get(&volume) {
            None => return Err(MountStateError::VolumeNotFound),
            Some(VolumeState::Attaching {
                latest_operation_id,
                attachments,
            }) if *latest_operation_id == operation_id => attachments.clone(),
            Some(VolumeState::Attached {
                latest_operation_id,
                ..
            }) if *latest_operation_id == operation_id => {
                return Ok(MountEnd::Recorded(MountOutcome::Attached));
            }
            Some(VolumeState::Available {
                latest_operation_id,
            }) if *latest_operation_id == Some(operation_id) => {
                return Ok(MountEnd::Recorded(MountOutcome::Cancelled));
            }
            Some(VolumeState::FailedBound {
                latest_operation_id,
                failure_reason,
                ..
            }) if *latest_operation_id == operation_id => {
                return Ok(MountEnd::Recorded(MountOutcome::FailedBound(
                    failure_reason.clone(),
                )));
            }
            Some(_) => return Err(MountStateError::NotReserved),
        };
        if inner.claims.get(&operation_id).map(String::as_str) != Some(end.claim_token()) {
            return Err(MountStateError::ClaimLost);
        }
        let asked = inner.asked.contains_key(&volume);
        let formatted = inner
            .file_systems
            .get(&volume)
            .is_some_and(|(_, formatted)| *formatted);
        let state = match outcome {
            MountOutcome::Attached if Self::sandbox_gone(inner, key) => {
                return Err(MountStateError::SandboxGone);
            }
            MountOutcome::Attached if !(asked && formatted) => {
                return Err(MountStateError::NotFormatted);
            }
            MountOutcome::Cancelled if asked => return Err(MountStateError::NodeAsked),
            MountOutcome::Attached => VolumeState::Attached {
                latest_operation_id: operation_id,
                attachments,
            },
            MountOutcome::Cancelled => {
                inner.slots.remove(&volume);
                VolumeState::Available {
                    latest_operation_id: Some(operation_id),
                }
            }
            MountOutcome::FailedBound(failure_reason) => VolumeState::FailedBound {
                latest_operation_id: operation_id,
                attachments,
                failure_reason,
            },
        };
        // The two writes of the step, under the one lock of the store.
        inner.volumes.insert(volume, state);
        inner.claims.remove(&operation_id);
        let ended = end.ended();
        inner.ends.insert(operation_id, end);
        Ok(MountEnd::Ended(ended))
    }
}

fn attachments(state: &VolumeState) -> &[VolumeAttachment] {
    match state {
        VolumeState::Available { .. } => &[],
        VolumeState::Attaching { attachments, .. }
        | VolumeState::Attached { attachments, .. }
        | VolumeState::FailedBound { attachments, .. } => attachments,
    }
}

impl MountStateStore for InMemoryMountStateStore {
    fn reserve(
        &self,
        reservation: MountReservation,
    ) -> MountStateFuture<'_, ReservedMount, ReserveMountError> {
        Box::pin(async move {
            let mut inner = self.lock();
            inner.calls.reserve += 1;
            if inner.unavailable {
                return Err(ReserveMountError::Unavailable);
            }
            Self::reserve_in(&mut inner, reservation)
        })
    }

    fn reservation(
        &self,
        key: MountReservationKey,
    ) -> MountStateFuture<'_, MountRecord, MountStateError> {
        Box::pin(async move {
            let mut inner = self.lock();
            inner.calls.reservation += 1;
            if inner.unavailable {
                return Err(MountStateError::Unavailable);
            }
            let volume = (key.org_id, key.volume_id);
            let outcome = match inner.volumes.get(&volume) {
                None => return Err(MountStateError::VolumeNotFound),
                Some(VolumeState::Attaching {
                    latest_operation_id,
                    ..
                }) if *latest_operation_id == key.operation_id => None,
                Some(VolumeState::Attached {
                    latest_operation_id,
                    ..
                }) if *latest_operation_id == key.operation_id => Some(MountOutcome::Attached),
                Some(VolumeState::FailedBound {
                    latest_operation_id,
                    failure_reason,
                    ..
                }) if *latest_operation_id == key.operation_id => {
                    Some(MountOutcome::FailedBound(failure_reason.clone()))
                }
                Some(_) => return Err(MountStateError::NotReserved),
            };
            let slot = inner.slots.get(&volume).map(|(_, slot)| *slot);
            let operation_counter = inner.counters.get(&volume).copied();
            let (Some(slot), Some(operation_counter)) = (slot, operation_counter) else {
                return Err(MountStateError::NotReserved);
            };
            let node_asked = inner.asked.get(&volume).and_then(|node_id| {
                let (filesystem_uuid, formatted) = inner.file_systems.get(&volume)?;
                Some(NodeAsked {
                    node_id: *node_id,
                    filesystem_uuid: *filesystem_uuid,
                    owner: *inner.owners.get(&volume)?,
                    formatted: *formatted,
                })
            });
            let made_for = match inner.file_systems.get(&volume) {
                Some((_, true)) => inner.owners.get(&volume).copied(),
                _ => None,
            };
            Ok(MountRecord {
                reserved: ReservedMount {
                    slot,
                    operation_counter,
                },
                made_for,
                node_asked,
                outcome,
            })
        })
    }

    fn mark_node_asked(
        &self,
        key: MountReservationKey,
        claim_token: String,
        node_id: NodeId,
        new_filesystem_uuid: Uuid,
        owner: FileSystemOwner,
    ) -> MountStateFuture<'_, NodeAsked, MountStateError> {
        Box::pin(async move {
            let mut inner = self.lock();
            inner.calls.mark_node_asked += 1;
            Self::records(&mut inner)?;
            Self::moves_on(&inner, &key, &claim_token)?;
            let volume = (key.org_id, key.volume_id);
            let asked = *inner.asked.entry(volume).or_insert(node_id);
            if asked != node_id {
                return Err(MountStateError::OtherNode);
            }
            let (filesystem_uuid, formatted) = *inner
                .file_systems
                .entry(volume)
                .or_insert((new_filesystem_uuid, false));
            let owner = *inner.owners.entry(volume).or_insert(owner);
            Ok(NodeAsked {
                node_id: asked,
                filesystem_uuid,
                owner,
                formatted,
            })
        })
    }

    fn confirm_formatted(
        &self,
        key: MountReservationKey,
        claim_token: String,
    ) -> MountStateFuture<'_, (), MountStateError> {
        Box::pin(async move {
            let mut inner = self.lock();
            inner.calls.confirm_formatted += 1;
            Self::records(&mut inner)?;
            Self::moves_on(&inner, &key, &claim_token)?;
            let volume = (key.org_id, key.volume_id);
            let asked = inner.asked.contains_key(&volume);
            match inner.file_systems.get_mut(&volume) {
                Some((_, formatted)) if asked => {
                    *formatted = true;
                    Ok(())
                }
                _ => Err(MountStateError::NotReserved),
            }
        })
    }

    fn confirm(
        &self,
        key: MountReservationKey,
        end: OperationSuccess,
    ) -> MountStateFuture<'_, MountEnd, MountStateError> {
        Box::pin(async move {
            let mut inner = self.lock();
            inner.calls.confirm += 1;
            let end = StoredOperationEnd::Succeeded(end);
            Self::end(&mut inner, &key, MountOutcome::Attached, end)
        })
    }

    fn fail(
        &self,
        key: MountReservationKey,
        reason: VolumeFailureReason,
        end: OperationFailure,
    ) -> MountStateFuture<'_, MountEnd, MountStateError> {
        Box::pin(async move {
            let mut inner = self.lock();
            inner.calls.fail += 1;
            let end = StoredOperationEnd::Failed(end);
            Self::end(&mut inner, &key, MountOutcome::FailedBound(reason), end)
        })
    }

    fn cancel(
        &self,
        key: MountReservationKey,
        end: OperationFailure,
    ) -> MountStateFuture<'_, MountEnd, MountStateError> {
        Box::pin(async move {
            let mut inner = self.lock();
            inner.calls.cancel += 1;
            let end = StoredOperationEnd::Failed(end);
            Self::end(&mut inner, &key, MountOutcome::Cancelled, end)
        })
    }
}

impl MountAdmissionStore for InMemoryMountStateStore {
    fn admit(
        &self,
        request: MountAdmissionRequest,
    ) -> MountStateFuture<'_, MountAdmission, MountAdmissionUnavailable> {
        Box::pin(async move { self.try_admit(request) })
    }
}

/// Sandbox records that give every sandbox the answer they were last told.
pub struct FakeMountTargets {
    answer: Mutex<Result<MountTarget, MountTargetError>>,
}

impl FakeMountTargets {
    pub fn new(target: MountTarget) -> Self {
        Self {
            answer: Mutex::new(Ok(target)),
        }
    }

    pub fn set_answer(&self, answer: Result<MountTarget, MountTargetError>) {
        *self
            .answer
            .lock()
            .expect("mount target lock is not poisoned") = answer;
    }
}

impl MountTargets for FakeMountTargets {
    fn target(
        &self,
        _org_id: OrgId,
        _sandbox_id: PublicSandboxId,
    ) -> MountStateFuture<'_, MountTarget, MountTargetError> {
        let answer = *self
            .answer
            .lock()
            .expect("mount target lock is not poisoned");
        Box::pin(async move { answer })
    }
}

/// What a [`FakeVolumeMountNode`] does with a call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FakeNodeAnswer {
    /// The node does what the call asks.
    Succeeds,
    /// The node does what the call asks and answers after this time.
    SucceedsAfter(Duration),
    /// The node answers with this failure.
    Fails(VolumeMountNodeError),
    /// The node takes the call and never answers it.
    NeverAnswers,
}

impl FakeNodeAnswer {
    /// A failure to connect the disk.
    pub fn fails_before_attach() -> Self {
        Self::Fails(VolumeMountNodeError::AttachFailed {
            detail: NodeDetail("fake node: no device".to_owned()),
        })
    }

    /// A disk that is connected and a mount in the guest that fails.
    pub fn fails_at_mount() -> Self {
        Self::Fails(VolumeMountNodeError::MountFailed {
            detail: NodeDetail("fake node: mount refused".to_owned()),
        })
    }
}

/// A call that a [`FakeVolumeMountNode`] took.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FakeNodeCall {
    CheckPath(MountPathCheck),
    MakeFileSystem(MakeFileSystemCommand),
    AttachAndMount(VolumeMountNodeRequest),
}

/// The user that the guest of a new [`FakeVolumeMountNode`] answers as the
/// owner of a new file system.
pub const FAKE_DEFAULT_USER: FileSystemOwner = FileSystemOwner {
    uid: 1000,
    gid: 1000,
};

struct FakeNodeAnswers {
    default_user: FileSystemOwner,
    check_path: FakeNodeAnswer,
    /// The answer to the next check of a path only.
    next_check_path: Option<FakeNodeAnswer>,
    make_file_system: FakeNodeAnswer,
    attach_and_mount: FakeNodeAnswer,
}

/// A [`VolumeMountNode`] that answers each kind of call in the way it was
/// last told and keeps the calls it took.
pub struct FakeVolumeMountNode {
    answers: Mutex<FakeNodeAnswers>,
    calls: Mutex<Vec<FakeNodeCall>>,
}

impl FakeVolumeMountNode {
    /// A node that finds every path empty, with [`FAKE_DEFAULT_USER`] as
    /// the owner of a new file system, makes every file system, and answers
    /// `attach_and_mount` to a call that attaches and mounts.
    pub fn new(attach_and_mount: FakeNodeAnswer) -> Self {
        Self {
            answers: Mutex::new(FakeNodeAnswers {
                default_user: FAKE_DEFAULT_USER,
                check_path: FakeNodeAnswer::Succeeds,
                next_check_path: None,
                make_file_system: FakeNodeAnswer::Succeeds,
                attach_and_mount,
            }),
            calls: Mutex::new(Vec::new()),
        }
    }

    /// Set the owner that a check of a path answers when it succeeds.
    pub fn set_default_user(&self, owner: FileSystemOwner) {
        self.answers().default_user = owner;
    }

    pub fn set_check_path_answer(&self, answer: FakeNodeAnswer) {
        self.answers().check_path = answer;
    }

    /// Set the answer to the next check of a path only. The checks after it
    /// get the answer that [`Self::set_check_path_answer`] set.
    pub fn answer_next_check_path(&self, answer: FakeNodeAnswer) {
        self.answers().next_check_path = Some(answer);
    }

    pub fn set_make_file_system_answer(&self, answer: FakeNodeAnswer) {
        self.answers().make_file_system = answer;
    }

    /// Set the answer to a call that attaches and mounts.
    pub fn set_answer(&self, answer: FakeNodeAnswer) {
        self.answers().attach_and_mount = answer;
    }

    /// The calls the node took, in order.
    pub fn calls(&self) -> Vec<FakeNodeCall> {
        self.calls
            .lock()
            .expect("node call lock is not poisoned")
            .clone()
    }

    fn answers(&self) -> MutexGuard<'_, FakeNodeAnswers> {
        self.answers
            .lock()
            .expect("node answer lock is not poisoned")
    }

    /// Keep the call and answer it; `done` is the answer of a call that
    /// succeeds.
    fn take<T: Send + 'static>(
        &self,
        call: FakeNodeCall,
        answer: FakeNodeAnswer,
        done: T,
    ) -> VolumeMountNodeFuture<'_, T> {
        self.calls
            .lock()
            .expect("node call lock is not poisoned")
            .push(call);
        Box::pin(async move {
            match answer {
                FakeNodeAnswer::Succeeds => Ok(done),
                FakeNodeAnswer::SucceedsAfter(delay) => {
                    tokio::time::sleep(delay).await;
                    Ok(done)
                }
                FakeNodeAnswer::Fails(error) => Err(error),
                FakeNodeAnswer::NeverAnswers => std::future::pending().await,
            }
        })
    }
}

impl VolumeMountNode for FakeVolumeMountNode {
    fn check_path(&self, check: MountPathCheck) -> VolumeMountNodeFuture<'_, FileSystemOwner> {
        let (answer, default_user) = {
            let mut answers = self.answers();
            let answer = answers.next_check_path.take();
            (
                answer.unwrap_or_else(|| answers.check_path.clone()),
                answers.default_user,
            )
        };
        self.take(FakeNodeCall::CheckPath(check), answer, default_user)
    }

    fn make_file_system(&self, command: MakeFileSystemCommand) -> VolumeMountNodeFuture<'_> {
        let answer = self.answers().make_file_system.clone();
        self.take(FakeNodeCall::MakeFileSystem(command), answer, ())
    }

    fn attach_and_mount(&self, request: VolumeMountNodeRequest) -> VolumeMountNodeFuture<'_> {
        let answer = self.answers().attach_and_mount.clone();
        self.take(FakeNodeCall::AttachAndMount(request), answer, ())
    }
}
