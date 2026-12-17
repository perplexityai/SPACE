//! In-memory [`VolumeApi`] for building the volume routes and their clients
//! before the real store exists. Keeps the contract's rules (states, one
//! sandbox, path overlap, expiry, idempotency and the refusal for each
//! error row) and nothing else: no persistence, no node, no disk.
//!
//! A test drives what the real system would decide on its own: which
//! sandboxes exist and in what state ([`InMemoryVolumeApi::put_sandbox`]),
//! the clock ([`InMemoryVolumeApi::set_now`]), storage outages
//! ([`InMemoryVolumeApi::set_storage_unavailable`]) and how a mount ends
//! ([`InMemoryVolumeApi::finish_mount`]).

use std::collections::BTreeMap;
use std::sync::{Mutex, MutexGuard};

use pplx_space_volume_model::VolumeFailureReason;

use super::{
    ATTACH_VOLUME_OPERATION_KIND, CreateVolumeRequest, MountVolumeRequest, PublicVolume,
    PublicVolumeAttachment, PublicVolumeId, SandboxCreateMounts, UNUSED_VOLUME_EXPIRY, VolumeApi,
    VolumeApiError, VolumeAttachTerminalError, VolumeLifetime, VolumeState, mount_paths_overlap,
    policy,
};
use crate::{
    IdempotencyKey, OperationId, OperationState, OperationTargetType, PublicSandboxId,
    SandboxLifecycleState, SandboxOperationResponse,
};

/// A sandbox as the fake sees it.
#[derive(Clone, Debug, PartialEq)]
pub struct FakeSandbox {
    pub tenant_id: String,
    pub state: SandboxLifecycleState,
    /// Whether the sandbox's runtime can attach a volume while it runs.
    pub live_attach: bool,
}

/// Evidence for the entire lifetime of a failed first attachment.
#[derive(Clone, Copy, Debug)]
pub struct FakeVolumeCleanupEvidence {
    pub disconnected: bool,
    pub never_exposed_to_workload: bool,
}

/// A mount operation as `GET /v1/operations/{id}` would report it.
#[derive(Clone, Debug, PartialEq)]
pub struct FakeMountOperation {
    pub id: OperationId,
    pub tenant_id: String,
    pub sandbox_id: PublicSandboxId,
    pub volume_id: PublicVolumeId,
    pub path: String,
    /// Admission audit data, not a reusable grant or part of the public operation.
    pub policy_decision: policy::Decision,
    pub state: OperationState,
    pub terminal_error: Option<VolumeAttachTerminalError>,
    pub created_at: time::OffsetDateTime,
    pub completed_at: Option<time::OffsetDateTime>,
}

impl FakeMountOperation {
    /// The operation record's JSON, in the shape of
    /// [`crate::PublicOperationRecord`]. JSON rather than that type because
    /// [`ATTACH_VOLUME_OPERATION_KIND`] is not an [`crate::OperationKind`]
    /// yet; see that constant.
    pub fn record_json(&self) -> serde_json::Value {
        let rfc3339 = |at: time::OffsetDateTime| {
            at.format(&time::format_description::well_known::Rfc3339)
                .expect("an in-range UTC time formats as RFC 3339")
        };
        let updated_at = self.completed_at.unwrap_or(self.created_at);
        serde_json::json!({
            "id": self.id,
            "kind": ATTACH_VOLUME_OPERATION_KIND,
            "state": self.state,
            "target_type": OperationTargetType::Volume,
            "target_id": self.volume_id,
            "progress_message": "",
            "terminal_error_code": self
                .terminal_error
                .as_ref()
                .map(|_| VolumeAttachTerminalError::terminal_error_code()),
            "terminal_error": self.terminal_error,
            "result": null,
            "created_at": rfc3339(self.created_at),
            "started_at": rfc3339(self.created_at),
            "completed_at": self.completed_at.map(rfc3339),
            "updated_at": rfc3339(updated_at),
        })
    }
}

#[derive(Debug)]
struct State {
    now: time::OffsetDateTime,
    storage_unavailable: bool,
    sandboxes: BTreeMap<PublicSandboxId, FakeSandbox>,
    volumes: BTreeMap<PublicVolumeId, PublicVolume>,
    operations: BTreeMap<OperationId, FakeMountOperation>,
    fenced_targets: BTreeMap<OperationId, PublicVolumeAttachment>,
    creates: BTreeMap<(String, IdempotencyKey), (CreateVolumeRequest, PublicVolume)>,
    #[allow(clippy::type_complexity)]
    mounts: BTreeMap<
        (String, IdempotencyKey),
        (
            PublicSandboxId,
            MountVolumeRequest,
            SandboxOperationResponse,
        ),
    >,
}

/// See the [module documentation](self).
#[derive(Debug)]
pub struct InMemoryVolumeApi<P = policy::NoRules> {
    policy: P,
    protected_paths: Vec<String>,
    state: Mutex<State>,
}

impl InMemoryVolumeApi {
    /// An empty fake whose clock reads `now`.
    pub fn new(now: time::OffsetDateTime) -> Self {
        Self {
            policy: policy::NoRules,
            protected_paths: Vec::new(),
            state: Mutex::new(State {
                now,
                storage_unavailable: false,
                sandboxes: BTreeMap::new(),
                volumes: BTreeMap::new(),
                operations: BTreeMap::new(),
                fenced_targets: BTreeMap::new(),
                creates: BTreeMap::new(),
                mounts: BTreeMap::new(),
            }),
        }
    }
}

impl<P: policy::Evaluator> InMemoryVolumeApi<P> {
    pub fn with_policy<Q: policy::Evaluator>(self, policy: Q) -> InMemoryVolumeApi<Q> {
        InMemoryVolumeApi {
            policy,
            protected_paths: self.protected_paths,
            state: self.state,
        }
    }

    pub fn with_protected_paths(mut self, paths: Vec<String>) -> Self {
        self.protected_paths = paths;
        self
    }

    /// Read-only admission for a new sandbox, not a live attach. No
    /// reservation or operation is created by checking a list.
    pub fn validate_create_mounts(
        &self,
        tenant_id: &str,
        sandbox_id: PublicSandboxId,
        request: &SandboxCreateMounts,
    ) -> Result<(), VolumeApiError> {
        if request.mounts.is_empty() {
            return Ok(());
        }
        request.validate(&self.protected_paths)?;
        let state = self.lock();
        state.available()?;
        for mount in &request.mounts {
            let id = mount.volume_id.ok_or(VolumeApiError::MissingVolumeId)?;
            if !matches!(state.volume(tenant_id, id)?.state, VolumeState::Available) {
                return Err(VolumeApiError::VolumeInUse);
            }
            state.check_target(sandbox_id, &mount.path)?;
        }
        // TODO: Once a create operation exists, record each allowed decision on it.
        for mount in &request.mounts {
            self.check_policy(tenant_id, sandbox_id, mount, policy::Context::SandboxCreate)?;
        }
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn operation_count(&self) -> usize {
        self.lock().operations.len()
    }

    fn check_policy(
        &self,
        tenant_id: &str,
        sandbox_id: PublicSandboxId,
        mount: &MountVolumeRequest,
        context: policy::Context,
    ) -> Result<policy::Decision, VolumeApiError> {
        let decision = self
            .policy
            .evaluate(
                policy::Subject {
                    tenant_id,
                    sandbox_id,
                    verified_principal: None,
                },
                policy::Action::Mount {
                    access: mount.access,
                },
                policy::Resource {
                    volume_id: mount.volume_id.ok_or(VolumeApiError::MissingVolumeId)?,
                    path: &mount.path,
                    subpath: mount.subpath.as_deref(),
                },
                context,
            )
            .map_err(|_| VolumeApiError::PolicyUnavailable)?;
        match decision.outcome {
            policy::Outcome::Allow => Ok(decision),
            policy::Outcome::Deny => Err(VolumeApiError::PolicyDenied {
                rule_id: decision.rule_id,
                policy_version: decision.policy_version,
            }),
            policy::Outcome::AskUser => Err(VolumeApiError::ApprovalRequired {
                rule_id: decision.rule_id,
                policy_version: decision.policy_version,
            }),
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .expect("a test panicked while it held the fake's lock")
    }

    pub fn set_now(&self, now: time::OffsetDateTime) {
        self.lock().now = now;
    }

    /// While set, calls requiring volume storage fail with [`VolumeApiError::StorageUnavailable`].
    pub fn set_storage_unavailable(&self, unavailable: bool) {
        self.lock().storage_unavailable = unavailable;
    }

    /// Adds or replaces a sandbox.
    pub fn put_sandbox(&self, sandbox_id: PublicSandboxId, sandbox: FakeSandbox) {
        self.lock().sandboxes.insert(sandbox_id, sandbox);
    }

    /// The mount operation `operation_id`, if `tenant_id` can see it.
    pub fn operation(
        &self,
        tenant_id: &str,
        operation_id: OperationId,
    ) -> Option<FakeMountOperation> {
        self.lock()
            .operations
            .get(&operation_id)
            .filter(|operation| operation.tenant_id == tenant_id)
            .cloned()
    }

    /// Completes a mount from the node's report. A nonempty target is
    /// detected before connection. Only a first mount that may have exposed
    /// the disk can leave the volume failed bound.
    pub fn finish_mount(
        &self,
        operation_id: OperationId,
        outcome: Result<(), VolumeFailureReason>,
    ) -> bool {
        let mut state = self.lock();
        let now = state.now;
        let Some(operation) = state
            .operations
            .get_mut(&operation_id)
            .filter(|operation| matches!(operation.state, OperationState::Running))
        else {
            return false;
        };
        operation.completed_at = Some(now);
        let volume_id = operation.volume_id;
        match outcome {
            Ok(()) => operation.state = OperationState::Succeeded,
            Err(reason) => {
                operation.state = OperationState::Failed;
                operation.terminal_error =
                    Some(VolumeAttachTerminalError::new(reason, &operation.path));
            }
        }
        let State {
            volumes,
            fenced_targets,
            ..
        } = &mut *state;
        let volume = volumes
            .get_mut(&volume_id)
            .expect("a running mount's volume cannot be deleted");
        volume.state = match outcome {
            Ok(()) => VolumeState::Attached,
            Err(reason) if volume.attachments.len() > 1 => {
                // Only one mount can be pending. Earlier mounts keep the disk
                // attached; a failed target is not necessarily unmounted.
                let pending = volume.attachments.pop().expect("pending target");
                if reason != VolumeFailureReason::PathNotEmpty {
                    fenced_targets.insert(operation_id, pending);
                }
                VolumeState::Attached
            }
            Err(VolumeFailureReason::PathNotEmpty) => {
                volume.attachments.clear();
                VolumeState::Available
            }
            Err(reason) => {
                volume.failure_reason = Some(reason.into());
                VolumeState::FailedBound
            }
        };
        true
    }

    /// Report a confirmed unmount for this attempt only. A later attempt
    /// at the same path has its own fence.
    pub fn confirm_target_unmounted(&self, operation_id: OperationId) -> bool {
        self.lock().fenced_targets.remove(&operation_id).is_some()
    }

    /// Release a failed first attachment only when the device was never
    /// exposed and is now disconnected. Cleanup does not renew the lease.
    pub fn recover_failed_mount(
        &self,
        operation_id: OperationId,
        proof: FakeVolumeCleanupEvidence,
    ) -> bool {
        if !proof.disconnected || !proof.never_exposed_to_workload {
            return false;
        }
        let mut state = self.lock();
        let now = state.now;
        let Some(volume) = state.volumes.values_mut().find(|volume| {
            matches!(volume.state, VolumeState::FailedBound)
                && volume.latest_operation_id == Some(operation_id)
        }) else {
            return false;
        };
        if now >= volume.created_at + UNUSED_VOLUME_EXPIRY {
            let id = volume.id;
            state.volumes.remove(&id);
        } else {
            volume.attachments.clear();
            volume.failure_reason = None;
            volume.state = VolumeState::Available;
        }
        true
    }
}

impl State {
    fn check_target(&self, sandbox_id: PublicSandboxId, path: &str) -> Result<(), VolumeApiError> {
        let overlaps = self
            .volumes
            .values()
            .flat_map(|volume| &volume.attachments)
            .chain(self.fenced_targets.values())
            .any(|attachment| {
                attachment.sandbox_id == sandbox_id && mount_paths_overlap(&attachment.path, path)
            });
        if overlaps {
            return Err(VolumeApiError::PathOverlap);
        }
        Ok(())
    }

    fn available(&self) -> Result<(), VolumeApiError> {
        if self.storage_unavailable {
            return Err(VolumeApiError::StorageUnavailable);
        }
        Ok(())
    }

    /// The tenant's volume, unless it has expired: an `available` volume
    /// with no attachment lives [`UNUSED_VOLUME_EXPIRY`] after creation.
    fn volume(
        &self,
        tenant_id: &str,
        volume_id: PublicVolumeId,
    ) -> Result<&PublicVolume, VolumeApiError> {
        self.volumes
            .get(&volume_id)
            .filter(|volume| volume.tenant_id == tenant_id)
            .filter(|volume| {
                !(matches!(volume.state, VolumeState::Available)
                    && volume.attachments.is_empty()
                    && self.now >= volume.created_at + UNUSED_VOLUME_EXPIRY)
            })
            .ok_or(VolumeApiError::NotFound)
    }
}

impl<P: policy::Evaluator> VolumeApi for InMemoryVolumeApi<P> {
    async fn create_volume(
        &self,
        tenant_id: &str,
        owner_header_user: Option<&str>,
        idempotency_key: &IdempotencyKey,
        request: CreateVolumeRequest,
    ) -> Result<PublicVolume, VolumeApiError> {
        if request.limit_mib == 0 {
            return Err(VolumeApiError::InvalidSize);
        }
        let mut state = self.lock();
        state.available()?;
        let scope = (tenant_id.to_string(), idempotency_key.clone());
        if let Some((original, volume)) = state.creates.get(&scope) {
            return if *original == request {
                Ok(volume.clone())
            } else {
                Err(VolumeApiError::IdempotencyConflict)
            };
        }
        let volume = PublicVolume {
            id: PublicVolumeId::new(),
            tenant_id: tenant_id.to_string(),
            created_by: owner_header_user.map(str::to_owned),
            limit_mib: request.limit_mib,
            lifetime: VolumeLifetime::Sandbox,
            state: VolumeState::Available,
            failure_reason: None,
            created_at: state.now,
            attachments: Vec::new(),
            latest_operation_id: None,
        };
        state.volumes.insert(volume.id, volume.clone());
        state.creates.insert(scope, (request, volume.clone()));
        Ok(volume)
    }

    async fn get_volume(
        &self,
        tenant_id: &str,
        volume_id: PublicVolumeId,
    ) -> Result<PublicVolume, VolumeApiError> {
        let state = self.lock();
        state.available()?;
        state.volume(tenant_id, volume_id).cloned()
    }

    async fn delete_volume(
        &self,
        tenant_id: &str,
        volume_id: PublicVolumeId,
    ) -> Result<(), VolumeApiError> {
        let mut state = self.lock();
        state.available()?;
        if !matches!(
            state.volume(tenant_id, volume_id)?.state,
            VolumeState::Available
        ) {
            return Err(VolumeApiError::VolumeInUse);
        }
        state.volumes.remove(&volume_id);
        Ok(())
    }

    async fn mount_volume(
        &self,
        tenant_id: &str,
        idempotency_key: &IdempotencyKey,
        sandbox_id: PublicSandboxId,
        request: MountVolumeRequest,
    ) -> Result<SandboxOperationResponse, VolumeApiError> {
        let mut state = self.lock();
        state.available()?;
        let scope = (tenant_id.to_string(), idempotency_key.clone());
        if let Some((original_sandbox, original, response)) = state.mounts.get(&scope) {
            return if (*original_sandbox, original) == (sandbox_id, &request) {
                Ok(response.clone())
            } else {
                Err(VolumeApiError::IdempotencyConflict)
            };
        }
        let volume_id = request.validate(&self.protected_paths)?;
        let sandbox = state
            .sandboxes
            .get(&sandbox_id)
            .filter(|sandbox| sandbox.tenant_id == tenant_id)
            .ok_or(VolumeApiError::NotFound)?;
        let volume = state.volume(tenant_id, volume_id)?;
        if !matches!(sandbox.state, SandboxLifecycleState::Running) {
            return Err(VolumeApiError::SandboxNotRunning);
        }
        if !sandbox.live_attach {
            return Err(VolumeApiError::LiveAttachUnsupported);
        }
        let same_sandbox = matches!(volume.state, VolumeState::Attached)
            && volume
                .attachments
                .first()
                .is_some_and(|attachment| attachment.sandbox_id == sandbox_id);
        if !matches!(volume.state, VolumeState::Available) && !same_sandbox {
            return Err(VolumeApiError::VolumeInUse);
        }
        state.check_target(sandbox_id, &request.path)?;
        let policy_decision =
            self.check_policy(tenant_id, sandbox_id, &request, policy::Context::LiveMount)?;

        let operation_id = OperationId::new();
        let now = state.now;
        let volume = state
            .volumes
            .get_mut(&volume_id)
            .expect("looked up above under the same lock");
        volume.state = VolumeState::Attaching;
        volume.latest_operation_id = Some(operation_id);
        volume.attachments.push(PublicVolumeAttachment {
            sandbox_id,
            path: request.path.clone(),
            subpath: request.subpath.clone(),
            access: request.access,
            operation_id,
        });
        state.operations.insert(
            operation_id,
            FakeMountOperation {
                id: operation_id,
                tenant_id: tenant_id.to_string(),
                sandbox_id,
                volume_id,
                path: request.path.clone(),
                policy_decision,
                state: OperationState::Running,
                terminal_error: None,
                created_at: now,
                completed_at: None,
            },
        );
        let response = SandboxOperationResponse {
            operation_id,
            sandbox_id,
            operation: None,
        };
        state
            .mounts
            .insert(scope, (sandbox_id, request, response.clone()));
        Ok(response)
    }
}
