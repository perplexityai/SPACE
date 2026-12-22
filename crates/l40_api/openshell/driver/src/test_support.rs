//! An in-memory SPACE native API for lifecycle tests.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use pplx_space_net_common::NetworkPolicyV1;
use pplx_space_public_api::{
    CreateSandboxRequest, IdempotencyKey, OperationId, OperationKind, OperationState, PageCursor,
    PublicErrorCode, PublicOperationRecord, PublicPage, PublicSandbox, PublicSandboxId,
    PublicSandboxMetadata, SandboxLifecycleState, SandboxOperationResponse, SandboxResources,
};
use time::OffsetDateTime;

use crate::binding::{Binding, OpenShellSandboxId};
use crate::space_api::{AcceptedDelete, SpaceApi, SpaceApiError};

/// A binding for `sandbox_id` named `agent-box` in workspace `team-a`,
/// created from the template `seed`.
pub(crate) fn binding(sandbox_id: &str) -> Binding {
    Binding::new(
        OpenShellSandboxId::parse(sandbox_id).unwrap(),
        "agent-box",
        "team-a",
        "seed".parse().unwrap(),
    )
    .unwrap()
}

/// A mutation the driver sent.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Mutation {
    Create {
        key: String,
        request: Box<CreateSandboxRequest>,
    },
    Delete {
        key: String,
        sandbox_id: PublicSandboxId,
    },
    SetNetworkPolicy {
        key: String,
        sandbox_id: PublicSandboxId,
        policy: Box<NetworkPolicyV1>,
    },
}

#[derive(Debug)]
struct State {
    sandboxes: Vec<PublicSandbox>,
    operations: HashMap<OperationId, PublicOperationRecord>,
    /// Request fingerprint and response recorded for each idempotency key.
    replays: HashMap<String, (String, SandboxOperationResponse)>,
    mutations: Vec<Mutation>,
    clock: OffsetDateTime,
    page_size: usize,
    unavailable: bool,
    fail_next_sandbox_read: bool,
    create_capacity: bool,
    held_creates: Vec<(OperationId, PublicSandbox)>,
    hold_creates: bool,
    strand_creates: bool,
    /// Creates the driver sent that have not reached SPACE.
    stranded_creates: Vec<(IdempotencyKey, CreateSandboxRequest)>,
    lost_create_responses: usize,
    refuse_creates: bool,
    failing_deletes: usize,
    hold_deletes: bool,
    held_deletes: Vec<(OperationId, PublicSandboxId)>,
    /// Pages a listing may still return before it fails.
    list_pages_before_failure: Option<usize>,
    /// Listings started, counted by their first page.
    listings: usize,
    stalled: bool,
    /// Keeps the next listing's answer back until it is released.
    late_listing: Option<Arc<tokio::sync::Notify>>,
}

/// A listing answer [`FakeSpace`] is keeping back.
pub(crate) struct LateListing(Arc<tokio::sync::Notify>);

impl LateListing {
    /// Lets the answer through, as it was when the listing was read.
    pub(crate) fn release(self) {
        self.0.notify_one();
    }
}

/// Behaves like the SPACE control plane for the calls the driver makes:
/// idempotency-key replay, create operations that settle after acceptance,
/// cursor paging, deletes that leave nothing readable and deletes that cancel
/// an accepted create.
#[derive(Debug, Clone)]
pub(crate) struct FakeSpace(Arc<Mutex<State>>);

impl FakeSpace {
    pub(crate) fn new() -> Self {
        Self(Arc::new(Mutex::new(State {
            sandboxes: Vec::new(),
            operations: HashMap::new(),
            replays: HashMap::new(),
            mutations: Vec::new(),
            clock: OffsetDateTime::UNIX_EPOCH,
            page_size: 2,
            unavailable: false,
            fail_next_sandbox_read: false,
            create_capacity: true,
            held_creates: Vec::new(),
            hold_creates: false,
            strand_creates: false,
            stranded_creates: Vec::new(),
            lost_create_responses: 0,
            refuse_creates: false,
            failing_deletes: 0,
            hold_deletes: false,
            held_deletes: Vec::new(),
            list_pages_before_failure: None,
            listings: 0,
            stalled: false,
            late_listing: None,
        })))
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.0.lock().unwrap()
    }

    pub(crate) fn api(&self) -> Arc<dyn SpaceApi> {
        Arc::new(self.clone())
    }

    pub(crate) fn mutations(&self) -> Vec<Mutation> {
        self.state().mutations.clone()
    }

    pub(crate) fn sandboxes(&self) -> Vec<PublicSandbox> {
        self.state().sandboxes.clone()
    }

    /// The idempotency keys of the deletes the driver sent, in order.
    pub(crate) fn delete_keys(&self) -> Vec<String> {
        self.mutations()
            .into_iter()
            .filter_map(|mutation| match mutation {
                Mutation::Delete { key, .. } => Some(key),
                Mutation::Create { .. } | Mutation::SetNetworkPolicy { .. } => None,
            })
            .collect()
    }

    /// The create requests the driver sent, in order.
    pub(crate) fn create_requests(&self) -> Vec<CreateSandboxRequest> {
        self.mutations()
            .into_iter()
            .filter_map(|mutation| match mutation {
                Mutation::Create { request, .. } => Some(*request),
                Mutation::Delete { .. } | Mutation::SetNetworkPolicy { .. } => None,
            })
            .collect()
    }

    /// The network policies the driver set, in order.
    pub(crate) fn network_policies(&self) -> Vec<(PublicSandboxId, NetworkPolicyV1)> {
        self.mutations()
            .into_iter()
            .filter_map(|mutation| match mutation {
                Mutation::SetNetworkPolicy {
                    sandbox_id, policy, ..
                } => Some((sandbox_id, *policy)),
                Mutation::Create { .. } | Mutation::Delete { .. } => None,
            })
            .collect()
    }

    /// How many listings the driver has started.
    pub(crate) fn listings(&self) -> usize {
        self.state().listings
    }

    pub(crate) fn lose_create_responses(&self, count: usize) {
        self.state().lost_create_responses = count;
    }

    pub(crate) fn refuse_creates(&self) {
        self.state().refuse_creates = true;
    }

    pub(crate) fn expire_keys(&self) {
        self.state().replays.clear();
    }

    pub(crate) fn fail_next_sandbox_read(&self) {
        self.state().fail_next_sandbox_read = true;
    }

    /// Makes reads never answer, as a control plane that accepts the request
    /// and goes quiet does.
    pub(crate) fn stall_reads(&self) {
        self.state().stalled = true;
    }

    /// Reads the next listing at once and keeps its answer back until the
    /// returned handle releases it, as a slow response does.
    pub(crate) fn delay_next_listing(&self) -> LateListing {
        let gate = Arc::new(tokio::sync::Notify::new());
        self.state().late_listing = Some(gate.clone());
        LateListing(gate)
    }

    async fn stall_if_asked(&self) {
        let stalled = self.state().stalled;
        if stalled {
            std::future::pending::<()>().await;
        }
    }

    /// Replaces a sandbox's metadata without going through the driver.
    pub(crate) fn set_metadata(&self, id: PublicSandboxId, metadata: PublicSandboxMetadata) {
        let mut state = self.state();
        let sandbox = state
            .sandboxes
            .iter_mut()
            .find(|sandbox| sandbox.id == id)
            .expect("sandbox exists");
        sandbox.metadata = metadata;
    }

    /// Makes every call fail the way an unreachable control plane does.
    pub(crate) fn set_unavailable(&self, unavailable: bool) {
        self.state().unavailable = unavailable;
    }

    /// Makes creates fail for lack of capacity.
    pub(crate) fn exhaust_capacity(&self) {
        self.state().create_capacity = false;
    }

    /// Accepts creates without making the sandbox readable until
    /// [`Self::finish_creates`].
    pub(crate) fn hold_creates(&self) {
        self.state().hold_creates = true;
    }

    /// Keeps creates in transit: the driver gets no answer, and SPACE sees
    /// nothing until [`Self::deliver_stranded_creates`].
    pub(crate) fn strand_creates(&self) {
        self.state().strand_creates = true;
    }

    /// Lets the creates kept in transit reach SPACE, whose answers nobody is
    /// left to read.
    pub(crate) fn deliver_stranded_creates(&self) {
        let mut state = self.state();
        state.strand_creates = false;
        for (key, request) in std::mem::take(&mut state.stranded_creates) {
            let _unread = state.admit_create(&key, &request);
        }
    }

    pub(crate) fn finish_creates(&self) {
        let mut state = self.state();
        state.hold_creates = false;
        for (operation_id, sandbox) in std::mem::take(&mut state.held_creates) {
            state.sandboxes.push(sandbox);
            if let Some(operation) = state.operations.get_mut(&operation_id) {
                operation.state = OperationState::Succeeded;
            }
        }
    }

    /// Makes the next `count` delete operations end as failed, leaving the
    /// sandbox in place.
    pub(crate) fn fail_deletes(&self, count: usize) {
        self.state().failing_deletes = count;
    }

    /// Accepts deletes but leaves the sandbox in `deleting` until
    /// [`Self::finish_deletes`].
    pub(crate) fn hold_deletes(&self) {
        self.state().hold_deletes = true;
    }

    /// Reports the held delete operations as succeeded while their sandboxes
    /// are still readable, as SPACE does before a deleted sandbox disappears.
    pub(crate) fn succeed_held_delete_operations(&self) {
        let mut state = self.state();
        let held: Vec<OperationId> = state.held_deletes.iter().map(|(id, _)| *id).collect();
        for operation_id in held {
            if let Some(operation) = state.operations.get_mut(&operation_id) {
                operation.state = OperationState::Succeeded;
            }
        }
    }

    pub(crate) fn finish_deletes(&self) {
        let mut state = self.state();
        state.hold_deletes = false;
        for (operation_id, sandbox_id) in std::mem::take(&mut state.held_deletes) {
            state.sandboxes.retain(|sandbox| sandbox.id != sandbox_id);
            if let Some(operation) = state.operations.get_mut(&operation_id) {
                operation.state = OperationState::Succeeded;
            }
        }
    }

    /// Makes a listing fail after returning `pages` pages.
    pub(crate) fn fail_listing_after(&self, pages: usize) {
        self.state().list_pages_before_failure = Some(pages);
    }

    pub(crate) fn set_state(&self, id: PublicSandboxId, lifecycle: SandboxLifecycleState) {
        let mut state = self.state();
        let sandbox = state
            .sandboxes
            .iter_mut()
            .find(|sandbox| sandbox.id == id)
            .expect("sandbox exists");
        sandbox.state = lifecycle;
    }

    /// Removes a sandbox without going through the driver.
    pub(crate) fn remove(&self, id: PublicSandboxId) {
        self.state().sandboxes.retain(|sandbox| sandbox.id != id);
    }

    /// Adds a running sandbox that some other caller, or an earlier driver,
    /// created.
    pub(crate) fn insert(&self, metadata: PublicSandboxMetadata) -> PublicSandboxId {
        let mut state = self.state();
        let sandbox = state.new_sandbox(metadata);
        let id = sandbox.id;
        state.sandboxes.push(sandbox);
        id
    }
}

impl State {
    fn tick(&mut self) -> OffsetDateTime {
        self.clock += time::Duration::seconds(1);
        self.clock
    }

    fn new_sandbox(&mut self, metadata: PublicSandboxMetadata) -> PublicSandbox {
        let now = self.tick();
        PublicSandbox {
            id: PublicSandboxId::new(),
            name: None,
            state: SandboxLifecycleState::Running,
            failure_code: None,
            conditions: Vec::new(),
            template: None,
            template_digest: None,
            resources: SandboxResources {
                vcpu: None,
                memory_mib: None,
                disk_mib: None,
            },
            metadata,
            expires_at: None,
            idle_timeout: None,
            idle_action: None,
            created_at: now,
            updated_at: now,
        }
    }

    fn new_operation(
        &mut self,
        kind: OperationKind,
        state: OperationState,
        code: Option<PublicErrorCode>,
    ) -> OperationId {
        let now = self.tick();
        let id = OperationId::new();
        self.operations.insert(
            id,
            PublicOperationRecord {
                id,
                kind,
                state,
                target_type: None,
                target_id: None,
                progress_message: String::new(),
                terminal_error_code: code,
                terminal_error: None,
                result: None,
                created_at: now,
                started_at: None,
                completed_at: None,
                updated_at: now,
            },
        );
        id
    }

    fn check_available(&self) -> Result<(), SpaceApiError> {
        if self.unavailable {
            return Err(refused(503, PublicErrorCode::ServiceUnavailable, true));
        }
        Ok(())
    }

    /// What SPACE does with a create that reaches it.
    fn admit_create(
        &mut self,
        key: &IdempotencyKey,
        request: &CreateSandboxRequest,
    ) -> Result<SandboxOperationResponse, SpaceApiError> {
        let fingerprint = create_fingerprint(request);
        if let Some(replayed) = self.replay(key, &fingerprint) {
            return replayed;
        }
        if self.refuse_creates {
            return Err(refused(503, PublicErrorCode::ServiceUnavailable, true));
        }
        let sandbox = self.new_sandbox(request.metadata.clone());
        let sandbox_id = sandbox.id;
        let operation_id = if !self.create_capacity {
            self.new_operation(
                OperationKind::CreateSandbox,
                OperationState::Failed,
                Some(PublicErrorCode::CapacityUnavailable),
            )
        } else if self.hold_creates {
            let id =
                self.new_operation(OperationKind::CreateSandbox, OperationState::Running, None);
            self.held_creates.push((id, sandbox));
            id
        } else {
            self.sandboxes.push(sandbox);
            self.new_operation(
                OperationKind::CreateSandbox,
                OperationState::Succeeded,
                None,
            )
        };
        let response = SandboxOperationResponse {
            operation_id,
            sandbox_id,
            operation: None,
        };
        self.replays
            .insert(key.as_str().to_owned(), (fingerprint, response.clone()));
        Ok(response)
    }

    /// Answers a repeated key the way SPACE does: the first response for the
    /// same request, a conflict for a different one.
    fn replay(
        &self,
        key: &IdempotencyKey,
        fingerprint: &str,
    ) -> Option<Result<SandboxOperationResponse, SpaceApiError>> {
        let (recorded, response) = self.replays.get(key.as_str())?;
        Some(if recorded == fingerprint {
            Ok(response.clone())
        } else {
            Err(refused(409, PublicErrorCode::IdempotencyConflict, false))
        })
    }
}

fn create_fingerprint(request: &CreateSandboxRequest) -> String {
    format!("create {}", serde_json::to_string(request).unwrap())
}

fn refused(status: u16, code: PublicErrorCode, retryable: bool) -> SpaceApiError {
    SpaceApiError::Refused {
        status,
        message: format!("fake SPACE answered {}", code.as_str()),
        code,
        retryable,
    }
}

#[async_trait::async_trait]
impl SpaceApi for FakeSpace {
    async fn create_sandbox(
        &self,
        key: &IdempotencyKey,
        request: &CreateSandboxRequest,
    ) -> Result<SandboxOperationResponse, SpaceApiError> {
        let stranded = {
            let mut state = self.state();
            state.check_available()?;
            state.mutations.push(Mutation::Create {
                key: key.as_str().to_owned(),
                request: Box::new(request.clone()),
            });
            if state.strand_creates {
                state.stranded_creates.push((key.clone(), request.clone()));
            }
            state.strand_creates
        };
        if stranded {
            return std::future::pending().await;
        }
        let mut state = self.state();
        let lose_response = state.lost_create_responses > 0;
        state.lost_create_responses = state.lost_create_responses.saturating_sub(1);
        let answer = state.admit_create(key, request);
        if lose_response {
            Err(SpaceApiError::UnreadableResponse {
                status: 202,
                source: None,
            })
        } else {
            answer
        }
    }

    async fn lookup_create(
        &self,
        key: &IdempotencyKey,
        request: &CreateSandboxRequest,
    ) -> Result<Option<SandboxOperationResponse>, SpaceApiError> {
        let state = self.state();
        state.check_available()?;
        let fingerprint = create_fingerprint(request);
        state.replay(key, &fingerprint).transpose()
    }

    async fn get_sandbox(
        &self,
        id: PublicSandboxId,
    ) -> Result<Option<PublicSandbox>, SpaceApiError> {
        self.stall_if_asked().await;
        let mut state = self.state();
        if std::mem::take(&mut state.fail_next_sandbox_read) {
            return Err(refused(503, PublicErrorCode::ServiceUnavailable, true));
        }
        state.check_available()?;
        Ok(state
            .sandboxes
            .iter()
            .find(|sandbox| sandbox.id == id)
            .cloned())
    }

    async fn list_sandboxes(
        &self,
        cursor: Option<&PageCursor>,
    ) -> Result<PublicPage<PublicSandbox>, SpaceApiError> {
        self.stall_if_asked().await;
        let (page, late) = {
            let mut state = self.state();
            if cursor.is_none() {
                state.listings += 1;
            }
            state.check_available()?;
            match state.list_pages_before_failure.as_mut() {
                Some(0) => return Err(refused(503, PublicErrorCode::ServiceUnavailable, true)),
                Some(pages) => *pages -= 1,
                None => {}
            }
            let start = cursor.map_or(0, |cursor| cursor.as_str().parse::<usize>().unwrap());
            let end = (start + state.page_size).min(state.sandboxes.len());
            let page = PublicPage {
                data: state.sandboxes.get(start..end).unwrap_or_default().to_vec(),
                next_cursor: (end < state.sandboxes.len())
                    .then(|| PageCursor::parse(end.to_string()).unwrap()),
            };
            (page, state.late_listing.take())
        };
        if let Some(late) = late {
            late.notified().await;
        }
        Ok(page)
    }

    async fn set_network_policy(
        &self,
        key: &IdempotencyKey,
        id: PublicSandboxId,
        policy: &NetworkPolicyV1,
    ) -> Result<SandboxOperationResponse, SpaceApiError> {
        let mut state = self.state();
        state.check_available()?;
        state.mutations.push(Mutation::SetNetworkPolicy {
            key: key.as_str().to_owned(),
            sandbox_id: id,
            policy: Box::new(policy.clone()),
        });
        if !state.sandboxes.iter().any(|sandbox| sandbox.id == id) {
            return Err(refused(404, PublicErrorCode::NotFound, false));
        }
        let operation_id = state.new_operation(
            OperationKind::UpdateSandbox,
            OperationState::Succeeded,
            None,
        );
        Ok(SandboxOperationResponse {
            operation_id,
            sandbox_id: id,
            operation: None,
        })
    }

    async fn delete_sandbox(
        &self,
        key: &IdempotencyKey,
        id: PublicSandboxId,
    ) -> Result<Option<AcceptedDelete>, SpaceApiError> {
        let mut state = self.state();
        state.check_available()?;
        state.mutations.push(Mutation::Delete {
            key: key.as_str().to_owned(),
            sandbox_id: id,
        });
        let fingerprint = format!("delete {id}");
        if let Some(replayed) = state.replay(key, &fingerprint) {
            return replayed.map(|response| {
                Some(AcceptedDelete {
                    response,
                    replayed: true,
                })
            });
        }
        let held_create = state
            .held_creates
            .iter()
            .position(|(_, sandbox)| sandbox.id == id);
        if held_create.is_none() && !state.sandboxes.iter().any(|sandbox| sandbox.id == id) {
            return Ok(None);
        }
        let operation_id = if let Some(held_create) = held_create {
            // A SPACE delete cancels, or waits for, an accepted create that has
            // not finished. This one cancels.
            let (create_operation, _) = state.held_creates.remove(held_create);
            if let Some(operation) = state.operations.get_mut(&create_operation) {
                operation.state = OperationState::Canceled;
            }
            state.new_operation(
                OperationKind::DeleteSandbox,
                OperationState::Succeeded,
                None,
            )
        } else if state.failing_deletes > 0 {
            state.failing_deletes -= 1;
            state.new_operation(
                OperationKind::DeleteSandbox,
                OperationState::Failed,
                Some(PublicErrorCode::OperationFailed),
            )
        } else if state.hold_deletes {
            if let Some(sandbox) = state.sandboxes.iter_mut().find(|sandbox| sandbox.id == id) {
                sandbox.state = SandboxLifecycleState::Deleting;
            }
            let operation_id =
                state.new_operation(OperationKind::DeleteSandbox, OperationState::Running, None);
            state.held_deletes.push((operation_id, id));
            operation_id
        } else {
            state.sandboxes.retain(|sandbox| sandbox.id != id);
            state.new_operation(
                OperationKind::DeleteSandbox,
                OperationState::Succeeded,
                None,
            )
        };
        let response = SandboxOperationResponse {
            operation_id,
            sandbox_id: id,
            operation: None,
        };
        state
            .replays
            .insert(key.as_str().to_owned(), (fingerprint, response.clone()));
        Ok(Some(AcceptedDelete {
            response,
            replayed: false,
        }))
    }

    async fn get_operation(&self, id: OperationId) -> Result<PublicOperationRecord, SpaceApiError> {
        self.stall_if_asked().await;
        let state = self.state();
        state.check_available()?;
        state
            .operations
            .get(&id)
            .cloned()
            .ok_or_else(|| refused(404, PublicErrorCode::NotFound, false))
    }
}
