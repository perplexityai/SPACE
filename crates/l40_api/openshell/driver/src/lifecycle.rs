//! Sandbox lifecycle against the SPACE native API.
//!
//! SPACE is the source of truth. Each OpenShell sandbox maps to one SPACE
//! sandbox whose metadata records the pairing (see [`crate::binding`]), and
//! every mutation carries an idempotency key derived from the OpenShell
//! sandbox ID, so a repeated request resolves to the sandbox or operation the
//! first one produced. The driver keeps only a cache of the pairings and
//! rebuilds it by listing SPACE; rebuilding never creates or deletes anything.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use pplx_space_execution_spec::RuntimeKind;
use pplx_space_net_common::NetworkPolicyV1;
use pplx_space_public_api::{
    CreateSandboxRequest, IdempotencyKey, OperationId, OperationState, PublicErrorCode,
    PublicOperationRecord, PublicSandbox, PublicSandboxId, SandboxLifecycleState,
    SandboxOperationResponse,
};
use pplx_space_template_model::TemplateReference;
use tokio::time::Instant;

use crate::binding::{
    Binding, BindingIndex, BoundSandbox, IndexedBinding, OpenShellSandboxId, bound_sandboxes,
};
use crate::space_api::{SpaceApi, SpaceApiError};

/// Upper bound on pages read for one listing, so a cursor that never ends
/// cannot hold a request open.
const MAX_LIST_PAGES: usize = 1_000;
/// How many failed delete operations one `DeleteSandbox` call follows before
/// giving up.
const MAX_DELETE_OPERATIONS: usize = 5;

/// How long lifecycle calls wait on SPACE operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LifecycleTiming {
    /// Pause between two reads of an operation or sandbox that is not settled.
    pub poll_interval: Duration,
    /// Longest wait for an accepted create to produce a readable sandbox.
    pub create_deadline: Duration,
    /// Longest wait for an accepted delete to release the sandbox.
    pub delete_deadline: Duration,
}

impl Default for LifecycleTiming {
    fn default() -> Self {
        Self {
            poll_interval: Duration::from_millis(500),
            create_deadline: Duration::from_secs(120),
            delete_deadline: Duration::from_secs(120),
        }
    }
}

/// A validated request to create the SPACE sandbox for an OpenShell sandbox.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateSandbox {
    pub binding: Binding,
    pub template: TemplateReference,
}

/// SPACE's sandbox inventory could not be read in full.
#[derive(Debug, thiserror::Error)]
pub enum InventoryError {
    #[error("failed to read sandboxes from SPACE")]
    Space(#[from] SpaceApiError),
    #[error("SPACE sandbox listing did not end within {MAX_LIST_PAGES} pages")]
    ListingDidNotEnd,
}

#[derive(Debug, thiserror::Error)]
pub enum CreateError {
    #[error(transparent)]
    Inventory(#[from] InventoryError),
    /// The OpenShell sandbox ID is already in use for a sandbox with a
    /// different name, workspace, owner or template.
    #[error("OpenShell sandbox {sandbox_id} already exists with a different definition")]
    Conflict { sandbox_id: OpenShellSandboxId },
    /// The sandbox this ID was bound to is deleted or being deleted. The
    /// driver does not replace it.
    #[error("SPACE sandbox {space_id} for OpenShell sandbox {sandbox_id} no longer exists")]
    BoundSandboxGone {
        sandbox_id: OpenShellSandboxId,
        space_id: PublicSandboxId,
    },
    #[error("SPACE did not accept the sandbox create")]
    Space(#[source] SpaceApiError),
    #[error("SPACE create operation {operation_id} ended as {state}")]
    OperationFailed {
        operation_id: OperationId,
        state: OperationState,
        code: Option<PublicErrorCode>,
    },
    #[error("SPACE sandbox {space_id} was not readable {waited:?} after its create was accepted")]
    TimedOut {
        space_id: PublicSandboxId,
        waited: Duration,
    },
    /// SPACE returned a sandbox that does not carry the binding the driver
    /// sent, so the driver could not find it again after a restart.
    #[error("SPACE sandbox {space_id} does not carry the requested OpenShell binding")]
    BindingNotRecorded { space_id: PublicSandboxId },
}

#[derive(Debug, thiserror::Error)]
pub enum DeleteError {
    #[error(transparent)]
    Inventory(#[from] InventoryError),
    #[error("SPACE did not accept the sandbox delete")]
    Space(#[source] SpaceApiError),
    #[error("SPACE delete operation {operation_id} ended as {state}")]
    OperationFailed {
        operation_id: OperationId,
        state: OperationState,
        code: Option<PublicErrorCode>,
    },
    #[error("SPACE sandbox {space_id} was not released {waited:?} after its delete was accepted")]
    TimedOut {
        space_id: PublicSandboxId,
        waited: Duration,
    },
}

/// What a delete found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeleteOutcome {
    /// SPACE deleted the sandbox and released its VM.
    Released,
    /// The driver knew the sandbox, and SPACE had already removed it.
    AlreadyGone,
    /// No SPACE sandbox is bound to the OpenShell sandbox ID.
    NotBound,
}

/// Sandbox lifecycle operations and the cache of ID pairings they share.
#[derive(Debug)]
pub struct SandboxLifecycle {
    api: Arc<dyn SpaceApi>,
    timing: LifecycleTiming,
    index: Mutex<BindingIndex>,
    /// Whether the index has been rebuilt from SPACE since this process
    /// started. Until then a missing entry says nothing.
    reconciled: AtomicBool,
}

impl SandboxLifecycle {
    #[must_use]
    pub fn new(api: Arc<dyn SpaceApi>, timing: LifecycleTiming) -> Self {
        Self {
            api,
            timing,
            index: Mutex::new(BindingIndex::default()),
            reconciled: AtomicBool::new(false),
        }
    }

    /// Lists every sandbox this driver created, and rebuilds the ID index
    /// from the result.
    ///
    /// Reads SPACE only. Fails rather than return part of the inventory: the
    /// Gateway treats a sandbox missing from this list as gone.
    pub async fn list(&self) -> Result<Vec<BoundSandbox>, InventoryError> {
        let mut listing = Vec::new();
        let mut cursor = None;
        let mut pages = 0;
        loop {
            if pages == MAX_LIST_PAGES {
                return Err(InventoryError::ListingDidNotEnd);
            }
            pages += 1;
            let page = self.api.list_sandboxes(cursor.as_ref()).await?;
            listing.extend(page.data);
            cursor = page.next_cursor;
            if cursor.is_none() {
                break;
            }
        }
        listing.retain(|sandbox| sandbox.state != SandboxLifecycleState::Deleted);
        let bound = bound_sandboxes(listing);
        *self.index() = BindingIndex::from_bound(&bound);
        self.reconciled.store(true, Ordering::Release);
        Ok(bound)
    }

    /// Reads the SPACE sandbox bound to an OpenShell sandbox, or `None` when
    /// there is none.
    pub async fn get(
        &self,
        sandbox_id: &OpenShellSandboxId,
    ) -> Result<Option<BoundSandbox>, InventoryError> {
        let Some(indexed) = self.resolve(sandbox_id).await? else {
            return Ok(None);
        };
        match self.api.get_sandbox(indexed.space_id).await? {
            Some(sandbox) if sandbox.state != SandboxLifecycleState::Deleted => {
                Ok(Some(BoundSandbox {
                    binding: indexed.binding,
                    sandbox,
                }))
            }
            _ => {
                self.forget(sandbox_id, indexed.space_id);
                Ok(None)
            }
        }
    }

    /// Creates the SPACE sandbox for an OpenShell sandbox, or returns the one
    /// an earlier call for the same ID created.
    ///
    /// Returns once the sandbox is readable in SPACE; it may still be
    /// starting.
    pub async fn create(&self, request: CreateSandbox) -> Result<BoundSandbox, CreateError> {
        let CreateSandbox { binding, template } = request;
        if !self.reconciled.load(Ordering::Acquire) {
            self.list().await?;
        }
        if let Some(indexed) = self.indexed(&binding.sandbox_id) {
            return self.existing(binding, indexed).await;
        }

        let space_request = space_request(&binding, template);
        let key = create_key(&binding.sandbox_id);
        let accepted = match self.api.create_sandbox(&key, &space_request).await {
            Ok(accepted) => accepted,
            // The key was first used with a different request body.
            Err(error) if error.code() == Some(&PublicErrorCode::IdempotencyConflict) => {
                return Err(CreateError::Conflict {
                    sandbox_id: binding.sandbox_id,
                });
            }
            Err(error) => return Err(CreateError::Space(error)),
        };
        let sandbox = self.await_created(&binding, accepted).await?;
        self.index().insert(binding.clone(), sandbox.id);
        tracing::info!(
            openshell_sandbox_id = %binding.sandbox_id,
            space_sandbox_id = %sandbox.id,
            "bound OpenShell sandbox to SPACE sandbox"
        );
        Ok(BoundSandbox { binding, sandbox })
    }

    /// Answers a create for an ID that is already bound.
    async fn existing(
        &self,
        binding: Binding,
        indexed: IndexedBinding,
    ) -> Result<BoundSandbox, CreateError> {
        if indexed.binding != binding {
            return Err(CreateError::Conflict {
                sandbox_id: binding.sandbox_id,
            });
        }
        let space_id = indexed.space_id;
        let sandbox = self
            .api
            .get_sandbox(space_id)
            .await
            .map_err(|error| CreateError::Inventory(error.into()))?;
        match sandbox {
            Some(sandbox) if !is_leaving(&sandbox) => Ok(BoundSandbox { binding, sandbox }),
            Some(_) => Err(CreateError::BoundSandboxGone {
                sandbox_id: binding.sandbox_id,
                space_id,
            }),
            None => {
                self.forget(&binding.sandbox_id, space_id);
                Err(CreateError::BoundSandboxGone {
                    sandbox_id: binding.sandbox_id,
                    space_id,
                })
            }
        }
    }

    /// Waits until an accepted create has produced a readable sandbox that
    /// carries `binding`.
    ///
    /// SPACE can accept a create before the sandbox is readable, so absence
    /// alone means "not yet" until the operation has settled.
    async fn await_created(
        &self,
        binding: &Binding,
        accepted: SandboxOperationResponse,
    ) -> Result<PublicSandbox, CreateError> {
        let space_id = accepted.sandbox_id;
        let wait = Wait::start(self.timing.poll_interval, self.timing.create_deadline);
        let mut operation = accepted.operation;
        loop {
            if settled(operation.as_ref()).is_none()
                && let Some(current) = tolerate(self.api.get_operation(accepted.operation_id).await)
                    .map_err(CreateError::Space)?
            {
                operation = Some(current);
            }
            let outcome = settled(operation.as_ref());
            if let (Some(Settled::Failed), Some(operation)) = (outcome, operation.as_ref()) {
                return Err(CreateError::OperationFailed {
                    operation_id: operation.id,
                    state: operation.state.clone(),
                    code: operation.terminal_error_code.clone(),
                });
            }
            match tolerate(self.api.get_sandbox(space_id).await).map_err(CreateError::Space)? {
                Some(Some(sandbox)) => {
                    if Binding::from_metadata(&sandbox.metadata)
                        .ok()
                        .flatten()
                        .as_ref()
                        != Some(binding)
                    {
                        return Err(CreateError::BindingNotRecorded { space_id });
                    }
                    return Ok(sandbox);
                }
                // Created and already removed again.
                Some(None) if outcome == Some(Settled::Succeeded) => {
                    return Err(CreateError::BoundSandboxGone {
                        sandbox_id: binding.sandbox_id.clone(),
                        space_id,
                    });
                }
                Some(None) | None => {}
            }
            if !wait.pause().await {
                return Err(CreateError::TimedOut {
                    space_id,
                    waited: self.timing.create_deadline,
                });
            }
        }
    }

    /// Deletes the SPACE sandbox bound to an OpenShell sandbox and waits for
    /// SPACE to release it.
    ///
    /// Safe to repeat: a repeat resolves to the delete already under way, and
    /// reports [`DeleteOutcome::NotBound`] once the sandbox is gone.
    pub async fn delete(
        &self,
        sandbox_id: &OpenShellSandboxId,
    ) -> Result<DeleteOutcome, DeleteError> {
        let Some(indexed) = self.resolve(sandbox_id).await? else {
            return Ok(DeleteOutcome::NotBound);
        };
        let space_id = indexed.space_id;
        let wait = Wait::start(self.timing.poll_interval, self.timing.delete_deadline);
        let timed_out = || DeleteError::TimedOut {
            space_id,
            waited: self.timing.delete_deadline,
        };

        // SPACE answers a repeated key with the operation that key first
        // started, even after that operation failed. Following a failed
        // operation with a key derived from it lets a retry start a new
        // delete, while repeats of the same retry still share one operation.
        let mut key = delete_key(sandbox_id, None);
        for attempt in 1..=MAX_DELETE_OPERATIONS {
            let Some(accepted) = self
                .api
                .delete_sandbox(&key, space_id)
                .await
                .map_err(DeleteError::Space)?
            else {
                self.forget(sandbox_id, space_id);
                return Ok(DeleteOutcome::AlreadyGone);
            };
            let operation = self
                .await_operation(accepted, &wait)
                .await
                .map_err(DeleteError::Space)?
                .ok_or_else(timed_out)?;
            if settled(Some(&operation)) == Some(Settled::Succeeded) {
                break;
            }
            tracing::warn!(
                openshell_sandbox_id = %sandbox_id,
                space_sandbox_id = %space_id,
                operation_id = %operation.id,
                state = %operation.state,
                attempt,
                "SPACE delete operation did not succeed"
            );
            if attempt == MAX_DELETE_OPERATIONS {
                return Err(DeleteError::OperationFailed {
                    operation_id: operation.id,
                    state: operation.state,
                    code: operation.terminal_error_code,
                });
            }
            key = delete_key(sandbox_id, Some(operation.id));
        }

        // The operation reports success before the sandbox stops being
        // readable; the VM is released once it is gone.
        loop {
            match tolerate(self.api.get_sandbox(space_id).await).map_err(DeleteError::Space)? {
                Some(None) => break,
                Some(Some(sandbox)) if sandbox.state == SandboxLifecycleState::Deleted => break,
                Some(Some(_)) | None => {}
            }
            if !wait.pause().await {
                return Err(timed_out());
            }
        }
        self.forget(sandbox_id, space_id);
        tracing::info!(
            openshell_sandbox_id = %sandbox_id,
            space_sandbox_id = %space_id,
            "deleted SPACE sandbox bound to OpenShell sandbox"
        );
        Ok(DeleteOutcome::Released)
    }

    /// Polls an accepted operation until it settles; `None` when the wait ran
    /// out first.
    async fn await_operation(
        &self,
        accepted: SandboxOperationResponse,
        wait: &Wait,
    ) -> Result<Option<PublicOperationRecord>, SpaceApiError> {
        if let Some(operation) = accepted.operation
            && settled(Some(&operation)).is_some()
        {
            return Ok(Some(operation));
        }
        loop {
            if let Some(current) = tolerate(self.api.get_operation(accepted.operation_id).await)?
                && settled(Some(&current)).is_some()
            {
                return Ok(Some(current));
            }
            if !wait.pause().await {
                return Ok(None);
            }
        }
    }

    /// Finds the pairing for an OpenShell sandbox, rebuilding the index from
    /// SPACE when the cache does not have it.
    async fn resolve(
        &self,
        sandbox_id: &OpenShellSandboxId,
    ) -> Result<Option<IndexedBinding>, InventoryError> {
        if let Some(indexed) = self.indexed(sandbox_id) {
            return Ok(Some(indexed));
        }
        self.list().await?;
        Ok(self.indexed(sandbox_id))
    }

    fn indexed(&self, sandbox_id: &OpenShellSandboxId) -> Option<IndexedBinding> {
        self.index().by_openshell_id(sandbox_id).cloned()
    }

    /// Drops a pairing whose SPACE sandbox is gone, unless the ID has been
    /// bound to another SPACE sandbox since.
    fn forget(&self, sandbox_id: &OpenShellSandboxId, space_id: PublicSandboxId) {
        let mut index = self.index();
        if index
            .by_openshell_id(sandbox_id)
            .is_some_and(|indexed| indexed.space_id == space_id)
        {
            index.remove(sandbox_id);
        }
    }

    /// The index holds no invariant that a panic mid-update can break in a
    /// way worse than a stale cache, which every read path already repairs.
    fn index(&self) -> MutexGuard<'_, BindingIndex> {
        self.index.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The SPACE sandbox to create for `binding`.
///
/// Built from the binding and template alone, so repeating a create sends an
/// identical request and SPACE answers it as a repeat.
fn space_request(binding: &Binding, template: TemplateReference) -> CreateSandboxRequest {
    CreateSandboxRequest {
        template,
        runtime: Some(RuntimeKind::Firecracker),
        name: None,
        env: Default::default(),
        metadata: binding.to_metadata(),
        resources: None,
        // No egress until a translated OpenShell policy is applied.
        network_policy: Some(NetworkPolicyV1::deny_all()),
        auto_lifecycle: None,
        idle_timeout: None,
        idle_action: None,
        guest_config: None,
    }
}

/// Whether SPACE is deleting, or has deleted, the sandbox.
fn is_leaving(sandbox: &PublicSandbox) -> bool {
    matches!(
        sandbox.state,
        SandboxLifecycleState::Deleting | SandboxLifecycleState::Deleted
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Settled {
    Succeeded,
    Failed,
}

/// How an operation ended, or `None` while it can still make progress. A
/// state this driver does not recognize counts as still in progress.
fn settled(operation: Option<&PublicOperationRecord>) -> Option<Settled> {
    match operation?.state {
        OperationState::Succeeded => Some(Settled::Succeeded),
        OperationState::Failed | OperationState::Canceled | OperationState::Expired => {
            Some(Settled::Failed)
        }
        OperationState::Queued | OperationState::Running | OperationState::Other(_) => None,
    }
}

/// Lets a wait continue past a read that may succeed if repeated.
fn tolerate<T>(read: Result<T, SpaceApiError>) -> Result<Option<T>, SpaceApiError> {
    match read {
        Ok(value) => Ok(Some(value)),
        Err(error) if error.is_retryable() => {
            tracing::warn!(%error, "SPACE API read failed while waiting; retrying");
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

/// A bounded wait made of fixed pauses.
struct Wait {
    interval: Duration,
    deadline: Instant,
}

impl Wait {
    fn start(interval: Duration, budget: Duration) -> Self {
        Self {
            interval,
            deadline: Instant::now() + budget,
        }
    }

    /// Pauses for one interval. Returns `false`, without pausing, once the
    /// deadline has passed.
    async fn pause(&self) -> bool {
        let now = Instant::now();
        if now >= self.deadline {
            return false;
        }
        tokio::time::sleep_until((now + self.interval).min(self.deadline)).await;
        true
    }
}

fn create_key(sandbox_id: &OpenShellSandboxId) -> IdempotencyKey {
    idempotency_key(format!("openshell-create-{sandbox_id}"))
}

/// The key for the first delete of a sandbox, or for the delete that follows
/// the failed operation `after`.
fn delete_key(sandbox_id: &OpenShellSandboxId, after: Option<OperationId>) -> IdempotencyKey {
    idempotency_key(match after {
        None => format!("openshell-delete-{sandbox_id}"),
        Some(failed) => format!("openshell-delete-{sandbox_id}-after-{failed}"),
    })
}

fn idempotency_key(value: String) -> IdempotencyKey {
    IdempotencyKey::parse(value)
        .expect("a short prefix, an OpenShell sandbox ID and an operation ID are printable ASCII within the key length limit")
}

#[cfg(test)]
mod tests;
