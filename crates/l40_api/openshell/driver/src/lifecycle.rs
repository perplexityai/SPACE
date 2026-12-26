//! Sandbox lifecycle against the SPACE native API.
//!
//! SPACE is the source of truth. Each OpenShell sandbox maps to one SPACE
//! sandbox whose metadata records the pairing (see [`crate::binding`]), and
//! every mutation carries an idempotency key derived from the OpenShell
//! sandbox ID, so a repeated request resolves to the sandbox or operation the
//! first one produced. The driver keeps only a cache of the pairings and
//! rebuilds it by listing SPACE; rebuilding never creates or deletes anything.

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use pplx_space_execution_spec::RuntimeKind;
use pplx_space_net_common::NetworkPolicyV1;
use pplx_space_public_api::{
    CreateSandboxRequest, IdempotencyKey, OperationId, OperationState, PublicErrorCode,
    PublicOperationRecord, PublicSandbox, PublicSandboxId, SandboxLifecycleState,
    SandboxOperationResponse,
};
use tokio::time::Instant;

use crate::binding::{Binding, BindingIndex, BoundSandbox, OpenShellSandboxId, bound_sandboxes};
use crate::space_api::{SpaceApi, SpaceApiError};

/// Upper bound on pages read for one listing, so a cursor that never ends
/// cannot hold a request open.
const MAX_LIST_PAGES: usize = 1_000;
/// Only newly admitted deletes spend an attempt. The RPC deadline also
/// bounds traversal of retained operations after a restart.
const MAX_DELETE_OPERATIONS: usize = 5;

/// How long lifecycle calls wait on SPACE operations.
///
/// A deadline covers the pauses and the reads between them: no read starts
/// after it, and one still running when it passes is abandoned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LifecycleTiming {
    /// Pause between two reads of an operation or sandbox that is not settled,
    /// and between a failed delete operation and the next.
    pub poll_interval: Duration,
    /// Budget from create entry through the first readable sandbox.
    pub create_deadline: Duration,
    /// Budget from delete entry through release.
    pub delete_deadline: Duration,
    /// Longest one listing of SPACE may take, over all of its pages.
    pub list_deadline: Duration,
}

impl Default for LifecycleTiming {
    fn default() -> Self {
        Self {
            poll_interval: Duration::from_millis(500),
            create_deadline: Duration::from_secs(120),
            delete_deadline: Duration::from_secs(120),
            list_deadline: Duration::from_secs(60),
        }
    }
}

/// SPACE's sandbox inventory could not be read in full.
#[derive(Debug, thiserror::Error)]
pub enum InventoryError {
    #[error("failed to read sandboxes from SPACE")]
    Space(#[from] SpaceApiError),
    #[error("SPACE sandbox listing did not end within {MAX_LIST_PAGES} pages")]
    ListingDidNotEnd,
    #[error("a newer SPACE listing has already completed")]
    Superseded,
    #[error("SPACE sandbox listing did not end within {waited:?}")]
    TimedOut { waited: Duration },
}

#[derive(Debug, thiserror::Error)]
pub enum CreateError {
    #[error(transparent)]
    Inventory(#[from] InventoryError),
    /// The OpenShell sandbox ID is already in use for a sandbox with a
    /// different name, workspace or template.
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
    #[error("SPACE create exceeded {waited:?}")]
    TimedOut { waited: Duration },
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
    #[error("SPACE delete exceeded {waited:?}")]
    TimedOut { waited: Duration },
}

/// A network policy operation failed.
#[derive(Debug, thiserror::Error)]
pub enum NetworkPolicyError {
    #[error("SPACE did not accept the network policy")]
    Space(#[source] SpaceApiError),
    #[error("SPACE network policy operation {operation_id} ended as {state}")]
    OperationFailed {
        operation_id: OperationId,
        state: OperationState,
    },
    #[error("SPACE network policy update exceeded {waited:?}")]
    TimedOut { waited: Duration },
}

/// Budget for one network policy update.
const NETWORK_POLICY_DEADLINE: Duration = Duration::from_secs(60);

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

/// One pairing as the cache holds it.
#[derive(Debug, Clone)]
struct Paired {
    binding: Binding,
    space_id: PublicSandboxId,
    /// SPACE accepted the create in this process and the sandbox has not been
    /// readable since, so "not readable" means "not created yet", not "gone".
    awaiting_create: bool,
}

/// A pairing learned from a create SPACE accepted in this process.
#[derive(Debug)]
struct Accepted {
    binding: Binding,
    space_id: PublicSandboxId,
    /// Whether the sandbox has been readable since.
    readable: bool,
}

/// The pairings this process knows.
#[derive(Debug, Default)]
struct Pairings {
    /// What the last listing of SPACE showed.
    listed: BindingIndex,
    /// Accepted creates whose sandbox no listing has shown yet. A listing does
    /// not drop them: SPACE accepts a create before the sandbox is listed, and
    /// a delete has to reach that sandbox all the same. An entry stays until a
    /// listing shows its sandbox or a call finds the sandbox gone.
    accepted: HashMap<OpenShellSandboxId, Accepted>,
    /// Written before submission: cancellation or a lost response must not
    /// turn a pending create into a successful "nothing to delete".
    submitting: HashMap<OpenShellSandboxId, Binding>,
    /// Serialize submission and recovery for the same ID, not unrelated RPCs.
    gates: HashMap<OpenShellSandboxId, std::sync::Weak<tokio::sync::Mutex<()>>>,
    /// The last delete operation that failed for a sandbox. SPACE answers a
    /// repeated key with the operation it first started, so the next delete
    /// has to start after this one to make a new attempt.
    failed_deletes: HashMap<PublicSandboxId, OperationId>,
    /// How many listings have started.
    listings_started: u64,
    /// The start order of the newest listing whose result is in `listed`.
    listing_applied: u64,
}

impl Pairings {
    fn gate(&mut self, id: &OpenShellSandboxId) -> Arc<tokio::sync::Mutex<()>> {
        if let Some(gate) = self.gates.get(id).and_then(std::sync::Weak::upgrade) {
            return gate;
        }
        self.gates.retain(|_, gate| gate.strong_count() != 0);
        let gate = Arc::new(tokio::sync::Mutex::new(()));
        self.gates.insert(id.clone(), Arc::downgrade(&gate));
        gate
    }

    fn get(&self, sandbox_id: &OpenShellSandboxId) -> Option<Paired> {
        if let Some(listed) = self.listed.by_openshell_id(sandbox_id) {
            return Some(Paired {
                binding: listed.binding.clone(),
                space_id: listed.space_id,
                awaiting_create: false,
            });
        }
        let accepted = self.accepted.get(sandbox_id)?;
        Some(Paired {
            binding: accepted.binding.clone(),
            space_id: accepted.space_id,
            awaiting_create: !accepted.readable,
        })
    }

    /// Notes that a listing is starting and returns its place in the order.
    fn start_listing(&mut self) -> u64 {
        self.listings_started += 1;
        self.listings_started
    }

    /// Replaces what the last listing showed with the result of the listing
    /// that started as `started`, unless a listing that started later has
    /// already been applied: listings run concurrently, and an older answer
    /// must not undo what a newer one showed.
    fn relist(&mut self, started: u64, listed: BindingIndex) -> Result<(), InventoryError> {
        if started < self.listing_applied {
            return Err(InventoryError::Superseded);
        }
        self.submitting.retain(|id, binding| {
            !listed
                .by_openshell_id(id)
                .is_some_and(|p| p.binding == *binding)
        });
        self.listing_applied = started;
        self.accepted
            .retain(|_, accepted| listed.by_space_id(accepted.space_id).is_none());
        self.listed = listed;
        Ok(())
    }

    fn accept(&mut self, binding: Binding, space_id: PublicSandboxId) {
        self.submitting.remove(&binding.sandbox_id);
        self.accepted.insert(
            binding.sandbox_id.clone(),
            Accepted {
                binding,
                space_id,
                readable: false,
            },
        );
    }

    fn mark_readable(&mut self, sandbox_id: &OpenShellSandboxId, space_id: PublicSandboxId) {
        if let Some(accepted) = self.accepted.get_mut(sandbox_id)
            && accepted.space_id == space_id
        {
            accepted.readable = true;
        }
    }

    /// Drops the pairing of `sandbox_id` with `space_id`, unless the ID has
    /// been paired with another SPACE sandbox since.
    fn forget(&mut self, sandbox_id: &OpenShellSandboxId, space_id: PublicSandboxId) {
        if self
            .listed
            .by_openshell_id(sandbox_id)
            .is_some_and(|listed| listed.space_id == space_id)
        {
            self.listed.remove(sandbox_id);
        }
        if self
            .accepted
            .get(sandbox_id)
            .is_some_and(|accepted| accepted.space_id == space_id)
        {
            self.accepted.remove(sandbox_id);
        }
        self.failed_deletes.remove(&space_id);
    }
}

/// What SPACE holds for a cached pairing.
#[derive(Debug)]
enum Held {
    /// The sandbox, still carrying the pairing's binding.
    Bound(Box<PublicSandbox>),
    /// The sandbox, without the binding: its metadata was changed in SPACE.
    /// It is no longer the driver's to return or delete.
    Unbound,
    /// Nothing readable.
    Absent,
}

/// Sandbox lifecycle operations and the cache of ID pairings they share.
#[derive(Debug)]
pub struct SandboxLifecycle {
    api: Arc<dyn SpaceApi>,
    timing: LifecycleTiming,
    /// The SPACE network policy every create sends.
    network_policy: NetworkPolicyV1,
    pairings: Mutex<Pairings>,
    /// Only cold cache readers wait here; explicit listings can still race.
    initial_scan: tokio::sync::Mutex<()>,
}

impl SandboxLifecycle {
    #[must_use]
    pub fn new(api: Arc<dyn SpaceApi>, timing: LifecycleTiming) -> Self {
        Self {
            api,
            timing,
            network_policy: NetworkPolicyV1::deny_all(),
            pairings: Mutex::new(Pairings::default()),
            initial_scan: tokio::sync::Mutex::new(()),
        }
    }

    /// Creates sandboxes with `network_policy` instead of deny-all.
    #[must_use]
    pub fn with_network_policy(mut self, network_policy: NetworkPolicyV1) -> Self {
        self.network_policy = network_policy;
        self
    }

    /// Lists every sandbox this driver created, and rebuilds the cached
    /// pairings from the result.
    ///
    /// Reads SPACE only. Fails rather than return part of the inventory: the
    /// Gateway treats a sandbox missing from this list as gone.
    pub async fn list(&self) -> Result<Vec<BoundSandbox>, InventoryError> {
        let started = self.pairings().start_listing();
        let waited = self.timing.list_deadline;
        let listing = tokio::time::timeout(waited, self.read_listing())
            .await
            .map_err(|_| InventoryError::TimedOut { waited })??;
        let bound = bound_sandboxes(listing);
        self.pairings()
            .relist(started, BindingIndex::from_bound(&bound))?;
        Ok(bound)
    }

    /// Reads every page of SPACE's sandbox listing.
    async fn read_listing(&self) -> Result<Vec<PublicSandbox>, InventoryError> {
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
        Ok(listing)
    }

    /// Reads the SPACE sandbox bound to an OpenShell sandbox, or `None` when
    /// there is none.
    ///
    /// Answers from the cached pairings once SPACE has been listed. Every
    /// create this process sends is cached, so an ID the cache does not know
    /// is not listed again for each read; [`Self::delete`] does look again.
    pub async fn get(
        &self,
        sandbox_id: &OpenShellSandboxId,
    ) -> Result<Option<BoundSandbox>, InventoryError> {
        self.list_once().await?;
        let Some(paired) = self.paired(sandbox_id) else {
            return Ok(None);
        };
        match self.held(sandbox_id, &paired).await? {
            Held::Bound(sandbox) if sandbox.state != SandboxLifecycleState::Deleted => {
                Ok(Some(BoundSandbox {
                    binding: paired.binding,
                    sandbox: *sandbox,
                }))
            }
            Held::Absent if paired.awaiting_create => Ok(None),
            Held::Bound(_) | Held::Unbound | Held::Absent => {
                self.forget(sandbox_id, paired.space_id);
                Ok(None)
            }
        }
    }

    /// Creates the SPACE sandbox for an OpenShell sandbox, or returns the one
    /// an earlier call for the same ID and the same binding created.
    ///
    /// Returns once the sandbox is readable in SPACE; it may still be
    /// starting.
    pub async fn create(&self, binding: Binding) -> Result<BoundSandbox, CreateError> {
        let waited = self.timing.create_deadline;
        let wait = Wait::start(self.timing.poll_interval, waited);
        tokio::time::timeout_at(wait.deadline, self.create_within(binding, &wait))
            .await
            .map_err(|_| CreateError::TimedOut { waited })?
    }

    async fn create_within(
        &self,
        binding: Binding,
        wait: &Wait,
    ) -> Result<BoundSandbox, CreateError> {
        let gate = self.pairings().gate(&binding.sandbox_id);
        let submission = gate.lock().await;
        self.list_once().await?;
        if let Some(paired) = self.paired(&binding.sandbox_id) {
            let space_id = paired.space_id;
            let held = self
                .held(&binding.sandbox_id, &paired)
                .await
                .map_err(|error| CreateError::Inventory(error.into()))?;
            match held {
                Held::Absent if !paired.awaiting_create && paired.binding != binding => {
                    // SPACE, not this cache, decides whether the key has expired.
                    self.forget(&binding.sandbox_id, space_id);
                }
                Held::Unbound if paired.binding != binding => {
                    self.forget(&binding.sandbox_id, space_id);
                }
                _ if paired.binding != binding => {
                    return Err(CreateError::Conflict {
                        sandbox_id: binding.sandbox_id,
                    });
                }
                Held::Bound(sandbox) if !is_leaving(&sandbox) => {
                    return Ok(BoundSandbox {
                        binding,
                        sandbox: *sandbox,
                    });
                }
                // Accepted and not created yet: SPACE's answer to the same
                // key, below, says how that create is going.
                Held::Absent if paired.awaiting_create => {}
                Held::Bound(_) => {
                    return Err(CreateError::BoundSandboxGone {
                        sandbox_id: binding.sandbox_id,
                        space_id,
                    });
                }
                Held::Unbound | Held::Absent => {
                    self.forget(&binding.sandbox_id, space_id);
                    return Err(CreateError::BoundSandboxGone {
                        sandbox_id: binding.sandbox_id,
                        space_id,
                    });
                }
            }
        }

        let key = create_key(&binding.sandbox_id);
        let request = space_request(&binding, &self.network_policy);
        let first = {
            let mut pairs = self.pairings();
            if pairs
                .submitting
                .get(&binding.sandbox_id)
                .is_some_and(|prior| prior != &binding)
            {
                return Err(CreateError::Conflict {
                    sandbox_id: binding.sandbox_id,
                });
            }
            pairs
                .submitting
                .insert(binding.sandbox_id.clone(), binding.clone())
                .is_none()
        };
        let submit = || wait.call(self.api.create_sandbox(&key, &request));
        let mut response = submit().await;
        // A broken response can hide a committed create. Replay once with
        // precisely the same key and body, never submit a create from delete.
        let ambiguous = matches!(
            response,
            Err(WaitError::Space(
                SpaceApiError::Transport(_) | SpaceApiError::UnreadableResponse { .. }
            ))
        );
        if ambiguous {
            wait.pause().await.map_err(|_| CreateError::TimedOut {
                waited: self.timing.create_deadline,
            })?;
            response = submit().await;
        }
        if first
            && !ambiguous
            && matches!(
                response,
                Err(WaitError::Space(SpaceApiError::Refused { .. }))
            )
        {
            self.pairings().submitting.remove(&binding.sandbox_id);
        }
        let accepted = match response {
            Ok(accepted) => accepted,
            Err(WaitError::Expired) => {
                return Err(CreateError::TimedOut {
                    waited: self.timing.create_deadline,
                });
            }
            // The key was first used with a different request body.
            Err(WaitError::Space(error))
                if error.code() == Some(&PublicErrorCode::IdempotencyConflict) =>
            {
                return Err(CreateError::Conflict {
                    sandbox_id: binding.sandbox_id,
                });
            }
            Err(WaitError::Space(error)) => return Err(CreateError::Space(error)),
        };
        let space_id = accepted.sandbox_id;
        // Paired before waiting, so a delete reaches the sandbox even if this
        // call times out or is dropped before the sandbox is readable.
        self.pairings().accept(binding.clone(), space_id);
        drop(submission);
        match self.await_created(&binding, accepted, wait).await {
            Ok(sandbox) => {
                self.pairings().mark_readable(&binding.sandbox_id, space_id);
                if let Some(requested) = &binding.requested_template {
                    tracing::warn!(
                        sandbox_name = %binding.name,
                        space_sandbox_id = %space_id,
                        requested_image = %requested,
                        image_run = %binding.template,
                        "substituted operator-pinned template revision"
                    );
                }
                tracing::info!(
                    openshell_sandbox_id = %binding.sandbox_id,
                    space_sandbox_id = %space_id,
                    "bound OpenShell sandbox to SPACE sandbox"
                );
                Ok(BoundSandbox { binding, sandbox })
            }
            // SPACE has nothing, or nothing of the driver's, for this create.
            Err(
                error @ (CreateError::OperationFailed { .. }
                | CreateError::BoundSandboxGone { .. }
                | CreateError::BindingNotRecorded { .. }),
            ) => {
                self.forget(&binding.sandbox_id, space_id);
                Err(error)
            }
            // The create may still be under way.
            Err(error) => Err(error),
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
        wait: &Wait,
    ) -> Result<PublicSandbox, CreateError> {
        let space_id = accepted.sandbox_id;
        let stopped = |error| match error {
            WaitError::Expired => CreateError::TimedOut {
                waited: self.timing.create_deadline,
            },
            WaitError::Space(error) => CreateError::Space(error),
        };
        let gone = || CreateError::BoundSandboxGone {
            sandbox_id: binding.sandbox_id.clone(),
            space_id,
        };
        let mut operation = accepted.operation;
        loop {
            if settled(operation.as_ref()).is_none()
                && let Some(current) = wait
                    .read(self.api.get_operation(accepted.operation_id))
                    .await
                    .map_err(stopped)?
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
            match wait
                .read(self.api.get_sandbox(space_id))
                .await
                .map_err(stopped)?
            {
                Some(Some(sandbox)) if !carries(&sandbox, binding) => {
                    return Err(CreateError::BindingNotRecorded { space_id });
                }
                // The key replayed a create whose sandbox has been deleted
                // since.
                Some(Some(sandbox)) if is_leaving(&sandbox) => return Err(gone()),
                Some(Some(sandbox)) => return Ok(sandbox),
                // Created and already removed again.
                Some(None) if outcome == Some(Settled::Succeeded) => return Err(gone()),
                Some(None) | None => {}
            }
            wait.pause().await.map_err(stopped)?;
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
        let waited = self.timing.delete_deadline;
        let wait = Wait::start(self.timing.poll_interval, waited);
        tokio::time::timeout_at(wait.deadline, self.delete_within(sandbox_id, &wait))
            .await
            .map_err(|_| DeleteError::TimedOut { waited })?
    }

    async fn delete_within(
        &self,
        sandbox_id: &OpenShellSandboxId,
        wait: &Wait,
    ) -> Result<DeleteOutcome, DeleteError> {
        let stopped = |error| match error {
            WaitError::Expired => DeleteError::TimedOut {
                waited: self.timing.delete_deadline,
            },
            WaitError::Space(error) => DeleteError::Space(error),
        };
        let gate = self.pairings().gate(sandbox_id);
        let recovery = gate.lock().await;
        let paired = match self.paired(sandbox_id) {
            Some(paired) => paired,
            // The Gateway drops its record when told nothing is bound, so this
            // is the last chance to release a sandbox the cache does not know,
            // such as one whose create outlived the process that sent it.
            // Unlike `get`, look in SPACE again before saying so.
            None => {
                self.list().await?;
                let unresolved = self.pairings().submitting.get(sandbox_id).cloned();
                if let Some(binding) = unresolved {
                    let accepted = wait
                        .call(self.api.lookup_create(
                            &create_key(sandbox_id),
                            &space_request(&binding, &self.network_policy),
                        ))
                        .await
                        .map_err(stopped)?;
                    if let Some(accepted) = accepted {
                        self.pairings().accept(binding, accepted.sandbox_id);
                    } else {
                        self.pairings().submitting.remove(sandbox_id);
                    }
                }
                let Some(paired) = self.paired(sandbox_id) else {
                    return Ok(DeleteOutcome::NotBound);
                };
                paired
            }
        };
        drop(recovery);
        let space_id = paired.space_id;
        // A sandbox that is not readable is still deleted by ID: a SPACE
        // delete cancels, or waits for, a create SPACE has accepted and not
        // finished.
        let held = self
            .held(sandbox_id, &paired)
            .await
            .map_err(|error| DeleteError::Inventory(error.into()))?;
        if matches!(held, Held::Unbound) {
            self.forget(sandbox_id, space_id);
            return Ok(DeleteOutcome::NotBound);
        }

        // SPACE answers a repeated key with the operation that key first
        // started, even after that operation failed. Following a failed
        // operation with a key derived from it lets a retry start a new
        // delete, while repeats of the same retry still share one operation.
        // After a restart the chain is walked again from its first key.
        let last_failed = self.pairings().failed_deletes.get(&space_id).copied();
        let mut key = delete_key(sandbox_id, last_failed);
        let mut attempts = 0;
        loop {
            let Some(accepted) = wait
                .call(self.api.delete_sandbox(&key, space_id))
                .await
                .map_err(stopped)?
            else {
                self.forget(sandbox_id, space_id);
                return Ok(DeleteOutcome::AlreadyGone);
            };
            let operation = self
                .await_operation(accepted.response, wait)
                .await
                .map_err(stopped)?;
            if settled(Some(&operation)) == Some(Settled::Succeeded) {
                break;
            }
            self.pairings()
                .failed_deletes
                .insert(space_id, operation.id);
            if !accepted.replayed {
                attempts += 1;
                tracing::warn!(
                    openshell_sandbox_id = %sandbox_id,
                    space_sandbox_id = %space_id,
                    operation_id = %operation.id,
                    state = %operation.state,
                    attempts,
                    "SPACE delete operation did not succeed"
                );
                if attempts == MAX_DELETE_OPERATIONS {
                    return Err(DeleteError::OperationFailed {
                        operation_id: operation.id,
                        state: operation.state,
                        code: operation.terminal_error_code,
                    });
                }
                wait.pause().await.map_err(stopped)?;
            }
            key = delete_key(sandbox_id, Some(operation.id));
            // The binding can have been removed in SPACE since the attempt
            // that failed.
            if let Held::Unbound = wait
                .call(self.held(sandbox_id, &paired))
                .await
                .map_err(stopped)?
            {
                self.forget(sandbox_id, space_id);
                return Ok(DeleteOutcome::NotBound);
            }
        }

        // The operation reports success before the sandbox stops being
        // readable; the VM is released once it is gone.
        loop {
            match wait
                .read(self.api.get_sandbox(space_id))
                .await
                .map_err(stopped)?
            {
                Some(None) => break,
                Some(Some(sandbox)) if sandbox.state == SandboxLifecycleState::Deleted => break,
                Some(Some(_)) | None => {}
            }
            wait.pause().await.map_err(stopped)?;
        }
        self.forget(sandbox_id, space_id);
        tracing::info!(
            openshell_sandbox_id = %sandbox_id,
            space_sandbox_id = %space_id,
            "deleted SPACE sandbox bound to OpenShell sandbox"
        );
        Ok(DeleteOutcome::Released)
    }

    /// Wait for the network policy operation, not a host enforcement signal.
    ///
    /// Each call is a new update with a fresh idempotency key: setting a
    /// policy twice has the same effect as once, and a failed attempt must
    /// not be replayed to the caller's retry.
    pub async fn set_network_policy(
        &self,
        space_id: PublicSandboxId,
        policy: &NetworkPolicyV1,
    ) -> Result<(), NetworkPolicyError> {
        let waited = NETWORK_POLICY_DEADLINE;
        let wait = Wait::start(self.timing.poll_interval, waited);
        let stopped = |error| match error {
            WaitError::Expired => NetworkPolicyError::TimedOut { waited },
            WaitError::Space(error) => NetworkPolicyError::Space(error),
        };
        let key = idempotency_key(&format!("openshell-policy-{}", uuid::Uuid::now_v7()));
        let accepted = wait
            .call(self.api.set_network_policy(&key, space_id, policy))
            .await
            .map_err(stopped)?;
        let operation = self
            .await_operation(accepted, &wait)
            .await
            .map_err(stopped)?;
        match settled(Some(&operation)) {
            Some(Settled::Succeeded) => Ok(()),
            _ => Err(NetworkPolicyError::OperationFailed {
                operation_id: operation.id,
                state: operation.state,
            }),
        }
    }

    async fn await_operation(
        &self,
        accepted: SandboxOperationResponse,
        wait: &Wait,
    ) -> Result<PublicOperationRecord, WaitError> {
        if let Some(operation) = accepted.operation
            && settled(Some(&operation)).is_some()
        {
            return Ok(operation);
        }
        loop {
            if let Some(current) = wait
                .read(self.api.get_operation(accepted.operation_id))
                .await?
                && settled(Some(&current)).is_some()
            {
                return Ok(current);
            }
            wait.pause().await?;
        }
    }

    /// Lists SPACE if this process has not done so yet.
    async fn list_once(&self) -> Result<(), InventoryError> {
        if self.pairings().listing_applied != 0 {
            return Ok(());
        }
        let _scan = self.initial_scan.lock().await;
        if self.pairings().listing_applied == 0 {
            // Superseded means a concurrent explicit list already populated the cache.
            match self.list().await {
                Ok(_) | Err(InventoryError::Superseded) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    /// Reads the SPACE sandbox of a cached pairing and checks that it still
    /// carries the binding. SPACE metadata can be changed after the pairing
    /// was cached.
    async fn held(
        &self,
        sandbox_id: &OpenShellSandboxId,
        paired: &Paired,
    ) -> Result<Held, SpaceApiError> {
        Ok(match self.api.get_sandbox(paired.space_id).await? {
            None => Held::Absent,
            Some(sandbox) if carries(&sandbox, &paired.binding) => Held::Bound(Box::new(sandbox)),
            Some(_) => {
                tracing::warn!(
                    openshell_sandbox_id = %sandbox_id,
                    space_sandbox_id = %paired.space_id,
                    "SPACE sandbox no longer carries its OpenShell binding"
                );
                Held::Unbound
            }
        })
    }

    fn paired(&self, sandbox_id: &OpenShellSandboxId) -> Option<Paired> {
        self.pairings().get(sandbox_id)
    }

    fn forget(&self, sandbox_id: &OpenShellSandboxId, space_id: PublicSandboxId) {
        self.pairings().forget(sandbox_id, space_id);
    }

    /// The pairings hold no invariant that a panic mid-update can break in a
    /// way worse than a stale cache, which every call already checks against
    /// SPACE.
    fn pairings(&self) -> MutexGuard<'_, Pairings> {
        self.pairings.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The SPACE sandbox to create for `binding`.
///
/// Built from the binding and the driver's fixed network policy alone, so
/// repeating a create sends an identical request and SPACE answers it as a
/// repeat. A restart with a different policy makes an unfinished create's
/// repeat an idempotency conflict.
fn space_request(binding: &Binding, network_policy: &NetworkPolicyV1) -> CreateSandboxRequest {
    CreateSandboxRequest {
        template: binding.template.clone(),
        runtime: Some(RuntimeKind::Firecracker),
        name: None,
        env: Default::default(),
        metadata: binding.to_metadata(),
        resources: None,
        // Configuration sync always starts with deny-all.
        network_policy: Some(network_policy.clone()),
        auto_lifecycle: None,
        idle_timeout: None,
        idle_action: None,
        guest_config: None,
    }
}

/// Whether the SPACE sandbox carries exactly `binding` in its metadata.
fn carries(sandbox: &PublicSandbox, binding: &Binding) -> bool {
    Binding::from_metadata(&sandbox.metadata)
        .ok()
        .flatten()
        .as_ref()
        == Some(binding)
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

/// Why a wait stopped before SPACE gave the answer it was waiting for.
#[derive(Debug)]
enum WaitError {
    /// The deadline passed.
    Expired,
    Space(SpaceApiError),
}

/// A bounded wait: SPACE calls separated by fixed pauses, all inside one
/// deadline.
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

    /// Runs one SPACE call. The call is not started once the deadline has
    /// passed, and is abandoned if it is still running when the deadline
    /// passes.
    async fn call<T>(
        &self,
        call: impl Future<Output = Result<T, SpaceApiError>>,
    ) -> Result<T, WaitError> {
        if Instant::now() >= self.deadline {
            return Err(WaitError::Expired);
        }
        match tokio::time::timeout_at(self.deadline, call).await {
            Ok(answer) => answer.map_err(WaitError::Space),
            Err(_) => Err(WaitError::Expired),
        }
    }

    /// Runs one read like [`Self::call`]; `None` when it failed in a way that
    /// may not repeat, so the wait goes on.
    async fn read<T>(
        &self,
        read: impl Future<Output = Result<T, SpaceApiError>>,
    ) -> Result<Option<T>, WaitError> {
        match self.call(read).await {
            Ok(value) => Ok(Some(value)),
            Err(WaitError::Space(error)) if error.is_retryable() => {
                tracing::warn!(%error, "SPACE API read failed while waiting; retrying");
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }

    /// Pauses for one interval, or until the deadline if that comes first.
    async fn pause(&self) -> Result<(), WaitError> {
        let now = Instant::now();
        if now >= self.deadline {
            return Err(WaitError::Expired);
        }
        tokio::time::sleep_until((now + self.interval).min(self.deadline)).await;
        Ok(())
    }
}

fn create_key(sandbox_id: &OpenShellSandboxId) -> IdempotencyKey {
    idempotency_key(&format!("openshell-create-{sandbox_id}"))
}

/// The key for the first delete of a SPACE sandbox, or for the delete that
/// follows the failed operation `after`.
///
/// The first key must not change when inventory picks another claimant.
/// SPACE fingerprints the target ID, so a replay against a successor fails
/// with an idempotency conflict instead of deleting a second sandbox.
fn delete_key(sandbox_id: &OpenShellSandboxId, after: Option<OperationId>) -> IdempotencyKey {
    idempotency_key(&match after {
        None => format!("openshell-delete-id-{sandbox_id}"),
        Some(failed) => format!("openshell-delete-after-{failed}"),
    })
}

/// Checks the key against the limit SPACE applies to the `Idempotency-Key`
/// header.
fn idempotency_key(value: &str) -> IdempotencyKey {
    IdempotencyKey::parse_header(value.as_bytes())
        .expect("a short prefix, an OpenShell sandbox ID, a SPACE sandbox ID and an operation ID are printable ASCII within the header's length limit")
}

#[cfg(test)]
mod tests;
