//! The read call of the node manager for one disk slot.

use std::path::Path;
use std::sync::PoisonError;

use pplx_space_node_runtime_core::volume_slot::volumes::SlotAnswer;
use tonic::{Code, Request, Response, Status};

use super::super::runtime::registered_firecracker_pid;
use super::super::trusted_paths::canonical_sandbox_id;
use super::super::validation::validate_sandbox_id;
use super::super::{
    ALLOW_NODE_ADMIN_OR_SBXMGR, JAIL_DIR, NodeManagerService, RUN_DIR, SandboxCgroupLaunchGuards,
    slot_store_status,
};
use super::{
    FileNumbers, JailedProcess, KernelJail, LOCK_WAIT_LIMIT, Refusal, WORK_LIMIT, open_jail_root,
    open_process_root, read,
};
use crate::launch::ProcessHandle;
use crate::proto::{
    ExecutionFence, GetVolumeSlotRequest, GetVolumeSlotResponse, VolumeSlotFile, VolumeSlotHeld,
};

/// The Firecracker process of a sandbox, found by its registration.
struct HypervisorProcess<'a> {
    sandbox_id: &'a str,
    /// The sandbox's user. Its group has the same number.
    user: u32,
}

/// The user and the group that the hypervisor of the lease's sandbox runs as,
/// in this order.
fn user_and_group(lease: &crate::net::SlotInfo) -> (u32, u32) {
    (lease.sandbox_uid, lease.sandbox_uid)
}

fn uninspected(error: std::io::Error) -> Status {
    Status::unavailable(format!("inspection of the hypervisor process: {error}"))
}

impl JailedProcess for HypervisorProcess<'_> {
    type Pin = ProcessHandle;

    fn registered(&self) -> Result<u32, Status> {
        registered_firecracker_pid(Path::new(RUN_DIR), self.sandbox_id)
            .map(|pid| pid.get().get())
            .map_err(|_| Refusal::NotRunning.status())
    }

    fn pin(&self, pid: u32) -> Result<Self::Pin, Status> {
        let handle = ProcessHandle::open(pid).map_err(|_| Refusal::NotRunning.status())?;
        // The launch starts Firecracker as the sandbox's user and group.
        let ours = handle
            .credentials_match(self.user, self.user)
            .map_err(uninspected)?
            == Some(true)
            && handle.program_matches("firecracker").map_err(uninspected)? == Some(true);
        if ours {
            Ok(handle)
        } else {
            Err(Refusal::NotRunning.status())
        }
    }

    fn open_root(&self, pin: &Self::Pin) -> std::io::Result<std::fs::File> {
        open_process_root(pin.pid())
    }

    fn runs(&self, pin: &Self::Pin) -> Result<bool, Status> {
        // The handle holds the one process that was checked, so its answer
        // is not about another process with the same number.
        pin.has_exited().map(|exited| !exited).map_err(uninspected)
    }
}

/// A slot index of a request. An index that no sandbox can have is no slot.
fn slot_index(index: u32) -> Result<u8, Status> {
    u8::try_from(index).map_err(|_| Refusal::NoSuchSlot.status())
}

/// What a slot shows, as an answer says it.
fn shown_file(numbers: FileNumbers) -> VolumeSlotFile {
    VolumeSlotFile {
        device: numbers.identity.device,
        inode: numbers.identity.inode,
        size_bytes: numbers.size,
    }
}

/// Whether the look at the slot in the jail was made.
#[derive(Clone, Copy)]
enum Look {
    /// Another call held the sandbox.
    NotMade,
    /// The mounted file, or `None` for the placeholder.
    Made(Option<FileNumbers>),
}

/// The answer of a read. `memory` is what the node manager holds of the slot,
/// `None` when it has no memory of the sandbox, as after its restart.
///
/// A slot is mountable only when the node's last call to the guest for it is
/// a mount. It is empty only when the look showed the placeholder and the
/// node holds no volume for it.
fn slot_answer(
    sandbox_id: String,
    execution_id: String,
    look: Look,
    memory: Option<SlotAnswer>,
) -> GetVolumeSlotResponse {
    let (file_read, shown) = match look {
        Look::NotMade => (false, None),
        Look::Made(shown) => (true, shown),
    };
    let empty = file_read && shown.is_none();
    let (held, volume_id, counter) = match memory {
        Some(SlotAnswer::Held(holder)) => {
            let held = if holder.leaving {
                VolumeSlotHeld::Leaving
            } else {
                VolumeSlotHeld::Mountable
            };
            (held, holder.volume_id, holder.counter)
        }
        Some(SlotAnswer::Empty) | None if empty => (VolumeSlotHeld::None, String::new(), 0),
        // A slot kept for a volume with no call to the guest yet, or no
        // proof that the slot is empty.
        Some(SlotAnswer::Empty | SlotAnswer::NotKnown) | None => {
            (VolumeSlotHeld::NotKnown, String::new(), 0)
        }
    };
    GetVolumeSlotResponse {
        bound: shown.map(shown_file),
        file_read,
        held: held.into(),
        volume_id,
        counter,
        sandbox_id,
        execution_id,
    }
}

/// What a call holds before its first read: the sandbox's work claim and
/// its launch lock.
type SandboxHold = (
    std::sync::Arc<crate::slot_pool::SandboxMutationClaim>,
    SandboxCgroupLaunchGuards,
);

impl NodeManagerService {
    /// Takes the sandbox's work claim and its launch lock.
    ///
    /// One bound covers every wait: for the claim, for the shared side of
    /// the sandbox's gate and for the VM lock. A wait that the bound ends
    /// is dropped, so the call holds no part of them, and it answers
    /// [`Refusal::SandboxBusy`]. The call has read nothing by then.
    ///
    /// A node manager that shuts down ends the wait with its own answer,
    /// which names no cause: the caller learns nothing of the slot from it.
    async fn hold_sandbox(&self, sandbox_id: &str) -> Result<SandboxHold, Status> {
        let waits = async {
            let claim = self.wait_for_sandbox_work(sandbox_id).await?;
            let lock = self.lock_sandbox_vm_cgroup_launch(sandbox_id).await;
            Ok((claim, lock))
        };
        tokio::time::timeout(LOCK_WAIT_LIMIT, waits)
            .await
            .unwrap_or_else(|_| Err(Refusal::SandboxBusy.status()))
    }

    /// Refuses a `fence` that does not name the sandbox's current execution,
    /// and otherwise gives the identifier of that execution.
    fn check_slot_fence(
        &self,
        sandbox_id: &str,
        fence: Option<&ExecutionFence>,
    ) -> Result<String, Status> {
        // The two halves of `check_execution`, apart. An identifier or a
        // fence that cannot be read keeps its own answer. Only the compare
        // with the sandbox's current execution says that the fence is stale:
        // it is the one precondition of that half.
        if fence.is_some() {
            canonical_sandbox_id(sandbox_id)?;
        }
        let requested = fence
            .map(pplx_space_node_mgr_client::execution_fence::ExecutionFence::try_from)
            .transpose()?;
        self.check_parsed_execution(sandbox_id, requested, false)
            .map(|current| {
                current.map_or_else(String::new, |current| {
                    ExecutionFence::from(current).execution_id
                })
            })
            .map_err(|status| match status.code() {
                Code::FailedPrecondition => Refusal::StaleFence.status(),
                _ => status,
            })
    }

    /// Runs `work` as the one holder of the sandbox's launch lock, when
    /// `fence` names the sandbox's current execution. The lock is taken
    /// before the fence is checked and is given to `work`, which holds it
    /// to its end.
    ///
    /// The call waits for `work` no longer than [`WORK_LIMIT`] and then
    /// answers [`Refusal::StepTimeout`]. Only the wait ends: the task of
    /// `work` keeps the claim and the lock and runs to its end, so a later
    /// call finds the sandbox busy until then.
    pub(super) async fn locked_slot_work<T, F>(
        &self,
        sandbox_id: String,
        fence: Option<ExecutionFence>,
        work: impl FnOnce(Self, String, SandboxCgroupLaunchGuards) -> F + Send + 'static,
    ) -> Result<T, Status>
    where
        T: Send + 'static,
        F: Future<Output = Result<T, Status>> + Send + 'static,
    {
        validate_sandbox_id(&sandbox_id)?;
        let (claim, lock) = self.hold_sandbox(&sandbox_id).await?;
        let service = self.clone();
        let work = self.run_claimed_sandbox_work(claim, async move {
            service.check_slot_fence(&sandbox_id, fence.as_ref())?;
            work(service, sandbox_id, lock).await
        });
        tokio::time::timeout(WORK_LIMIT, work)
            .await
            .unwrap_or_else(|_| Err(Refusal::StepTimeout.status()))
    }

    /// The lease of the sandbox that a call works for: the lease that is
    /// stored under the sandbox identifier of the request, equal to it byte
    /// for byte. Without that lease the call answers
    /// [`Refusal::NotRunning`]: it reads nothing of another lease and asks
    /// nothing of a hypervisor.
    fn slot_lease(&self, sandbox_id: &str) -> Result<crate::net::SlotInfo, Status> {
        self.pool
            .get(sandbox_id)
            .map_err(slot_store_status)?
            .filter(|lease| lease.sandbox_id == sandbox_id)
            .ok_or_else(|| Refusal::NotRunning.status())
    }

    /// Runs `step` on the jail of the sandbox's running hypervisor.
    async fn slot_step<T: Send + 'static>(
        &self,
        sandbox_id: String,
        fence: Option<ExecutionFence>,
        step: impl FnOnce(&KernelJail<'_, HypervisorProcess<'_>>) -> Result<T, Status> + Send + 'static,
    ) -> Result<T, Status> {
        self.locked_slot_work(sandbox_id, fence, async move |service, sandbox_id, lock| {
            let (user, _) = user_and_group(&service.slot_lease(&sandbox_id)?);
            service
                .off_runtime("disk slot step", move || {
                    // The lock is held until the step has ended.
                    let _lock = lock;
                    let process = HypervisorProcess {
                        sandbox_id: &sandbox_id,
                        user,
                    };
                    let jail_root = format!("{JAIL_DIR}/firecracker/{sandbox_id}/root");
                    step(&KernelJail::open(
                        &process,
                        open_jail_root(Path::new(&jail_root)),
                    )?)
                })
                .await
        })
        .await
    }

    /// What the node manager holds in memory for the slot, `None` when it
    /// has no memory of the sandbox. It takes none of the sandbox's locks,
    /// so it answers while another call works.
    pub(super) fn held_in_slot(&self, sandbox_id: &str, index: u8) -> Option<SlotAnswer> {
        self.volume_slot_readers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(sandbox_id)
            .map(|reader| reader.answer(index))
    }

    pub(in super::super) async fn get_volume_slot(
        &self,
        request: Request<GetVolumeSlotRequest>,
    ) -> Result<Response<GetVolumeSlotResponse>, Status> {
        self.authorize_peer(&request, "GetVolumeSlot", ALLOW_NODE_ADMIN_OR_SBXMGR)?;
        let req = request.into_inner();
        let index = slot_index(req.slot_index)?;
        let file = self
            .slot_step(
                req.sandbox_id.clone(),
                req.execution_fence.clone(),
                move |jail| read(jail, index),
            )
            .await;
        let look = match file {
            Ok(shown) => Look::Made(shown),
            // Another call holds the sandbox, so its jail is not looked at.
            Err(refused) if Refusal::of(&refused) == Some(Refusal::SandboxBusy) => Look::NotMade,
            Err(refused) => return Err(refused),
        };
        let memory = self.held_in_slot(&req.sandbox_id, index);
        // Checked after both reads, so that both speak for one execution. A
        // busy call has had no other check: a caller of another execution
        // gets no answer.
        let execution_id = self.check_slot_fence(&req.sandbox_id, req.execution_fence.as_ref())?;
        Ok(Response::new(slot_answer(
            req.sandbox_id,
            execution_id,
            look,
            memory,
        )))
    }
}

#[cfg(test)]
mod tests;
