//! The read call of the node manager for one disk slot.

use std::path::Path;
use std::sync::PoisonError;

use pplx_space_node_runtime_core::volume_slot::volumes::{SlotAnswer, SlotReader};
use tonic::{Code, Request, Response, Status};

use super::super::runtime::registered_firecracker_pid;
use super::super::trusted_paths::canonical_sandbox_id;
use super::super::validation::validate_sandbox_id;
use super::super::{
    ALLOW_NODE_ADMIN_OR_SBXMGR, JAIL_DIR, NodeManagerService, RUN_DIR, slot_store_status,
};
use super::{
    FileNumbers, JailedProcess, KernelJail, LOOK_LIMIT, Refusal, open_jail_root, open_process_root,
    read,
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
    // A sandbox's count of slots is a u8 too, and every index is below it.
    u8::try_from(index)
        .ok()
        .filter(|index| *index < u8::MAX)
        .ok_or_else(|| Refusal::NoSuchSlot.status())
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
pub(super) enum Look {
    /// No place for a look was free, or the process pinned under the
    /// registered number was not shown to be the registered one.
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
    let (held, volume_id) = match memory {
        Some(SlotAnswer::Held(holder)) => {
            let held = if holder.leaving {
                VolumeSlotHeld::Leaving
            } else {
                VolumeSlotHeld::Mountable
            };
            (held, holder.volume_id)
        }
        Some(SlotAnswer::Empty) | None if empty => (VolumeSlotHeld::None, String::new()),
        // A slot kept for a volume with no call to the guest yet, or no
        // proof that the slot is empty.
        Some(SlotAnswer::Empty | SlotAnswer::NotKnown) | None => {
            (VolumeSlotHeld::Unspecified, String::new())
        }
    };
    GetVolumeSlotResponse {
        bound: shown.map(shown_file),
        file_read,
        held: held.into(),
        volume_id,
        // The holder names no attachment yet.
        attachment_id: String::new(),
        sandbox_id,
        execution_id,
    }
}

/// Looks at slot `index` in the jail of the sandbox's running hypervisor,
/// which runs as `user`.
fn kernel_look(sandbox_id: &str, user: u32, index: u8) -> Result<Look, Status> {
    let process = HypervisorProcess { sandbox_id, user };
    let jail_root = format!("{JAIL_DIR}/firecracker/{sandbox_id}/root");
    let jail = KernelJail::open(&process, open_jail_root(Path::new(&jail_root)))?;
    let Some(jail) = jail else {
        return Ok(Look::NotMade);
    };
    Ok(Look::Made(read(&jail, index)?))
}

/// What the node held of a slot over a whole look. What changed while the
/// jail was looked at need not fit what the look saw, so it is not known.
fn held_throughout(before: Option<SlotAnswer>, after: Option<SlotAnswer>) -> Option<SlotAnswer> {
    if before == after {
        after
    } else {
        Some(SlotAnswer::NotKnown)
    }
}

impl NodeManagerService {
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

    /// Runs `look` on a thread of its own when one of the node's places for a
    /// look is free, and waits for it no longer than [`LOOK_LIMIT`].
    ///
    /// The thread keeps its place until the look ends, so looks that hang are
    /// never more than the places. It is none of the runtime's blocking
    /// threads and the shutdown drain does not count it.
    async fn bounded_look(
        &self,
        look: impl FnOnce() -> Result<Look, Status> + Send + 'static,
    ) -> Result<Look, Status> {
        let Ok(place) = self.volume_slot_looks.clone().try_acquire_owned() else {
            return Ok(Look::NotMade);
        };
        let (answer, answered) = tokio::sync::oneshot::channel();
        let span = tracing::Span::current();
        std::thread::Builder::new()
            .name("disk-slot-look".to_owned())
            .spawn(move || {
                let looked = span.in_scope(look);
                drop(place);
                // Nobody takes the answer after the limit.
                let _ = answer.send(looked);
            })
            .map_err(|error| {
                Status::unavailable(format!("no thread for the look at a disk slot: {error}"))
            })?;
        match tokio::time::timeout(LOOK_LIMIT, answered).await {
            Ok(Ok(looked)) => looked,
            Ok(Err(_)) => Err(Status::internal("the look at a disk slot did not finish")),
            Err(_) => Err(Refusal::StepTimeout.status()),
        }
    }

    /// Reads one slot, with `look` for the jail and `held` for the node's
    /// memory of the slot.
    ///
    /// It takes no lock of the sandbox, so nothing that ends or changes the
    /// sandbox waits for a look. The sandbox's execution and lease are
    /// checked before the look and again after both reads.
    pub(super) async fn read_volume_slot(
        &self,
        sandbox_id: String,
        fence: Option<ExecutionFence>,
        look: impl FnOnce(u32) -> Result<Look, Status> + Send + 'static,
        held: impl Fn() -> Option<SlotAnswer>,
    ) -> Result<GetVolumeSlotResponse, Status> {
        validate_sandbox_id(&sandbox_id)?;
        self.check_slot_fence(&sandbox_id, fence.as_ref())?;
        let lease = self.slot_lease(&sandbox_id)?;
        let (user, _) = user_and_group(&lease);
        let before = held();
        let looked = self.bounded_look(move || look(user)).await;
        let held = held_throughout(before, held());
        // The sandbox can have a new execution by now, or no lease. A caller
        // of an execution that ended gets no answer and no other refusal.
        let execution_id = self.check_slot_fence(&sandbox_id, fence.as_ref())?;
        // A lease that was released and taken again under the same fence is
        // another one: what the look saw belongs to the first.
        let now = self.slot_lease(&sandbox_id)?;
        if (now.slot, now.generation) != (lease.slot, lease.generation) {
            return Err(Refusal::NotRunning.status());
        }
        Ok(slot_answer(sandbox_id, execution_id, looked?, held))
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

    /// How many slots the sandbox has, when the node manager has it in
    /// memory.
    fn known_slot_count(&self, sandbox_id: &str) -> Option<u8> {
        self.volume_slot_readers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(sandbox_id)
            .map(SlotReader::count)
    }

    pub(in super::super) async fn get_volume_slot(
        &self,
        request: Request<GetVolumeSlotRequest>,
    ) -> Result<Response<GetVolumeSlotResponse>, Status> {
        self.authorize_peer(&request, "GetVolumeSlot", ALLOW_NODE_ADMIN_OR_SBXMGR)?;
        let req = request.into_inner();
        let index = slot_index(req.slot_index)?;
        let looked_at = req.sandbox_id.clone();
        let asked_of = req.sandbox_id.clone();
        let past_count = self
            .known_slot_count(&req.sandbox_id)
            .is_some_and(|count| index >= count);
        let answer = self
            .read_volume_slot(
                req.sandbox_id,
                req.execution_fence,
                move |user| match past_count {
                    true => Ok(Look::NotMade),
                    false => kernel_look(&looked_at, user, index),
                },
                || self.held_in_slot(&asked_of, index),
            )
            .await?;
        // Refused after the read: a caller of an execution that ended still
        // gets the refusal of its fence, and a look that was not made because
        // all were busy does not turn into an answer.
        if past_count {
            return Err(Refusal::NoSuchSlot.status());
        }
        Ok(Response::new(answer))
    }
}

#[cfg(test)]
mod tests;
