//! The volume slots of the simulated worker.
//!
//! A sandbox has no drive slot until a test gives the worker a count with
//! [`SimState::set_volume_slots_per_sandbox`]. `AttachVolume` puts a volume
//! into the slot the request names and `DetachVolume` takes it out again. The
//! simulator has no disk and no guest: a test names the step that is to fail
//! with [`SimState::fail_next_volume_step`] and reads what happened from
//! [`SimState::volume_slots`] and [`SimState::volume_steps`].

use std::collections::{BTreeMap, HashMap, HashSet};

use pplx_space_node_api_client::proto::{
    AttachMount, AttachVolumeRequest, AttachVolumeResponse, DetachVolumeRequest,
    DetachVolumeResponse, VolumeAccess, VolumeCleanupEvidence,
    attach_volume_response::Outcome as AttachOutcome,
    detach_volume_response::Outcome as DetachOutcome,
};
use tonic::Status;

use crate::state::SimState;

/// A step that fails the next time a volume call reaches it. Each fault is
/// used up by one call, and one attach uses up one mount fault at most.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SimVolumeFault {
    /// The guest path holds entries; the disk is not put into the slot.
    PathNotEmpty,
    /// The disk does not reach the slot.
    DeviceAttach,
    /// The guest mount fails and the disk is taken out of the slot again.
    Mount,
    /// The guest mount fails and the disk cannot be taken out: it stays in
    /// the slot, not mounted.
    MountAndDeviceDetach,
    /// The attach succeeds and its reply is lost: the call ends UNAVAILABLE.
    LostAttachReply,
    /// The guest does not unmount.
    Unmount,
    /// The guest unmounts and the disk stays in the slot.
    DeviceDetach,
}

/// How often the simulator took each step. A refused call adds to none.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct SimVolumeSteps {
    pub device_attaches: u32,
    pub mounts: u32,
    pub unmounts: u32,
    pub device_detaches: u32,
}

/// What one slot of a sandbox holds.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SimVolumeSlot {
    pub slot: u32,
    pub volume_id: String,
    pub attach_operation_id: String,
    pub path: String,
    pub subpath: Option<String>,
    pub filesystem_uuid: String,
    pub access: VolumeAccess,
    pub mounted: bool,
}

#[derive(Default)]
pub(crate) struct SimVolumes {
    slots_per_sandbox: u32,
    slots: HashMap<String, BTreeMap<u32, SimVolumeSlot>>,
    read_only: HashSet<String>,
    faults: Vec<SimVolumeFault>,
    steps: SimVolumeSteps,
    attaches: HashMap<String, (AttachVolumeRequest, AttachVolumeResponse)>,
    detaches: HashMap<String, (DetachVolumeRequest, DetachVolumeResponse)>,
}

fn evidence(disconnected: bool, never_exposed_to_workload: bool) -> Option<VolumeCleanupEvidence> {
    Some(VolumeCleanupEvidence {
        disconnected,
        never_exposed_to_workload,
    })
}

// The first answer to an operation_id stands. The same request reads it
// again; other input under the ID is a caller error and changes nothing.
fn first_answer<Q: PartialEq, R: Clone>(
    journal: &HashMap<String, (Q, R)>,
    operation_id: &str,
    request: &Q,
) -> Option<Result<R, Status>> {
    let (first, reply) = journal.get(operation_id)?;
    Some(if first == request {
        Ok(reply.clone())
    } else {
        Err(other_input())
    })
}

fn other_input() -> Status {
    Status::already_exists("operation_id was used with other input")
}

impl SimVolumes {
    /// Drops the slots of a sandbox whose VM is gone. The answers that its
    /// operations got stay.
    pub(crate) fn drop_sandbox(&mut self, sandbox_id: &str) {
        self.slots.remove(sandbox_id);
    }

    fn take(&mut self, fault: SimVolumeFault) -> bool {
        let found = self.faults.iter().position(|next| *next == fault);
        found.map(|index| self.faults.remove(index)).is_some()
    }

    // The mount fault that was queued first, of either kind.
    fn take_mount_fault(&mut self) -> Option<SimVolumeFault> {
        let found = self.faults.iter().position(|next| {
            matches!(
                next,
                SimVolumeFault::Mount | SimVolumeFault::MountAndDeviceDetach
            )
        })?;
        Some(self.faults.remove(found))
    }

    fn in_sandbox(&self, sandbox_id: &str, volume_id: &str) -> bool {
        self.slots
            .get(sandbox_id)
            .is_some_and(|slots| slots.values().any(|held| held.volume_id == volume_id))
    }

    /// The one check that keeps a volume in at most one slot of this worker,
    /// whichever sandbox the slot belongs to. A detach that finds no
    /// attachment asks the same question before it says that the disk is
    /// out. Nothing else in this table relies on it: a slot is found by its
    /// sandbox and number, and a detach by the attach operation it names.
    fn already_attached(&self, volume_id: &str) -> bool {
        self.slots
            .keys()
            .any(|sandbox_id| self.in_sandbox(sandbox_id, volume_id))
    }

    pub(crate) fn attach(
        &mut self,
        request: AttachVolumeRequest,
        running: bool,
    ) -> Result<AttachVolumeResponse, Status> {
        request
            .validate()
            .map_err(|error| Status::invalid_argument(error.to_string()))?;
        let [mount] = request.mounts.as_slice() else {
            return Err(Status::unimplemented("the simulator takes one mount"));
        };
        // The two calls share one space of operation_id: under the ID of a
        // detach an attach is other input.
        if self.detaches.contains_key(&request.operation_id) {
            return Err(other_input());
        }
        if let Some(answer) = first_answer(&self.attaches, &request.operation_id, &request) {
            return answer;
        }
        let (outcome, cleanup) = self.attach_new(&request, mount, running);
        let reply = AttachVolumeResponse {
            outcome: outcome.into(),
            cleanup,
        };
        self.attaches
            .insert(request.operation_id.clone(), (request, reply));
        if outcome == AttachOutcome::Attached && self.take(SimVolumeFault::LostAttachReply) {
            return Err(Status::unavailable("the reply was lost"));
        }
        Ok(reply)
    }

    fn attach_new(
        &mut self,
        request: &AttachVolumeRequest,
        mount: &AttachMount,
        running: bool,
    ) -> (AttachOutcome, Option<VolumeCleanupEvidence>) {
        if self.already_attached(&request.volume_id) {
            return (AttachOutcome::VolumeAlreadyAttached, None);
        }
        // A refusal below takes no step, so it proves the disk unused exactly
        // when no slot of the sandbox holds the volume.
        let unused = if self.in_sandbox(&request.sandbox_id, &request.volume_id) {
            None
        } else {
            evidence(true, true)
        };
        if !running {
            return (AttachOutcome::SandboxNotRunning, unused);
        }
        // A sandbox that started without a drive slot cannot take a disk
        // while it runs.
        if self.slots_per_sandbox == 0 {
            return (AttachOutcome::LiveAttachUnsupported, unused);
        }
        if request.slot >= self.slots_per_sandbox {
            return (AttachOutcome::SlotOutOfRange, unused);
        }
        let taken = self
            .slots
            .get(&request.sandbox_id)
            .is_some_and(|slots| slots.contains_key(&request.slot));
        if taken {
            return (AttachOutcome::SlotTaken, unused);
        }
        let access = mount.access();
        if access == VolumeAccess::Write && self.read_only.contains(&request.volume_id) {
            return (AttachOutcome::ReadOnly, unused);
        }
        if self.take(SimVolumeFault::PathNotEmpty) {
            return (AttachOutcome::PathNotEmpty, unused);
        }

        self.steps.device_attaches += 1;
        if self.take(SimVolumeFault::DeviceAttach) {
            return (AttachOutcome::DeviceAttachFailed, unused);
        }
        self.steps.mounts += 1;
        let fault = self.take_mount_fault();
        let mounted = fault != Some(SimVolumeFault::Mount);
        let stuck = fault == Some(SimVolumeFault::MountAndDeviceDetach);
        if !mounted || stuck {
            self.steps.device_detaches += 1;
        }
        if mounted || stuck {
            let held = SimVolumeSlot {
                slot: request.slot,
                volume_id: request.volume_id.clone(),
                attach_operation_id: request.operation_id.clone(),
                path: mount.path.clone(),
                subpath: mount.subpath.clone(),
                filesystem_uuid: request.filesystem_uuid.clone(),
                access,
                mounted: !stuck,
            };
            self.slots
                .entry(request.sandbox_id.clone())
                .or_default()
                .insert(request.slot, held);
        }
        match (mounted, stuck) {
            (true, false) => (AttachOutcome::Attached, None),
            // The guest saw the disk, so the workload may have read it.
            (false, false) => (AttachOutcome::MountFailed, evidence(true, false)),
            (_, true) => (AttachOutcome::MountFailed, evidence(false, false)),
        }
    }

    pub(crate) fn detach(
        &mut self,
        request: DetachVolumeRequest,
        running: bool,
    ) -> Result<DetachVolumeResponse, Status> {
        request
            .validate()
            .map_err(|error| Status::invalid_argument(error.to_string()))?;
        if !request.all_mounts {
            return Err(Status::unimplemented(
                "the simulator removes all mounts or none",
            ));
        }
        if self.attaches.contains_key(&request.operation_id) {
            return Err(other_input());
        }
        if let Some(answer) = first_answer(&self.detaches, &request.operation_id, &request) {
            return answer;
        }
        let (outcome, cleanup) = self.detach_new(&request, running);
        let reply = DetachVolumeResponse {
            outcome: outcome.into(),
            cleanup,
        };
        self.detaches
            .insert(request.operation_id.clone(), (request, reply));
        Ok(reply)
    }

    fn detach_new(
        &mut self,
        request: &DetachVolumeRequest,
        running: bool,
    ) -> (DetachOutcome, Option<VolumeCleanupEvidence>) {
        if !running {
            return (DetachOutcome::SandboxNotRunning, None);
        }
        let found = self.slots.get(&request.sandbox_id).and_then(|slots| {
            slots.values().find(|held| {
                held.volume_id == request.volume_id
                    && held.attach_operation_id == request.attach_operation_id
            })
        });
        let Some(SimVolumeSlot { slot, mounted, .. }) = found.cloned() else {
            // Another sandbox of the worker can hold the disk.
            let disconnected = !self.already_attached(&request.volume_id);
            return (
                DetachOutcome::AttachmentNotFound,
                evidence(disconnected, false),
            );
        };
        if mounted {
            self.steps.unmounts += 1;
            if self.take(SimVolumeFault::Unmount) {
                return (DetachOutcome::UnmountFailed, None);
            }
        }
        self.steps.device_detaches += 1;
        let failed = self.take(SimVolumeFault::DeviceDetach);
        if let Some(slots) = self.slots.get_mut(&request.sandbox_id) {
            if failed {
                if let Some(held) = slots.get_mut(&slot) {
                    held.mounted = false;
                }
            } else {
                slots.remove(&slot);
            }
        }
        if failed {
            return (DetachOutcome::DeviceDetachFailed, None);
        }
        (DetachOutcome::Detached, evidence(true, false))
    }
}

impl SimState {
    /// The filled slots of a sandbox, in slot order.
    pub async fn volume_slots(&self, sandbox_id: &str) -> Vec<SimVolumeSlot> {
        self.with_volumes(sandbox_id, |volumes, _| {
            let slots = volumes.slots.get(sandbox_id);
            slots.map_or_else(Vec::new, |slots| slots.values().cloned().collect())
        })
        .await
    }

    pub async fn volume_steps(&self) -> SimVolumeSteps {
        self.volumes().steps
    }

    pub async fn fail_next_volume_step(&self, fault: SimVolumeFault) {
        self.volumes().faults.push(fault);
    }

    /// From now on the volume's disk can only be attached with READ access.
    pub async fn set_volume_read_only(&self, volume_id: &str) {
        self.volumes().read_only.insert(volume_id.to_owned());
    }

    /// The number of drive slots every sandbox of this worker has. It is 0
    /// until a test sets it.
    pub async fn set_volume_slots_per_sandbox(&self, slots: u32) {
        self.volumes().slots_per_sandbox = slots;
    }
}

#[cfg(test)]
mod tests;
