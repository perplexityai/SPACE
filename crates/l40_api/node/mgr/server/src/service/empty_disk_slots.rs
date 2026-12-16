//! Backing files for a Firecracker sandbox's empty disk slots. Firecracker
//! opens every drive of the configuration it boots, or of the snapshot it
//! loads, so each slot's file must be in the jail before the VMM starts.
//! Each launch rebuilds the jail, and jail cleanup removes the files with it.
use std::path::Path;

use pplx_space_execution_spec::RuntimeKind;
use pplx_space_node_runtime_core::boot::{EmptyDiskSlot, EmptyDiskSlots};
use tonic::Status;

use super::trusted_paths;

/// The slots a launch request asks for: the count a cold boot rendered, or
/// the count a restore's snapshot captured. The sender decides; the node never
/// reads it back from a staged configuration or its own settings. Older
/// senders leave it zero.
pub(super) fn requested(runtime: RuntimeKind, count: u32) -> Result<EmptyDiskSlots, Status> {
    let slots = EmptyDiskSlots::try_from(count)
        .map_err(|error| Status::invalid_argument(error.to_string()))?;
    if !slots.is_zero() && runtime != RuntimeKind::Firecracker {
        return Err(Status::invalid_argument(format!(
            "empty disk slots need Firecracker, not {runtime}"
        )));
    }
    Ok(slots)
}

/// Create the jail's slot files before the jail is handed to the sandbox UID.
/// Zero touches nothing, not even the jail directory. A failure can leave the
/// earlier slots' files behind; the next launch removes the whole jail before
/// it stages again.
pub(super) fn stage(jail_root: &Path, slots: EmptyDiskSlots) -> Result<(), Status> {
    stage_with_size(jail_root, slots, EmptyDiskSlot::BYTES)
}

fn stage_with_size(jail_root: &Path, slots: EmptyDiskSlots, bytes: u64) -> Result<(), Status> {
    if slots.is_zero() {
        return Ok(());
    }
    let jail = trusted_paths::open_directory(jail_root)?;
    for slot in slots.slots() {
        // Never reuse a file: a retry must not hand a guest an earlier
        // guest's slot, and creation fails if any file is in the way.
        let stage_error = |code, message: &dyn std::fmt::Display| {
            Status::new(
                code,
                format!("stage empty disk {}: {message}", slot.drive_id()),
            )
        };
        trusted_paths::create_empty_file(&jail, slot.file_name().as_ref())
            .map_err(|error| stage_error(error.code(), &error.message()))?
            .set_len(bytes)
            .map_err(|error| stage_error(tonic::Code::Internal, &error))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
