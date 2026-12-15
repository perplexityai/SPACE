//! Backing files for a Firecracker sandbox's empty disk slots. Firecracker
//! opens every drive of the configuration it boots, or of the snapshot it
//! loads, so each slot's file must be in the jail before the VMM starts.
//! Each launch rebuilds the jail, and jail cleanup removes the files with it.
use std::path::Path;

use pplx_space_node_runtime_core::boot::{
    EmptyDiskSlot, EmptyDiskSlots, cold_boot_empty_disk_slots,
};
use tonic::Status;

use super::trusted_paths;

/// Create the jail's slot files before the jail is handed to the sandbox
/// UID. A cold boot stages the slots its staged configuration declares. A
/// restore stages every slot: its snapshot keeps the drives of the VM it was
/// taken from, whatever this node's slot setting is now, and Firecracker
/// never opens a file its snapshot does not name.
pub(super) fn stage(jail_root: &Path, snapshot_restore: bool) -> Result<EmptyDiskSlots, Status> {
    let jail = trusted_paths::open_directory(jail_root)?;
    let slots = if snapshot_restore {
        EmptyDiskSlots::ALL
    } else {
        let config = trusted_paths::open_regular_file(&jail, "vm-config.json".as_ref())?;
        let config = serde_json::from_reader(std::io::BufReader::new(config))
            .map_err(|error| Status::internal(format!("read staged boot config: {error}")))?;
        cold_boot_empty_disk_slots(&config)
            .map_err(|error| Status::failed_precondition(error.to_string()))?
    };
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
            .set_len(EmptyDiskSlot::BYTES)
            .map_err(|error| stage_error(tonic::Code::Internal, &error))?;
    }
    Ok(slots)
}

#[cfg(test)]
mod tests;
