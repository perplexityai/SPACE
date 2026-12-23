//! Placeholder files for a Firecracker sandbox's empty disk slots. Firecracker
//! opens every drive of the configuration it boots, or of the snapshot it
//! loads, so each slot's file must be in the jail before the VMM starts.
//! Each launch rebuilds the jail, and jail cleanup removes the files with it.
use std::fs::File;
use std::path::Path;

use nix::unistd::{UnlinkatFlags, unlinkat};
use pplx_space_execution_spec::{EmptyDiskSlot, EmptyDiskSlots, RuntimeKind};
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
/// All or none: a failure removes the files this call created, so the jail
/// holds every slot or is as it was. Zero touches nothing, not even the jail
/// directory.
pub(super) fn stage(jail_root: &Path, slots: EmptyDiskSlots) -> Result<(), Status> {
    stage_with(jail_root, slots, EmptyDiskSlot::BYTES, remove)
}

fn remove(jail: &File, slot: EmptyDiskSlot) -> nix::Result<()> {
    unlinkat(jail, slot.file_name().as_str(), UnlinkatFlags::NoRemoveDir)
}

fn stage_with(
    jail_root: &Path,
    slots: EmptyDiskSlots,
    bytes: u64,
    remove: impl Fn(&File, EmptyDiskSlot) -> nix::Result<()>,
) -> Result<(), Status> {
    if slots.is_zero() {
        return Ok(());
    }
    let jail = trusted_paths::open_directory(jail_root)?;
    let mut created = Vec::new();
    let staged = slots.slots().try_for_each(|slot| {
        let stage_error = |code, message: &dyn std::fmt::Display| {
            Status::new(
                code,
                format!("stage empty disk {}: {message}", slot.drive_id()),
            )
        };
        // Never reuse a file: a retry must not hand a guest an earlier
        // guest's slot, and creation fails if any file is in the way.
        let file = trusted_paths::create_empty_file(&jail, slot.file_name().as_ref())
            .map_err(|error| stage_error(error.code(), &error.message()))?;
        created.push(slot);
        file.set_len(bytes)
            .map_err(|error| stage_error(tonic::Code::Internal, &error))
    });
    let Err(error) = staged else {
        return Ok(());
    };
    // Only what this call created: a name that was already taken is not ours.
    let left_behind: Vec<String> = created
        .into_iter()
        .rev()
        .filter_map(|slot| {
            remove(&jail, slot)
                .err()
                .map(|errno| format!("{} ({errno})", slot.file_name()))
        })
        .collect();
    if left_behind.is_empty() {
        return Err(error);
    }
    // The next launch removes the whole jail before it stages again.
    Err(Status::new(
        error.code(),
        format!(
            "{}; could not remove {}",
            error.message(),
            left_behind.join(", ")
        ),
    ))
}

#[cfg(test)]
mod tests;
