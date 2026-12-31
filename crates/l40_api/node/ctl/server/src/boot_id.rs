//! The boot this node is in (`NodeCtlStatus.boot_id`), so that the cluster can
//! tell a node that rebooted from one that did not.

use std::io;

/// Where node-ctl reads the boot id from. A trait so a test can stand in for
/// the kernel.
pub(crate) trait BootIdSource {
    fn read(&self) -> io::Result<String>;
}

/// The kernel's own boot id, the same for every process until the next boot.
pub(crate) struct KernelBootId;

impl BootIdSource for KernelBootId {
    fn read(&self) -> io::Result<String> {
        std::fs::read_to_string("/proc/sys/kernel/random/boot_id")
    }
}

/// The boot id in its 36 character lower-case form, or `None` when it can't be
/// read or isn't a UUID. A value is never made up: the cluster takes an absent
/// one as not known.
pub(crate) fn read(source: &impl BootIdSource) -> Option<String> {
    let text = match source.read() {
        Ok(text) => text,
        Err(error) => {
            tracing::warn!(%error, "failed to read the boot id; publishing none");
            return None;
        }
    };
    match uuid::Uuid::try_parse(text.trim()) {
        Ok(id) => Some(id.to_string()),
        Err(error) => {
            tracing::warn!(%error, "the boot id is not a UUID; publishing none");
            None
        }
    }
}

#[cfg(test)]
mod tests;
