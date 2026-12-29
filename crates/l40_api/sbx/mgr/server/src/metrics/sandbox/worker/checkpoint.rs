//! Scheduled and manual checkpoints.

use super::*;

/// A checkpoint refused because the sandbox's record does not give its empty
/// disk slot count and a look at the VM's jail failed. A jail that is not
/// there does not count here.
pub fn sandbox_checkpoint_refused_jail_unread() {
    counter("sandbox.checkpoint.refused_jail_unread", 1, &[]);
}
