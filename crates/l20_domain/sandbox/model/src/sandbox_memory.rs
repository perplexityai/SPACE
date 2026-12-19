//! Host memory a sandbox VM's cgroup needs for its guest RAM. Node-manager
//! sets `memory.max` and admits leases in this unit, and sandbox pods request
//! it, so every side derives it here.

use std::num::NonZeroU64;

/// Fixed per-VM cgroup memory beyond guest RAM, for the VMM and its host-side
/// allocations.
pub const DEFAULT_SANDBOX_MEMORY_HEADROOM_MIB: u64 = 128;

/// Host memory a VM's cgroup needs beyond `guest_memory_mib` of guest RAM:
/// `fixed_headroom_mib`, plus, when `guest_mib_per_headroom_mib` is set, one
/// MiB per that many MiB of guest RAM. Host and EPT page tables for guest RAM
/// grow with the guest, so a fixed headroom alone is too small for big guests.
pub fn sandbox_memory_headroom_for_guest_mib(
    guest_memory_mib: u64,
    fixed_headroom_mib: u64,
    guest_mib_per_headroom_mib: Option<NonZeroU64>,
) -> u64 {
    let scaled_mib =
        guest_mib_per_headroom_mib.map_or(0, |per_mib| guest_memory_mib.div_ceil(per_mib.get()));
    fixed_headroom_mib.saturating_add(scaled_mib)
}

/// Cgroup memory for `guest_memory_mib` of guest RAM with the default fixed
/// headroom and the optional scaled headroom.
pub fn sandbox_cgroup_memory_mib_for_guest(
    guest_memory_mib: u64,
    guest_mib_per_headroom_mib: Option<NonZeroU64>,
) -> u64 {
    guest_memory_mib.saturating_add(sandbox_memory_headroom_for_guest_mib(
        guest_memory_mib,
        DEFAULT_SANDBOX_MEMORY_HEADROOM_MIB,
        guest_mib_per_headroom_mib,
    ))
}
