// Ported from AgentENV crates/linux-cap/src/lib.rs L1-211 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
use std::fs;
use std::io;

pub const CAP_NET_ADMIN: i32 = 12;
pub const CAP_SYS_ADMIN: i32 = 21;

const PR_CAP_AMBIENT: libc::c_int = 47;
const PR_CAP_AMBIENT_RAISE: libc::c_ulong = 2;
const PR_CAP_AMBIENT_CLEAR_ALL: libc::c_ulong = 4;
const LINUX_CAPABILITY_VERSION_3: u32 = 0x2008_0522;
const CAPABILITY_SET_COUNT: usize = 2;
const CAPABILITIES_PER_SET: usize = u32::BITS as usize;
const MAX_CAPABILITY: usize = CAPABILITY_SET_COUNT * CAPABILITIES_PER_SET;

#[repr(C)]
struct CapabilityHeader {
    version: u32,
    pid: i32,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct CapabilityData {
    effective: u32,
    permitted: u32,
    inheritable: u32,
}

fn invalid_capability() -> io::Error {
    io::Error::from_raw_os_error(libc::EINVAL)
}

fn capability_masks(capabilities: &[i32]) -> io::Result<[u32; CAPABILITY_SET_COUNT]> {
    let mut masks = [0u32; CAPABILITY_SET_COUNT];
    for capability in capabilities {
        let capability = usize::try_from(*capability).map_err(|_| invalid_capability())?;
        if capability >= MAX_CAPABILITY {
            return Err(invalid_capability());
        }
        let word = masks
            .get_mut(capability / CAPABILITIES_PER_SET)
            .ok_or_else(invalid_capability)?;
        *word |= 1u32 << (capability % CAPABILITIES_PER_SET);
    }
    Ok(masks)
}

fn capability_mask(capability: i32) -> io::Result<u64> {
    let capability = usize::try_from(capability).map_err(|_| invalid_capability())?;
    if capability >= MAX_CAPABILITY {
        return Err(invalid_capability());
    }
    Ok(1u64 << capability)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CapabilitySets {
    inheritable: u64,
    permitted: u64,
    effective: u64,
}

impl CapabilitySets {
    pub fn from_proc_status(status: &str) -> io::Result<Self> {
        fn field(status: &str, name: &str) -> io::Result<u64> {
            let value = status
                .lines()
                .find_map(|line| line.strip_prefix(name))
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("{name} is missing from /proc/thread-self/status"),
                    )
                })?;
            // `from_str_radix` alone also takes a sign and more than 16
            // digits, which the kernel does not write.
            let value = value.trim();
            Some(value)
                .filter(|hex| hex.len() <= 16 && hex.bytes().all(|byte| byte.is_ascii_hexdigit()))
                .and_then(|hex| u64::from_str_radix(hex, 16).ok())
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("{name} is not 1 to 16 hex digits"),
                    )
                })
        }

        Ok(Self {
            inheritable: field(status, "CapInh:")?,
            permitted: field(status, "CapPrm:")?,
            effective: field(status, "CapEff:")?,
        })
    }

    /// The sets of the calling thread, read from `/proc/thread-self/status`.
    pub fn current() -> io::Result<Self> {
        Self::from_proc_status(&fs::read_to_string("/proc/thread-self/status")?)
    }

    /// Return whether a capability can be delegated through the ambient set:
    /// it must be inheritable, permitted, and currently effective.
    pub fn is_delegable(self, capability: i32) -> io::Result<bool> {
        let mask = capability_mask(capability)?;
        Ok(
            self.inheritable & mask != 0
                && self.permitted & mask != 0
                && self.effective & mask != 0,
        )
    }

    pub fn effective(self, capability: i32) -> io::Result<bool> {
        Ok(self.effective & capability_mask(capability)? != 0)
    }
}

/// Return whether every capability is effective in the calling thread.
pub fn has_effective_capabilities(capabilities: &[i32]) -> io::Result<bool> {
    let sets = CapabilitySets::current()?;
    capabilities.iter().try_fold(true, |present, capability| {
        sets.effective(*capability)
            .map(|effective| present && effective)
    })
}

/// Clear all ambient capabilities from the current process.
pub fn clear_ambient_capabilities() -> io::Result<()> {
    // SAFETY: prctl is called with the documented PR_CAP_AMBIENT_CLEAR_ALL
    // operation and no pointer arguments.
    let rc = unsafe { libc::prctl(PR_CAP_AMBIENT, PR_CAP_AMBIENT_CLEAR_ALL, 0, 0, 0) };
    if rc == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

fn set_capability_sets(capabilities: &[i32]) -> io::Result<()> {
    let masks = capability_masks(capabilities)?;
    let header = CapabilityHeader {
        version: LINUX_CAPABILITY_VERSION_3,
        pid: 0,
    };
    let data = masks.map(|mask| CapabilityData {
        effective: mask,
        permitted: mask,
        inheritable: mask,
    });
    // SAFETY: capset receives a version-3 header and the required two-element
    // data array, both valid for the duration of the syscall.
    let rc = unsafe { libc::syscall(libc::SYS_capset, &header, data.as_ptr()) };
    if rc == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

/// Remove `capability` from the effective set of the calling thread only,
/// keeping it permitted. Linux capabilities are per thread, so other threads
/// of the process keep theirs.
///
/// This is not a security boundary: the capability stays permitted, so the
/// same thread can raise it again with `capset`. The drop exists for the
/// thread that serves a ublk queue. The kernel driver scans partitions when
/// a device starts unless a queue fetched its requests without
/// `CAP_SYS_ADMIN`, and a server that dies during that scan leaves a device
/// that can be neither recovered nor deleted.
pub fn drop_effective_capability_for_current_thread(capability: i32) -> io::Result<()> {
    let mask = capability_mask(capability)?;
    let header = CapabilityHeader {
        version: LINUX_CAPABILITY_VERSION_3,
        pid: 0,
    };
    let mut data = [CapabilityData {
        effective: 0,
        permitted: 0,
        inheritable: 0,
    }; CAPABILITY_SET_COUNT];
    // SAFETY: capget receives a version-3 header and the required two-element
    // data array, both valid for the duration of the syscall.
    let rc = unsafe { libc::syscall(libc::SYS_capget, &header, data.as_mut_ptr()) };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    data[0].effective &= !(mask as u32);
    data[1].effective &= !((mask >> u32::BITS) as u32);
    // SAFETY: as above, for capset.
    let rc = unsafe { libc::syscall(libc::SYS_capset, &header, data.as_ptr()) };
    if rc == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

fn raise_ambient_capability(capability: i32) -> io::Result<()> {
    capability_mask(capability)?;
    let capability = libc::c_ulong::try_from(capability).map_err(|_| invalid_capability())?;
    // SAFETY: prctl is called with the documented PR_CAP_AMBIENT_RAISE
    // operation and a validated Linux capability number.
    let rc = unsafe { libc::prctl(PR_CAP_AMBIENT, PR_CAP_AMBIENT_RAISE, capability, 0, 0) };
    if rc == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

/// Replace the current process capability sets with exactly `capabilities`
/// and raise those capabilities into the ambient set for the next `exec`.
/// The capability bounding set is intentionally left unchanged.
///
/// This function performs only validation and Linux syscalls, so callers may
/// use it from a `pre_exec` closure.
///
/// Like every capability call it changes the calling thread only: in a
/// process with more threads, the other threads keep their sets.
///
/// A list that fails validation changes nothing. The kernel can refuse the
/// `capset` call after the ambient set was cleared; the ambient set is then
/// empty.
pub fn configure_current_process_capabilities(capabilities: &[i32]) -> io::Result<()> {
    capability_masks(capabilities)?;
    clear_ambient_capabilities()?;
    set_capability_sets(capabilities)?;
    for capability in capabilities {
        raise_ambient_capability(*capability)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod added_tests;
