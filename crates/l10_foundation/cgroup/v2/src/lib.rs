//! Reads the files of a cgroup v2 directory, requests a kill through `cgroup.kill`, and removes
//! descendant cgroups.

pub mod cpu;
pub mod cpuset;
pub mod flat_keyed;
pub mod io;
pub mod memory;
#[cfg(target_os = "linux")]
pub mod memory_events;
pub mod occupancy;
pub mod pressure;
pub mod removal;
