//! Reads the files of a cgroup v2 directory, requests a kill through `cgroup.kill`, and removes
//! descendant cgroups.

pub mod cpuset;
pub mod memory;
pub mod occupancy;
pub mod removal;
