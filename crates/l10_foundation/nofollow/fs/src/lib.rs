//! Filesystem operations beneath a directory that never follow a symlink,
//! for a privileged process working in a tree that a less trusted one can
//! write.

pub mod contained_copy;
#[cfg(target_os = "linux")]
pub mod same_mount;
