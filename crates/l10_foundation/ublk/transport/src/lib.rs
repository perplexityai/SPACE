//! Pieces of a ublk server that do not need a device: Linux capability
//! handling for its threads, and three ublk constants as upstream defines them.

#[cfg(target_os = "linux")]
pub mod linux_cap;
pub mod ublk_caps;
