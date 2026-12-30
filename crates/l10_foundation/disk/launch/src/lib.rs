//! What a disk server is started with, and messages that it and the one who
//! starts it share: the command line, the hand-over of a volume, the asks for
//! pieces of a layer, giving up root, and whether a process has ended. It reads
//! and writes no database and no object storage.

#[cfg(target_os = "linux")]
pub mod ask;
#[cfg(target_os = "linux")]
pub mod drop_user;
mod flags;
#[cfg(target_os = "linux")]
pub mod hand;
#[cfg(target_os = "linux")]
pub mod process;

pub use flags::{Flags, Recovery, RoomLimits, Spec};
