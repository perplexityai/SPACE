mod os;

pub use os::*;
pub use pplx_space_pidfd_process::{
    ProcessHandle, ProcessHandleError, ProcessObserver, is_pid_alive, process_matches_program,
    require_network_namespace, signal_process, signal_raw_process, validate_process_pid,
    validate_raw_process_pid,
};

#[derive(Clone, Copy, Debug)]
pub enum JailerExecutable<'a> {
    LegacyPath(&'a str),
    Sealed(&'a crate::verity::SealedFile),
}
