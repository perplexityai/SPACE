//! The shielded completion of a cancelled wake lives in
//! `pplx_space_sandbox_lifecycle::controller::wake_completion`; this path
//! keeps the redrive's callers in this crate's tests unchanged.

pub(super) use pplx_space_sandbox_lifecycle::controller::wake_completion::wake_completion_redrive;
