//! [`GuestAccess`]: the guest-access half of
//! [`SandboxController`]: the in-guest `spaced` calls, the runtime grant and
//! port exposures. Its methods live in `spaced`, `spaced/runtime_grant` and
//! `ports`; `ingress` reaches them through the controller.
//!
//! It is a view borrowed from the controller, so it may call the lifecycle
//! ([`SandboxLifecycle`]) and the controller; the lifecycle never calls it.
//! The controller keeps a one-line delegate for each method something outside
//! it calls (`guest_access_delegates`).

use super::SandboxController;
use super::sandbox_lifecycle::SandboxLifecycle;

#[derive(Clone, Copy)]
pub(crate) struct GuestAccess<'a> {
    pub(super) controller: &'a SandboxController,
    pub(super) lifecycle: &'a SandboxLifecycle,
}

impl<'a> GuestAccess<'a> {
    pub(super) fn new(controller: &'a SandboxController) -> Self {
        Self {
            controller,
            lifecycle: &controller.lifecycle,
        }
    }
}
