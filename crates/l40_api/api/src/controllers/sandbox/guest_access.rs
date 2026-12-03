//! [`GuestAccess`]: the guest-access half of
//! [`SandboxController`](super::SandboxController): the in-guest `spaced`
//! calls, the runtime grant and port exposures. Its methods live in `spaced`,
//! `spaced/runtime_grant` and `ports`. `ingress` does not use it: it reads the
//! lifecycle's substrate and cluster admission through the controller,
//! connects with `spaced::connect_spaced_runtime_client`, and wakes a paused
//! sandbox through the controller's `action`.
//!
//! It is a view over the lifecycle ([`LifecycleController`]) and the route
//! signing authority, borrowed from the controller, so it may call the
//! lifecycle but not the controller; the lifecycle never calls it. The
//! controller keeps a one-line delegate for each of its methods that is `pub`
//! or that something outside guest access calls (`guest_access_delegates`).

use std::sync::Arc;

use pplx_space_api_route::ed25519::SpaceApiRouteEd25519Authority;

use super::lifecycle_controller::LifecycleController;

#[derive(Clone, Copy)]
pub(crate) struct GuestAccess<'a> {
    pub(super) lifecycle: &'a LifecycleController,
    pub(super) route_ed25519_authority: &'a Option<Arc<SpaceApiRouteEd25519Authority>>,
}

impl<'a> GuestAccess<'a> {
    pub(super) fn new(
        lifecycle: &'a LifecycleController,
        route_ed25519_authority: &'a Option<Arc<SpaceApiRouteEd25519Authority>>,
    ) -> Self {
        Self {
            lifecycle,
            route_ed25519_authority,
        }
    }
}
