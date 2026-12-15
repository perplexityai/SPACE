//! The sandbox-specific parts of SPACE's gRPC plumbing, which name
//! `pplx-space-sandbox-model`'s types and so sit above
//! `pplx-space-common-grpc`:
//!
//! - [`SandboxTraceContext`], the sandbox identity a call records on its
//!   spans, and [`record_sandbox_id`];
//! - the session-route-at-rest status marker
//!   ([`mark_session_route_at_rest`], [`session_route_at_rest`]) and the
//!   not-ready reason marker ([`mark_session_route_not_ready`],
//!   [`session_route_not_ready`]).

mod session_route;
mod trace;

pub use session_route::{
    SessionRouteAtRest, SessionRouteNotReady, SessionRouteNotReadyReason,
    mark_session_route_at_rest, mark_session_route_not_ready, mark_session_route_unrestorable,
    session_route_at_rest, session_route_not_ready,
};
pub use trace::{SandboxTraceContext, record_sandbox_id};
