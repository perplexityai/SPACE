//! The public operation engine: the operation store facade with its
//! admission, claims, response reservations and sandbox quota; the driver
//! that runs a claimed operation; the inline runner; fork admission, its
//! payload codec and the fork operation store; the operation and fork
//! metrics; and the executors that act on a sandbox,
//! [`public_sandbox_operations`] (create, update and lifecycle) and
//! [`fork_operation_executor`]. The executors reach the api's sandbox
//! controller, and the lifecycle controller it holds, through
//! [`sandbox_provisioning`]; the lifecycle executor holds the lifecycle
//! controller alone. The template delete and memory-drop executors stay in
//! `pplx-space-api`, which re-exports the moved modules at their old paths.
//!
//! The fork executor and its operation store put this crate on
//! `pplx-space-accounts-store`'s and `pplx-space-snapshot-store`'s
//! `store_users`.

// The moved modules name the selection through api's old path.
use pplx_space_net_egress_profiles as egress_profiles;
pub mod fork_operation_executor;
pub mod fork_operation_store;
pub mod fork_operations;
pub mod inline_operations;
pub mod metrics {
    //! The metrics the operation engine records.

    pub mod operations;
    pub mod sandbox_fork;
}
pub mod public_api_error;
pub mod public_operation_driver;
pub mod public_operations;
pub mod public_sandbox_operations;
pub mod sandbox_provisioning;

#[cfg(test)]
mod test_support;
