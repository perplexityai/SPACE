//! The public operation engine's core: the operation store facade with its
//! admission, claims, response reservations and sandbox quota; the driver
//! that runs a claimed operation; the inline runner; fork admission, its
//! payload codec and the fork operation store; and the operation and fork
//! metrics. The executors that act on a sandbox or template stay in
//! `pplx-space-api`, which re-exports these modules at their old paths.

// The moved modules name the selection through api's old path.
use pplx_space_net_egress_profiles as egress_profiles;
pub mod fork_operation_store;
pub mod fork_operations;
pub mod inline_operations;
pub mod metrics {
    //! The metrics the operation engine records.

    pub mod operations;
    pub mod sandbox_fork;
}
mod public_api_error;
pub mod public_operation_driver;
pub mod public_operations;

#[cfg(test)]
mod test_support;
