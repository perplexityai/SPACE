//! Cluster-wide sandbox activation admission, which
//! `pplx-space-sandbox-admission` owns; this path keeps its callers unchanged.

pub use pplx_space_sandbox_admission::cluster_admission::*;

#[cfg(test)]
mod direct_inventory_tests;
