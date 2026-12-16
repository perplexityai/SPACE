//! The per-client live cap, which `pplx-space-sandbox-admission` owns; this
//! path keeps its callers unchanged. The tests here run the cap over this
//! crate's substrates.

pub use pplx_space_sandbox_admission::client_live_cap::*;

#[cfg(test)]
mod tests;
