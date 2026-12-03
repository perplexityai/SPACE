//! The `Substrate` wrapper moved to `pplx-space-sandbox-lifecycle`; this path
//! keeps its old callers unchanged.

pub use pplx_space_sandbox_lifecycle::substrate::*;

#[cfg(test)]
#[cfg(feature = "kubernetes")]
mod kubernetes_tests;
