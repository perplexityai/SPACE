//! The `Substrate` wrapper moved to `pplx-space-sandbox-lifecycle`; this path
//! keeps its old callers unchanged.

pub use pplx_space_sandbox_lifecycle::substrate::*;

// api's own code names no Kubernetes-only wrapper item, so this one makes its
// `kubernetes` feature fail to build unless it turns on the lifecycle crate's.
#[cfg(feature = "kubernetes")]
const _: fn(pplx_space_substrate_kubernetes::KubernetesSubstrate) -> Substrate =
    Substrate::from_kubernetes;

#[cfg(test)]
#[cfg(feature = "kubernetes")]
mod kubernetes_tests;
