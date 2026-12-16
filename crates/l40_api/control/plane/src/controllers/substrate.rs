//! The `Substrate` wrapper moved to `pplx-space-sandbox-lifecycle`; this path
//! keeps its old callers unchanged.

pub mod twin_readers;

#[cfg(feature = "kubernetes")]
use std::sync::Arc;

pub use pplx_space_sandbox_lifecycle::substrate::*;
pub use twin_readers::{KubernetesNodePresence, PreparedTwinReaders, TwinWorkerReader};

// api's own code names no Kubernetes-only wrapper item, so this one makes its
// `kubernetes` feature fail to build unless it turns on the lifecycle crate's.
#[cfg(feature = "kubernetes")]
const _: fn(pplx_space_substrate_kubernetes::KubernetesSubstrate) -> Substrate =
    Substrate::from_kubernetes;

#[cfg(all(test, feature = "kubernetes"))]
pub(crate) async fn cached_runtime_policy_for_test(
    substrate: &Substrate,
) -> Result<
    Arc<pplx_space_runtime_environment_policy_store::RuntimeEnvironmentPolicyRecord>,
    SubstrateError,
> {
    substrate
        .as_kubernetes()
        .expect("cached_runtime_policy_for_test requires kubernetes")
        .cached_runtime_policy_for_test()
        .await
}

/// Builds a [`Substrate`]'s [`TwinWorkerReader`]. The readers serve
/// runtime-upgrade campaigns, so they stay in this crate, beside the campaign
/// store's other users, rather than in the wrapper.
pub trait SubstrateTwinWorkerReader {
    /// Reader for [`pplx_space_runtime_upgrade_campaign_store::TwinReaders`] on
    /// this substrate: unfiltered on Direct, and filtered against the node
    /// reflector plus direct `Node` `404` confirmation on Kubernetes.
    fn twin_worker_reader(&self) -> TwinWorkerReader;
}

impl SubstrateTwinWorkerReader for Substrate {
    fn twin_worker_reader(&self) -> TwinWorkerReader {
        #[cfg(feature = "kubernetes")]
        if let Some(substrate) = self.as_kubernetes() {
            return TwinWorkerReader::with_kubernetes_presence(
                substrate.managed_by(),
                Arc::new(substrate.clone()),
            );
        }
        // Kubernetes lands here only if api's `kubernetes` feature is off but the wrapper's is on.
        assert_ne!(
            self.managed_by(),
            pplx_space_node_model::NodeManagedBy::Kubernetes.as_str(),
            "a Kubernetes substrate reached the unfiltered twin reader: build pplx-space-api with its `kubernetes` feature",
        );
        TwinWorkerReader::unfiltered(self.managed_by())
    }
}

#[cfg(test)]
#[cfg(feature = "kubernetes")]
mod kubernetes_tests;
