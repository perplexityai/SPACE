//! OpenShell v0.1.13 external compute driver contract.
//!
//! The bindings are not generated here: they come from the Buf Schema
//! Registry's generated SDK crates for `buf.build/openshell/core`, pinned in
//! the workspace manifest to the schema commit of the upstream release. This
//! crate gives them the module layout `tonic-prost-build` would, so a service
//! module sits beside the messages of its package.

/// Upstream OpenShell release tag whose schema the pinned crates were generated from.
pub const OPENSHELL_PROTOCOL_TAG: &str = "v0.1.13";

/// Baseline capability string required by OpenShell v0.1.13 compute driver negotiation.
pub const COMPUTE_CONTRACT_CAPABILITY: &str = "openshell.compute.contract";

pub mod openshell {
    pub mod datamodel {
        pub mod v1 {
            pub use openshell_core_community_neoeinstein_prost::openshell::datamodel::v1::*;
        }
    }

    pub mod extension {
        pub mod v1 {
            pub use openshell_core_community_neoeinstein_prost::openshell::extension::v1::*;
        }
    }

    pub mod sandbox {
        pub mod v1 {
            pub use openshell_core_community_neoeinstein_prost::openshell::sandbox::v1::*;
        }
    }

    pub mod compute {
        pub mod v1 {
            pub use openshell_core_community_neoeinstein_prost::openshell::compute::v1::*;
            pub use openshell_core_community_neoeinstein_tonic::openshell::compute::v1::tonic::*;
        }
    }
}
