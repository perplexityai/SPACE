//! Generated gRPC/protobuf bindings for the pinned upstream OpenShell v0.1.13
//! external compute driver contract.

#![allow(
    clippy::all,
    clippy::pedantic,
    clippy::nursery,
    missing_docs,
    unreachable_pub
)]

/// Upstream OpenShell release tag whose `.proto` files are compiled here.
pub const OPENSHELL_PROTOCOL_TAG: &str = "v0.1.13";

/// Baseline capability string required by OpenShell v0.1.13 compute driver negotiation.
pub const COMPUTE_CONTRACT_CAPABILITY: &str = "openshell.compute.contract";

pub mod openshell {
    pub mod options {
        pub mod v1 {
            tonic::include_proto!("openshell.options.v1");
        }
    }

    pub mod datamodel {
        pub mod v1 {
            tonic::include_proto!("openshell.datamodel.v1");
        }
    }

    pub mod extension {
        pub mod v1 {
            tonic::include_proto!("openshell.extension.v1");
        }
    }

    pub mod sandbox {
        pub mod v1 {
            tonic::include_proto!("openshell.sandbox.v1");
        }
    }

    pub mod compute {
        pub mod v1 {
            tonic::include_proto!("openshell.compute.v1");
        }
    }
}
