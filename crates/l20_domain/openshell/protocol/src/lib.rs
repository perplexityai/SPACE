//! Generated gRPC/protobuf bindings for the pinned upstream OpenShell v0.1.13
//! external compute driver contract.

/// Upstream OpenShell release version whose `.proto` files are compiled here.
pub const OPENSHELL_RELEASE_VERSION: semver::Version = semver::Version::new(0, 1, 13);

/// Baseline capability string required by OpenShell v0.1.13 compute driver negotiation.
pub const COMPUTE_CONTRACT_CAPABILITY: &str = "openshell.compute.contract";

/// Generated OpenShell protobuf types and gRPC services.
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
            #![allow(
                clippy::allow_attributes_without_reason,
                reason = "tonic and prost emit bare allows"
            )]
            tonic::include_proto!("openshell.sandbox.v1");
        }
    }

    pub mod compute {
        // Upstream comments and prost's generated oneof layout are not hand-edited.
        #[allow(
            clippy::doc_lazy_continuation,
            clippy::large_enum_variant,
            clippy::allow_attributes_without_reason,
            reason = "upstream comments, prost's oneof layout and the bare allows prost emits are not hand-edited"
        )]
        pub mod v1 {
            tonic::include_proto!("openshell.compute.v1");
        }
    }
}
