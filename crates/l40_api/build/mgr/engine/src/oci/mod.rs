mod assembly;
pub use pplx_space_oci_guest_bundle as bundle;
mod containerd;
mod guest_seed;
use pplx_space_oci_registry as registry;
mod storage;
#[cfg(test)]
mod tests;

pub(crate) use assembly::assemble_from_mounted_image;
pub use assembly::{
    OciImageAssemblyError, OciImageAssemblyRequest, RootfsAssemblyError, assemble_from_image,
};
pub use containerd::{
    OciBuildError, OciCommandFailure, OciFileOperation, OciMountRequest, OciOperation, OciRootfs,
    mount,
};
pub use guest_seed::GuestSeedError;
pub(crate) use guest_seed::GuestSeeds;
#[cfg(feature = "aws-ecr")]
pub use registry::EcrConfigurationError;
pub use storage::OciStorageError;

const ECR_REPOSITORIES_ENV: &str = "SPACE_BUILDER_ECR_REPOSITORIES";
const DEFAULT_ECR_AUTH_DIR: &str = "/run/space-ecr-auth";
const ECR_AUTH_DIR_PREFIX: &str = "space-ecr-auth-";

#[cfg(feature = "aws-ecr")]
pub fn validate_registry_configuration() -> Result<(), EcrConfigurationError> {
    registry::validate_configuration(ECR_REPOSITORIES_ENV)
}

fn ecr_auth_root() -> std::path::PathBuf {
    std::path::PathBuf::from(DEFAULT_ECR_AUTH_DIR)
}
