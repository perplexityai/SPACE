mod assembly;
pub use pplx_space_oci_guest_bundle as bundle;
use pplx_space_oci_image_mount as containerd;
mod guest_seed;
#[cfg(feature = "aws-ecr")]
use pplx_space_oci_registry as registry;
#[cfg(test)]
mod tests;

pub(crate) use assembly::assemble_from_mounted_image;
pub use assembly::{
    OciImageAssemblyError, OciImageAssemblyRequest, RootfsAssemblyError, assemble_from_image,
};
pub use containerd::OciStorageError;
pub use containerd::{
    OciBuildError, OciCommandFailure, OciFileOperation, OciMountRequest, OciOperation, OciRootfs,
    mount,
};
pub use guest_seed::GuestSeedError;
pub(crate) use guest_seed::GuestSeeds;
#[cfg(feature = "aws-ecr")]
pub use registry::EcrConfigurationError;

#[cfg(feature = "aws-ecr")]
pub fn validate_registry_configuration() -> Result<(), EcrConfigurationError> {
    registry::validate_configuration(containerd::ECR_REPOSITORIES_ENV)
}
