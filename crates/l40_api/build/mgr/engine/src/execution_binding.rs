//! Builder-side use of node-manager's verified environment, separate from guest
//! process environment variables and from downloadable artifact catalog entries.
use pplx_space_execution_common::environment::RUNTIME_NEUTRAL_ENVIRONMENT_SCHEMA_VERSION as DEFINITION_SCHEMA;
use std::path::Path;

use pplx_space_execution_common::{
    ExecutionProtoError,
    environment::{EnvironmentBindingError, EnvironmentDecodeError, EnvironmentDefinition},
};
use pplx_space_execution_spec::{EnvironmentReference, ExecutionMetadata};
use pplx_space_node_mgr_client::proto::{
    ResolveExecutionEnvironmentRequest, ResolveExecutionEnvironmentResponse,
};
use pplx_space_template_manifest::TemplateMetadata;

#[derive(Debug, thiserror::Error)]
pub enum BuildExecutionBindingError {
    #[error(transparent)]
    Architecture(#[from] pplx_space_cpu_arch::ArchParseError),
    #[error("cannot connect to environment resolver: {0}")]
    Connect(#[from] pplx_space_node_mgr_client::ConnectError),
    #[error("environment resolution failed: {0}")]
    Resolve(#[from] tonic::Status),
    #[error("environment resolution timed out: {0}")]
    Timeout(#[from] tokio::time::error::Elapsed),
    #[error("scratch builder does not implement this boot/compatibility profile")]
    ScratchProfile,
    #[error("execution binding lacks required {0}")]
    Missing(&'static str),
    #[error("invalid environment definition: {0}")]
    Definition(#[from] EnvironmentDecodeError),
    #[error("invalid execution evidence: {0}")]
    Execution(#[from] ExecutionProtoError),
    #[error("execution binding mismatch: {0}")]
    Binding(#[from] EnvironmentBindingError),
    #[error("environment resolver returned a different requested binding")]
    Reference,
    #[error("compatible environment resolution: {0}")]
    Selection(#[from] pplx_space_node_mgr_client::environment_selection::SelectionResponseError),
    #[error(
        "scratch build requires a supported Linux/{architecture} boot adapter, got {runtime:?}/{guest:?}"
    )]
    ScratchRequirements {
        architecture: pplx_space_cpu_arch::Arch,
        runtime: pplx_space_execution_spec::RuntimeKind,
        guest: pplx_space_execution_spec::GuestPlatform,
    },
    #[error("pinned guest kernel differs from the resolved environment")]
    KernelPin,
    #[error("cannot read template metadata {path}: {source}")]
    Read {
        path: std::path::PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("invalid template metadata JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("invalid template metadata schema: {0}")]
    Schema(#[from] pplx_space_template_manifest::TemplateMetadataSchemaError),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ScratchExecutionFields {
    pub runtime_kind: String,
    pub runtime_version: String,
    pub state_format: String,
    pub state_format_version: String,
    pub kernel_format: String,
    pub kernel_version: Option<String>,
    pub kernel_digest: Option<String>,
}

#[derive(Debug)]
pub(super) struct BuildExecutionBinding {
    definition: EnvironmentDefinition,
    execution: ExecutionMetadata,
}

impl BuildExecutionBinding {
    pub(super) fn runtime_kind(&self) -> pplx_space_execution_spec::RuntimeKind {
        self.execution.runtime().kind
    }

    pub(super) fn reference(&self) -> EnvironmentReference {
        self.definition.reference()
    }

    /// Freeze even E0 before Create; inventory changes must not cause a second
    /// selection between builder resolution and the sandbox's persisted intent.
    pub(super) fn create_environment(&self) -> EnvironmentReference {
        self.reference()
    }

    pub(super) async fn for_base(
        reference: Option<EnvironmentReference>,
        execution: &ExecutionMetadata,
    ) -> Result<Option<Self>, BuildExecutionBindingError> {
        if let Some(reference) = reference {
            reject_foreign_catalog_kernel(reference, execution)?;
            let binding = Self::resolve_with_boot_component(
                Some(reference),
                source_boot_component(reference, execution),
            )
            .await?;
            binding.check_base_source(execution)?;
            return Ok(Some(binding));
        }
        let Some(reference) = execution.environment() else {
            return Ok(None);
        };
        let request = pplx_space_node_mgr_client::proto::resolve_execution_environment_request::Compatible::ColdBootSource(execution.into());
        let binding = Self::resolve_compatible(
            request,
            reference,
            source_boot_component(reference, execution),
        )
        .await?;
        binding.check_base_source(execution)?;
        Ok(Some(binding))
    }

    fn check_base_source(
        &self,
        source: &ExecutionMetadata,
    ) -> Result<(), BuildExecutionBindingError> {
        let expected = self.definition.cold_boot_execution(source)?;
        reject_foreign_catalog_kernel(self.reference(), &expected)?;
        if !boot_components_match(&self.execution, &expected) {
            return Err(BuildExecutionBindingError::KernelPin);
        }
        Ok(())
    }

    pub(super) async fn for_scratch(
        reference: Option<EnvironmentReference>,
        pin: Option<&super::GuestKernelPin>,
        architecture: pplx_space_cpu_arch::Arch,
    ) -> Result<Option<Self>, BuildExecutionBindingError> {
        // A custom recipe pin or an unqualified host retains the legacy seed
        // contract. This is chosen before resolution, never on resolver failure.
        if reference.is_none()
            && (pin.is_some() || architecture != pplx_space_cpu_arch::Arch::X86_64)
        {
            return Ok(None);
        }
        let boot_component = pin.map(pin_boot_component).transpose()?;
        let binding = Self::resolve_with_boot_component(reference, boot_component.as_ref()).await?;
        binding.check_scratch_pin(pin)?;
        binding.check_scratch_requirements(architecture)?;
        Ok(Some(binding))
    }

    fn check_scratch_pin(
        &self,
        pin: Option<&super::GuestKernelPin>,
    ) -> Result<(), BuildExecutionBindingError> {
        if let Some(pin) = pin
            && self.execution.components().first().is_none_or(|component| {
                component.version.as_ref() != Some(&pin.version)
                    || component.digest != Some(pin.digest)
            })
        {
            return Err(BuildExecutionBindingError::KernelPin);
        }
        Ok(())
    }

    fn check_scratch_requirements(
        &self,
        architecture: pplx_space_cpu_arch::Arch,
    ) -> Result<(), BuildExecutionBindingError> {
        use pplx_space_execution_spec::{GuestOperatingSystem, GuestPlatform, RuntimeKind};
        let guest = GuestPlatform {
            os: GuestOperatingSystem::Linux,
            architecture,
        };
        if !matches!(
            self.execution.runtime().kind,
            RuntimeKind::Firecracker | RuntimeKind::CloudHypervisor
        ) || self.execution.guest() != guest
        {
            return Err(BuildExecutionBindingError::ScratchRequirements {
                architecture,
                runtime: self.execution.runtime().kind,
                guest: self.execution.guest(),
            });
        }
        Ok(())
    }

    /// Resolution, including an old-peer exact fallback, shares one deadline.
    async fn resolve_compatible(
        request: pplx_space_node_mgr_client::proto::resolve_execution_environment_request::Compatible,
        fallback_reference: EnvironmentReference,
        fallback_boot_component: Option<&pplx_space_execution_spec::ArtifactComponentMetadata>,
    ) -> Result<Self, BuildExecutionBindingError> {
        use pplx_space_node_mgr_client::environment_selection::{SelectionResponseError, decode};
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            let mut node = pplx_space_node_mgr_client::connect().await?;
            let response = node
                .resolve_execution_environment(ResolveExecutionEnvironmentRequest {
                    definition_schema_version: DEFINITION_SCHEMA,
                    reference: None,
                    compatible: Some(request.clone()),
                    boot_component: None,
                })
                .await?
                .into_inner();
            match decode(&request, response) {
                Ok(selected) => Ok(Self {
                    definition: selected.definition,
                    execution: selected.execution,
                }),
                Err(SelectionResponseError::Unsupported) => {
                    // Mixed rollout retains the pre-existing exact source,
                    // never an unacknowledged upgrade.
                    let response = node
                        .resolve_execution_environment(ResolveExecutionEnvironmentRequest {
                            definition_schema_version: DEFINITION_SCHEMA,
                            reference: Some(fallback_reference.to_string()),
                            compatible: None,
                            boot_component: fallback_boot_component.map(Into::into),
                        })
                        .await?
                        .into_inner();
                    Self::from_response_with_boot(
                        Some(fallback_reference),
                        fallback_boot_component,
                        response,
                    )
                }
                Err(error) => Err(error.into()),
            }
        })
        .await?
    }

    /// Resolve within 30 seconds, including connection setup.
    async fn resolve_with_boot_component(
        reference: Option<EnvironmentReference>,
        boot_component: Option<&pplx_space_execution_spec::ArtifactComponentMetadata>,
    ) -> Result<Self, BuildExecutionBindingError> {
        let response = tokio::time::timeout(std::time::Duration::from_secs(30), async {
            let mut node = pplx_space_node_mgr_client::connect().await?;
            Ok::<_, BuildExecutionBindingError>(
                node.resolve_execution_environment(ResolveExecutionEnvironmentRequest {
                    definition_schema_version: DEFINITION_SCHEMA,
                    compatible: None,
                    reference: reference.map(|value| value.to_string()),
                    boot_component: boot_component.map(Into::into),
                })
                .await?
                .into_inner(),
            )
        })
        .await??;
        Self::from_response_with_boot(reference, boot_component, response)
    }

    #[cfg(test)]
    fn from_response(
        reference: Option<EnvironmentReference>,
        response: ResolveExecutionEnvironmentResponse,
    ) -> Result<Self, BuildExecutionBindingError> {
        Self::from_response_with_boot(reference, None, response)
    }

    fn from_response_with_boot(
        reference: Option<EnvironmentReference>,
        boot_component: Option<&pplx_space_execution_spec::ArtifactComponentMetadata>,
        response: ResolveExecutionEnvironmentResponse,
    ) -> Result<Self, BuildExecutionBindingError> {
        let definition = EnvironmentDefinition::try_from(
            response
                .definition
                .as_ref()
                .ok_or(BuildExecutionBindingError::Missing("definition"))?,
        )?;
        if reference.is_some_and(|reference| reference != definition.reference()) {
            return Err(BuildExecutionBindingError::Reference);
        }
        let execution = ExecutionMetadata::try_from(
            response
                .execution
                .as_ref()
                .ok_or(BuildExecutionBindingError::Missing("execution"))?,
        )?;
        // A successful legacy RPC or a dropped field is not a support signal.
        if execution.environment() != Some(definition.reference()) {
            return Err(BuildExecutionBindingError::Missing(
                "verified environment reference",
            ));
        }
        let execution = definition.bind_execution(execution)?;
        reject_foreign_catalog_kernel(definition.reference(), &execution)?;
        let expected = match boot_component {
            Some(component) => definition.execution_requirements_with_boot_component(component)?,
            None => definition
                .execution_requirements()
                .map_err(|_| EnvironmentBindingError::BootComponents)?,
        };
        if !boot_components_match(&execution, &expected) {
            return Err(BuildExecutionBindingError::KernelPin);
        }
        Ok(Self {
            definition,
            execution,
        })
    }

    pub(super) fn bind(
        &self,
        execution: ExecutionMetadata,
    ) -> Result<ExecutionMetadata, BuildExecutionBindingError> {
        let bound = self.definition.bind_execution(execution)?;
        reject_foreign_catalog_kernel(self.reference(), &bound)?;
        if !boot_components_match(&bound, &self.execution) {
            return Err(BuildExecutionBindingError::KernelPin);
        }
        Ok(bound)
    }

    pub(super) fn scratch_execution_fields(
        &self,
        pin: Option<&super::GuestKernelPin>,
    ) -> Result<ScratchExecutionFields, BuildExecutionBindingError> {
        use pplx_space_execution_common::environment::{
            FIRECRACKER_BOOT_CONTRACT, FIRECRACKER_MACHINE_CONTRACT,
        };
        use pplx_space_execution_spec::{BootProfile, ExecutionCompatibilityProfile};
        let spec = self.definition.descriptor().spec();
        let BootProfile::ArtifactsV1 {
            contract,
            artifacts,
        } = &spec.boot
        else {
            return Err(BuildExecutionBindingError::ScratchProfile);
        };
        let [boot] = artifacts.as_slice() else {
            return Err(BuildExecutionBindingError::ScratchProfile);
        };
        let ExecutionCompatibilityProfile::RuntimeV1 {
            contract: machine,
            state_format,
        } = &spec.compatibility
        else {
            return Err(BuildExecutionBindingError::ScratchProfile);
        };
        let (expected_boot, expected_machine, expected_format) = match self.execution.runtime().kind
        {
            pplx_space_execution_spec::RuntimeKind::Firecracker => {
                self.definition
                    .firecracker_linux_contract()
                    .ok_or(BuildExecutionBindingError::ScratchProfile)?;
                (
                    FIRECRACKER_BOOT_CONTRACT,
                    FIRECRACKER_MACHINE_CONTRACT,
                    BootProfile::LINUX_DIRECT_FORMAT,
                )
            }
            pplx_space_execution_spec::RuntimeKind::CloudHypervisor => (
                pplx_space_execution_common::environment::CLOUD_HYPERVISOR_BOOT_CONTRACT,
                pplx_space_execution_common::environment::CLOUD_HYPERVISOR_MACHINE_CONTRACT,
                pplx_space_execution_common::environment::cloud_hypervisor_linux_format(
                    self.execution.guest().architecture,
                ),
            ),
            _ => return Err(BuildExecutionBindingError::ScratchProfile),
        };
        if contract.as_str() != expected_boot
            || machine.as_str() != expected_machine
            || boot.role().as_str() != BootProfile::LINUX_DIRECT_ROLE
            || boot.format().as_str() != expected_format
            || boot.component().kind != pplx_space_execution_spec::ArtifactComponentKind::Kernel
        {
            return Err(BuildExecutionBindingError::ScratchProfile);
        }
        let stock = boot.component();
        let (version, digest) = match self.execution.components() {
            [component]
                if component.kind == pplx_space_execution_spec::ArtifactComponentKind::Kernel =>
            {
                let (Some(version), Some(digest)) = (&component.version, component.digest) else {
                    return Err(BuildExecutionBindingError::ScratchProfile);
                };
                if (version != &stock.version || digest != stock.digest)
                    && !self.definition.allows_pinned_guest_kernel()
                {
                    return Err(BuildExecutionBindingError::KernelPin);
                }
                (version, digest)
            }
            _ => (&stock.version, stock.digest),
        };
        if pin.is_some_and(|pin| &pin.version != version || pin.digest != digest) {
            return Err(BuildExecutionBindingError::KernelPin);
        }
        Ok(ScratchExecutionFields {
            runtime_kind: self.execution.runtime().kind.as_str().to_string(),
            runtime_version: self.execution.runtime().version.as_str().to_string(),
            state_format: state_format
                .as_ref()
                .map_or_else(String::new, |s| s.format.as_str().to_string()),
            state_format_version: state_format
                .as_ref()
                .map_or_else(String::new, |s| s.version.as_str().to_string()),
            kernel_format: boot.format().as_str().to_string(),
            kernel_version: Some(version.as_str().to_string()),
            kernel_digest: Some(digest.to_string()),
        })
    }

    pub(super) fn configure_scratch(
        &self,
        command: &mut tokio::process::Command,
        pin: Option<&super::GuestKernelPin>,
    ) -> Result<(), BuildExecutionBindingError> {
        let fields = self.scratch_execution_fields(pin)?;
        // Values are resolved observations, never inherited selector ENV values.
        command.env("SPACE_SEED_RUNTIME", &fields.runtime_kind);
        command.env("SPACE_SEED_RUNTIME_VERSION", &fields.runtime_version);
        command.env("SPACE_SEED_STATE_FORMAT", &fields.state_format);
        command.env(
            "SPACE_SEED_STATE_FORMAT_VERSION",
            &fields.state_format_version,
        );
        command.env("SPACE_SEED_KERNEL_FORMAT", &fields.kernel_format);
        if let Some(version) = &fields.kernel_version {
            command.env("SPACE_SEED_KERNEL_VERSION", version);
        }
        if let Some(digest) = &fields.kernel_digest {
            command.env("SPACE_SEED_KERNEL_DIGEST", digest);
        }
        Ok(())
    }

    pub(super) fn bind_template(
        &self,
        metadata: &mut TemplateMetadata,
    ) -> Result<(), BuildExecutionBindingError> {
        let observed =
            metadata
                .execution_metadata()?
                .ok_or(BuildExecutionBindingError::Missing(
                    "template execution metadata",
                ))?;
        let bound = self.bind(observed.clone())?;
        metadata.set_execution_metadata(bound);
        Ok(())
    }

    pub(super) fn bind_document(
        &self,
        bytes: &[u8],
    ) -> Result<Vec<u8>, BuildExecutionBindingError> {
        let mut metadata: TemplateMetadata = serde_json::from_slice(bytes)?;
        self.bind_template(&mut metadata)?;
        let mut document: serde_json::Map<String, serde_json::Value> =
            serde_json::from_slice(bytes)?;
        document.insert(
            "schema_version".into(),
            serde_json::to_value(metadata.schema_version)?,
        );
        document.insert(
            "execution".into(),
            serde_json::to_value(metadata.execution_metadata()?)?,
        );
        Ok(serde_json::to_vec_pretty(&document)?)
    }
}

pub(super) fn legacy_scratch_execution_fields(
    pin: Option<&super::GuestKernelPin>,
) -> ScratchExecutionFields {
    use pplx_space_execution_spec::{
        INITIAL_FIRECRACKER_RUNTIME_VERSION, INITIAL_FIRECRACKER_STATE_FORMAT_VERSION,
    };
    ScratchExecutionFields {
        runtime_kind: "firecracker".to_string(),
        runtime_version: INITIAL_FIRECRACKER_RUNTIME_VERSION.to_string(),
        state_format: "firecracker-snapshot".to_string(),
        state_format_version: INITIAL_FIRECRACKER_STATE_FORMAT_VERSION.to_string(),
        kernel_format: "vmlinux".to_string(),
        kernel_version: pin.map(|pin| pin.version.as_str().to_string()),
        kernel_digest: pin.map(|pin| pin.digest.to_string()),
    }
}

/// Unbound scratch recipes keep the established runtime/state format and their
/// own optional kernel pin. Inherited process variables cannot select artifacts.
pub(super) fn configure_legacy_scratch(
    command: &mut tokio::process::Command,
    pin: Option<&super::GuestKernelPin>,
) {
    let fields = legacy_scratch_execution_fields(pin);
    command.env("SPACE_SEED_RUNTIME", &fields.runtime_kind);
    command.env("SPACE_SEED_STATE_FORMAT", &fields.state_format);
    command.env("SPACE_SEED_KERNEL_FORMAT", &fields.kernel_format);
    command.env("SPACE_SEED_RUNTIME_VERSION", &fields.runtime_version);
    command.env(
        "SPACE_SEED_STATE_FORMAT_VERSION",
        &fields.state_format_version,
    );
    command.env_remove("SPACE_SEED_KERNEL_VERSION");
    command.env_remove("SPACE_SEED_KERNEL_DIGEST");
    if let (Some(version), Some(digest)) = (&fields.kernel_version, &fields.kernel_digest) {
        command.env("SPACE_SEED_KERNEL_VERSION", version);
        command.env("SPACE_SEED_KERNEL_DIGEST", digest);
    }
}

pub(super) fn read_metadata(path: &Path) -> Result<TemplateMetadata, BuildExecutionBindingError> {
    let bytes = std::fs::read(path).map_err(|source| BuildExecutionBindingError::Read {
        path: path.to_path_buf(),
        source,
    })?;
    Ok(serde_json::from_slice(&bytes)?)
}

fn boot_components_match(actual: &ExecutionMetadata, expected: &ExecutionMetadata) -> bool {
    actual.components().len() == expected.components().len()
        && actual
            .components()
            .iter()
            .zip(expected.components())
            .all(|(actual, expected)| {
                actual.kind == expected.kind
                    && actual.digest == expected.digest
                    && actual.role == expected.role
            })
}

fn reject_foreign_catalog_kernel(
    reference: EnvironmentReference,
    source: &ExecutionMetadata,
) -> Result<(), BuildExecutionBindingError> {
    if let Ok(catalog) =
        pplx_space_execution_catalog::catalog::CompiledEnvironment::cached_for_architecture(
            source.guest().architecture,
        )
        && let Some(entry) = catalog
            .iter()
            .find(|entry| entry.definition().reference() == reference)
    {
        entry.cold_boot_execution(source)?;
    }
    Ok(())
}

fn source_boot_component(
    target: EnvironmentReference,
    execution: &ExecutionMetadata,
) -> Option<&pplx_space_execution_spec::ArtifactComponentMetadata> {
    let [component] = execution.components() else {
        return None;
    };
    if component.kind != pplx_space_execution_spec::ArtifactComponentKind::Kernel {
        return None;
    }
    let reference = execution.environment().unwrap_or(target);
    if let Some(digest) = component.digest
        && let Ok(catalog) =
            pplx_space_execution_catalog::catalog::CompiledEnvironment::cached_for_architecture(
                execution.guest().architecture,
            )
        && catalog.iter().any(|entry| {
            entry.definition().reference() == reference
                && entry.kernel().is_some_and(|kernel| kernel.sha256 == digest)
        })
    {
        return None;
    }
    Some(component)
}

fn pin_boot_component(
    pin: &super::GuestKernelPin,
) -> Result<pplx_space_execution_spec::ArtifactComponentMetadata, BuildExecutionBindingError> {
    use pplx_space_execution_spec::{
        ArtifactComponentKind, ArtifactComponentMetadata, BootProfile,
    };
    Ok(ArtifactComponentMetadata {
        kind: ArtifactComponentKind::Kernel,
        role: Some(
            BootProfile::LINUX_DIRECT_ROLE
                .parse()
                .map_err(|_| BuildExecutionBindingError::ScratchProfile)?,
        ),
        version: Some(pin.version.clone()),
        digest: Some(pin.digest),
        // Leave format unset so the target environment supplies its own boot
        // image format (`vmlinux` on x86_64, `linux-image` on ARM64).
        format: None,
    })
}

#[cfg(test)]
mod tests;
