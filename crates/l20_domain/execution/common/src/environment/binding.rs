//! Match execution observations to an already approved environment. Binary
//! integrity and host prerequisites remain the node resolver's responsibility.
use super::*;
use pplx_space_content_digest::HashAlg;
use pplx_space_execution_spec::{
    ArtifactComponentKind, ArtifactComponentMetadata, ExecutionMetadata, ExecutionMetadataError,
};

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum EnvironmentBindingError {
    #[error("execution names environment {actual}, expected {expected}")]
    Reference {
        actual: EnvironmentReference,
        expected: EnvironmentReference,
    },
    #[error("execution runtime or guest differs from the environment")]
    RuntimeOrGuest,
    #[error("execution state format differs from the environment")]
    StateFormat,
    #[error("execution boot components differ from the environment")]
    BootComponents,
}

#[derive(Debug, thiserror::Error)]
pub enum EnvironmentRequirementsError {
    #[error("invalid execution requirements: {0}")]
    Metadata(#[from] ExecutionMetadataError),
    #[error("invalid boot role: {0}")]
    Role(#[from] ArtifactComponentRoleParseError),
    #[error("invalid boot format: {0}")]
    Format(#[from] ArtifactFormatParseError),
}

impl EnvironmentDefinition {
    /// Authenticate runtime, guest and state-format provenance without requiring
    /// boot inputs. Snapshot restore does not consume a guest kernel file.
    pub fn check_runtime(
        &self,
        execution: &ExecutionMetadata,
    ) -> Result<(), EnvironmentBindingError> {
        let spec = self.descriptor().spec();
        let RuntimeBinding::ManagedRelease(release) = &spec.runtime;
        if execution.runtime() != &release.runtime || execution.guest() != spec.guest {
            return Err(EnvironmentBindingError::RuntimeOrGuest);
        }
        if execution.state_format() != spec.compatibility.state_format() {
            return Err(EnvironmentBindingError::StateFormat);
        }
        Ok(())
    }

    /// Construct a request for this binding. Only a verified node resolver can
    /// turn these requirements into evidence that the environment is usable.
    pub fn execution_requirements(
        &self,
    ) -> Result<ExecutionMetadata, EnvironmentRequirementsError> {
        let spec = self.descriptor().spec();
        let RuntimeBinding::ManagedRelease(release) = &spec.runtime;
        let components = match &spec.boot {
            BootProfile::LinuxDirectV1 { kernel } => vec![ArtifactComponentMetadata {
                kind: kernel.kind,
                version: Some(kernel.version.clone()),
                digest: Some(kernel.digest),
                role: Some(BootProfile::LINUX_DIRECT_ROLE.parse()?),
                format: Some(BootProfile::LINUX_DIRECT_FORMAT.parse()?),
            }],
            BootProfile::ArtifactsV1 { artifacts, .. } => artifacts
                .iter()
                .map(|artifact| ArtifactComponentMetadata {
                    kind: artifact.component().kind,
                    version: Some(artifact.component().version.clone()),
                    digest: Some(artifact.component().digest),
                    role: Some(artifact.role().clone()),
                    format: Some(artifact.format().clone()),
                })
                .collect(),
        };
        Ok(ExecutionMetadata::new(
            release.runtime.clone(),
            spec.guest,
            spec.compatibility.state_format().cloned(),
            components,
        )?
        .with_environment(self.reference()))
    }

    pub fn allows_pinned_guest_kernel(&self) -> bool {
        let spec = self.descriptor().spec();
        let RuntimeBinding::ManagedRelease(r) = &spec.runtime;
        let v_str = r.runtime.version.as_str();
        let v: Result<Vec<u32>, _> = v_str.split('.').map(str::parse).collect();
        let direct = matches!(
            &spec.boot,
            BootProfile::ArtifactsV1 { contract, artifacts }
                if contract.as_str() == FIRECRACKER_BOOT_CONTRACT
                    && matches!(artifacts.as_slice(), [b] if b.component().kind == ArtifactComponentKind::Kernel)
        );
        self.schema_version() == RUNTIME_NEUTRAL_ENVIRONMENT_SCHEMA_VERSION
            && r.runtime.kind == pplx_space_execution_spec::RuntimeKind::Firecracker
            && v.is_ok_and(|p| p.len() == 3 && p.as_slice() >= &[1, 17, 0][..])
            && direct
    }

    pub fn check_upgrade_edge_from(&self, source: &Self) -> Result<(), EnvironmentBindingError> {
        let e = |_| EnvironmentBindingError::BootComponents;
        self.check_cold_boot_source(&source.execution_requirements().map_err(e)?)
    }

    /// Check a cold-boot consumer against the source image contract. Runtime
    /// version, state format and environment reference describe the producer;
    /// only explicit compatible selection may replace those with a consumer.
    /// This check is not installation evidence or execution authorization.
    pub fn check_cold_boot_source(
        &self,
        s: &ExecutionMetadata,
    ) -> Result<(), EnvironmentBindingError> {
        self.check_cold_boot_source_components(s, false)
    }

    fn check_cold_boot_source_components(
        &self,
        source: &ExecutionMetadata,
        allow_pinned: bool,
    ) -> Result<(), EnvironmentBindingError> {
        let spec = self.descriptor().spec();
        let RuntimeBinding::ManagedRelease(release) = &spec.runtime;
        if source.runtime().kind != release.runtime.kind || source.guest() != spec.guest {
            return Err(EnvironmentBindingError::RuntimeOrGuest);
        }
        let non_legacy = self.identity_schema_version() != ENVIRONMENT_SCHEMA_VERSION;
        self.check_boot_components(
            source,
            allow_pinned,
            source.environment().is_some() && non_legacy,
        )
    }

    pub fn cold_boot_execution(
        &self,
        source: &ExecutionMetadata,
    ) -> Result<ExecutionMetadata, EnvironmentBindingError> {
        self.check_cold_boot_source_components(source, self.allows_pinned_guest_kernel())?;
        if let [k] = source.components()
            && k.kind == ArtifactComponentKind::Kernel
        {
            return self.execution_requirements_with_boot_component(k);
        }
        self.execution_requirements()
            .map_err(|_| EnvironmentBindingError::BootComponents)
    }

    pub fn execution_requirements_with_boot_component(
        &self,
        boot: &ArtifactComponentMetadata,
    ) -> Result<ExecutionMetadata, EnvironmentBindingError> {
        let err = || EnvironmentBindingError::BootComponents;
        let def = self.execution_requirements().map_err(|_| err())?;
        let mut spec_c = self.descriptor().spec().boot.components();
        let ([dk], Some((role, _, fmt))) = (def.components(), spec_c.next()) else {
            return Err(err());
        };
        let k = ArtifactComponentKind::Kernel;
        let sha_ok = boot
            .digest
            .is_some_and(|d| d.algorithm() == HashAlg::Sha256);
        let role_ok = boot.role.as_ref().is_none_or(|r| r.as_str() == role);
        let fmt_ok = boot.format.as_ref().is_none_or(|f| f.as_str() == fmt);
        if dk.kind != k || boot.kind != k || !sha_ok || !role_ok || !fmt_ok {
            return Err(err());
        }
        if boot.digest == dk.digest {
            return Ok(def);
        }
        if !self.allows_pinned_guest_kernel() {
            return Err(err());
        }
        let mut kernel = dk.clone();
        (kernel.version, kernel.digest) = (boot.version.clone(), boot.digest);
        let (rt, st) = (def.runtime().clone(), def.state_format().cloned());
        let bound = ExecutionMetadata::new(rt, def.guest(), st, vec![kernel]).map_err(|_| err())?;
        let bound = bound.with_environment(self.reference());
        self.check_execution(&bound)?;
        Ok(bound)
    }

    /// Bind observations only after checking their complete supported shape.
    /// Kernel bytes take precedence over historical directory-name aliases,
    /// matching the existing runtime component resolver's identity semantics.
    pub fn bind_execution(
        &self,
        execution: ExecutionMetadata,
    ) -> Result<ExecutionMetadata, EnvironmentBindingError> {
        let expected = self.reference();
        if let Some(actual) = execution.environment()
            && actual != expected
        {
            return Err(EnvironmentBindingError::Reference { actual, expected });
        }
        let bound = execution.with_environment(expected);
        self.check_execution(&bound)?;
        Ok(bound)
    }

    /// Check observations without cloning or changing their binding.
    pub fn check_execution(
        &self,
        execution: &ExecutionMetadata,
    ) -> Result<(), EnvironmentBindingError> {
        if let Some(actual) = execution.environment()
            && actual != self.reference()
        {
            return Err(EnvironmentBindingError::Reference {
                actual,
                expected: self.reference(),
            });
        }
        self.check_runtime(execution)?;
        let allow_custom_kernel =
            execution.environment() == Some(self.reference()) && self.allows_pinned_guest_kernel();
        let strict_format = self.identity_schema_version() != ENVIRONMENT_SCHEMA_VERSION;
        self.check_boot_components(execution, allow_custom_kernel, strict_format)
    }

    fn check_boot_components(
        &self,
        execution: &ExecutionMetadata,
        allow_custom_kernel: bool,
        strict_format: bool,
    ) -> Result<(), EnvironmentBindingError> {
        let spec = self.descriptor().spec();
        let required = spec.boot.components();
        if execution.components().len() != spec.boot.components().count() {
            return Err(EnvironmentBindingError::BootComponents);
        }
        for (role, component, format) in required {
            if !execution.components().iter().any(|observed| {
                let custom = allow_custom_kernel && component.kind == ArtifactComponentKind::Kernel;
                let sha_ok = observed
                    .digest
                    .is_some_and(|d| d.algorithm() == HashAlg::Sha256);
                observed.kind == component.kind
                    && (observed.digest == Some(component.digest) || (custom && sha_ok))
                    && observed
                        .role
                        .as_ref()
                        .is_some_and(|observed| observed.as_str() == role)
                    && observed
                        .format
                        .as_ref()
                        .map_or(!strict_format, |obs| obs.as_str() == format)
            }) {
                return Err(EnvironmentBindingError::BootComponents);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
