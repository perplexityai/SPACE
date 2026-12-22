//! Cold creates persist selection before activation. Restore attempts select
//! from immutable checkpoint provenance; retained cold starts use the saved consumer.
use super::{SandboxManagerService, tail_support::connect_node};
use pplx_space_execution_catalog::catalog::CompiledEnvironment;
use pplx_space_execution_common::environment::RUNTIME_NEUTRAL_ENVIRONMENT_SCHEMA_VERSION as DEFINITION_SCHEMA;
use pplx_space_execution_spec::{EnvironmentReference, ExecutionMetadata};
use pplx_space_node_mgr_client::{
    NodeManagerGrpcClient,
    environment_selection::{SelectedEnvironment, SelectionResponseError, decode},
    proto::{
        ExecutionEnvironmentSelection, ResolveExecutionEnvironmentRequest,
        resolve_execution_environment_request::Compatible,
    },
};
use tonic::Status;

impl SandboxManagerService {
    pub(super) async fn select_compatible_execution(
        &self,
        source: &ExecutionMetadata,
        intent: ExecutionEnvironmentSelection,
    ) -> Result<ExecutionMetadata, Status> {
        if source.environment().is_none() {
            return Ok(source.clone());
        }
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            let mut node = connect_node(&self.node_manager)
                .await
                .map_err(|error| Status::unavailable(error.to_string()))?;
            select_with_client(&mut node, source, intent).await
        })
        .await
        .map_err(|_| Status::deadline_exceeded("compatible environment selection timed out"))?
    }

    /// Exact non-default bindings skip compatible selection. Refuse one the
    /// serving node doesn't execute at create rather than at first start. E0
    /// and legacy executions keep their existing admission at launch.
    pub(super) async fn admit_exact_execution(
        &self,
        source: &ExecutionMetadata,
    ) -> Result<(), Status> {
        if !super::validation::is_non_default_execution(source) {
            return Ok(());
        }
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            let mut node = connect_node(&self.node_manager)
                .await
                .map_err(|error| Status::unavailable(error.to_string()))?;
            admit_exact_with_client(&mut node, source).await
        })
        .await
        .map_err(|_| Status::deadline_exceeded("environment admission timed out"))?
    }

    pub(super) async fn preflight_create_env(
        &self,
        reference: EnvironmentReference,
        runtime_out: &mut String,
    ) -> Result<CreateEnvPreflight, Status> {
        use pplx_space_execution_spec::RuntimeBinding::ManagedRelease;
        use pplx_space_node_mgr_client::environment_selection::CUSTOM_KERNEL_ELIGIBLE_METADATA as ELIG;
        match self.resolve_create_environment(reference, None).await {
            Ok(sel) => {
                let ManagedRelease(r) = &sel.definition.descriptor().spec().runtime;
                *runtime_out = r.runtime.kind.alias().to_owned();
                Ok(CreateEnvPreflight::Verified(Box::new(sel)))
            }
            Err(mut s) => {
                let elig = s
                    .metadata_mut()
                    .remove(ELIG)
                    .is_some_and(|v| v.as_bytes() == b"1");
                let entry = elig.then(|| compiled_custom_kernel_environment(reference));
                let Some(entry) = entry.flatten() else {
                    return Err(s);
                };
                let ManagedRelease(r) = &entry.definition().descriptor().spec().runtime;
                *runtime_out = r.runtime.kind.alias().to_owned();
                Ok(CreateEnvPreflight::Deferred(entry, s))
            }
        }
    }

    pub(super) async fn finish_create_env(
        &self,
        preflight: CreateEnvPreflight,
        runtime_out: &mut String,
        template_execution: &mut ExecutionMetadata,
    ) -> Result<(), Status> {
        use pplx_space_execution_spec::RuntimeBinding::ManagedRelease;
        let fp = |e: &dyn std::fmt::Display| Status::failed_precondition(e.to_string());
        match preflight {
            CreateEnvPreflight::Verified(sel) => {
                let c = cold_boot_execution_for_selected(&sel.definition, template_execution)?;
                let diff = c.components() != sel.execution.components();
                *template_execution = match diff.then(|| c.components().first()).flatten() {
                    None => sel.execution,
                    Some(b) => {
                        let r_ref = sel.definition.reference();
                        let res = self.resolve_create_environment(r_ref, Some(b)).await?;
                        res.execution
                    }
                };
            }
            CreateEnvPreflight::Deferred(entry, stock_error) => {
                let c = entry.cold_boot_execution(template_execution);
                let c = c.map_err(|e| fp(&e))?;
                let def = entry.definition().execution_requirements();
                if c.components() == def.map_err(|e| fp(&e))?.components() {
                    return Err(stock_error);
                }
                let r_ref = entry.definition().reference();
                let b = c.components().first();
                let sel = self.resolve_create_environment(r_ref, b).await?;
                let ManagedRelease(r) = &sel.definition.descriptor().spec().runtime;
                *runtime_out = r.runtime.kind.alias().to_owned();
                *template_execution = sel.execution;
            }
        }
        Ok(())
    }
}

pub(super) enum CreateEnvPreflight {
    Verified(Box<SelectedEnvironment>),
    Deferred(&'static CompiledEnvironment, Status),
}

/// [`SandboxManagerService::admit_exact_execution`] on a channel the caller
/// already holds. The caller owns the deadline.
pub(super) async fn admit_exact_with_client(
    node: &mut NodeManagerGrpcClient,
    source: &ExecutionMetadata,
) -> Result<(), Status> {
    if !super::validation::is_non_default_execution(source) {
        return Ok(());
    }
    resolve_exact_source(node, source).await.map(|_| ())
}

/// The caller owns the deadline, including any exact fallback on this connection.
pub(super) async fn select_with_client(
    node: &mut NodeManagerGrpcClient,
    source: &ExecutionMetadata,
    intent: ExecutionEnvironmentSelection,
) -> Result<ExecutionMetadata, Status> {
    if source.environment().is_none() {
        return Ok(source.clone());
    }
    let request = match intent {
        ExecutionEnvironmentSelection::ColdBoot => Compatible::ColdBootSource(source.into()),
        ExecutionEnvironmentSelection::Restore => Compatible::RestoreSource(source.into()),
        _ => {
            return Err(Status::invalid_argument(
                "sandbox selection requires a source operation",
            ));
        }
    };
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
        Ok(selected) => Ok(selected.execution),
        Err(SelectionResponseError::Unsupported)
            if intent == ExecutionEnvironmentSelection::ColdBoot =>
        {
            Ok(resolve_exact_source(node, source).await?.execution)
        }
        // Restore admission remains operation-specific in Prepare/Launch. The
        // exact resolver is a cold-boot RPC and would require unused boot files.
        Err(SelectionResponseError::Unsupported) => Ok(source.clone()),
        Err(error) => Err(Status::failed_precondition(error.to_string())),
    }
}

/// Resolve a compatible Restore environment with node-manager. Returns
/// `Ok(Some(selected))` when the node acknowledges compatible Restore selection,
/// `Ok(None)` only for an older node that does not implement compatible
/// selection (`SelectionResponseError::Unsupported`), and `Err` for any genuine
/// node refusal or transport error.
pub(super) async fn select_restore_with_client(
    node: &mut NodeManagerGrpcClient,
    source: &ExecutionMetadata,
) -> Result<Option<SelectedEnvironment>, Status> {
    let request = Compatible::RestoreSource(source.into());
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
        Ok(selected) => Ok(Some(selected)),
        Err(SelectionResponseError::Unsupported) => Ok(None),
        Err(error) => Err(Status::failed_precondition(error.to_string())),
    }
}

/// Resolve a bound source's exact environment and require the source's
/// evidence to match the definition the node acknowledged.
async fn resolve_exact_source(
    node: &mut NodeManagerGrpcClient,
    source: &ExecutionMetadata,
) -> Result<SelectedEnvironment, Status> {
    let reference = source
        .environment()
        .ok_or_else(|| Status::failed_precondition("execution has no environment binding"))?;
    let boot = match source.components() {
        [c] if c.kind == pplx_space_execution_spec::ArtifactComponentKind::Kernel => Some(c),
        _ => None,
    };
    let selected = resolve_exact(node, reference, boot).await?;
    selected
        .definition
        .check_execution(source)
        .map_err(|error| Status::failed_precondition(error.to_string()))?;
    Ok(selected)
}

pub(super) async fn resolve_exact(
    node: &mut NodeManagerGrpcClient,
    reference: EnvironmentReference,
    boot_component: Option<&pplx_space_execution_spec::ArtifactComponentMetadata>,
) -> Result<SelectedEnvironment, Status> {
    let response = node
        .resolve_execution_environment(ResolveExecutionEnvironmentRequest {
            definition_schema_version: DEFINITION_SCHEMA,
            compatible: None,
            reference: Some(reference.to_string()),
            boot_component: boot_component.map(Into::into),
        })
        .await?
        .into_inner();
    let definition = pplx_space_execution_common::environment::EnvironmentDefinition::try_from(
        response.definition.as_ref().ok_or_else(|| {
            Status::failed_precondition("node did not return environment definition")
        })?,
    )
    .map_err(|error| Status::failed_precondition(error.to_string()))?;
    let actual = pplx_space_execution_spec::ExecutionMetadata::try_from(
        response.execution.as_ref().ok_or_else(|| {
            Status::failed_precondition("node did not acknowledge execution environment")
        })?,
    )
    .map_err(|error| Status::failed_precondition(error.to_string()))?;
    if definition.reference() != reference || actual.environment() != Some(reference) {
        return Err(Status::failed_precondition(
            "node returned a different or missing environment binding",
        ));
    }
    let default_dig = || {
        let req = definition.execution_requirements().ok()?;
        req.components().first()?.digest
    };
    let expected = boot_component.map_or_else(default_dig, |b| b.digest);
    if expected.is_some() && actual.components().first().and_then(|c| c.digest) != expected {
        return Err(Status::failed_precondition(
            "node did not acknowledge requested boot component",
        ));
    }
    definition
        .check_execution(&actual)
        .map_err(|error| Status::failed_precondition(error.to_string()))?;
    Ok(
        pplx_space_node_mgr_client::environment_selection::SelectedEnvironment {
            definition,
            execution: actual,
        },
    )
}

pub(super) fn compiled_custom_kernel_environment(
    reference: EnvironmentReference,
) -> Option<&'static CompiledEnvironment> {
    let entry = compiled_environment_by_reference(reference)?;
    entry
        .definition()
        .allows_pinned_guest_kernel()
        .then_some(entry)
}

pub(super) fn cold_boot_execution_for_selected(
    definition: &pplx_space_execution_common::environment::EnvironmentDefinition,
    source: &ExecutionMetadata,
) -> Result<ExecutionMetadata, Status> {
    let resolved = match compiled_environment_by_reference(definition.reference()) {
        Some(entry) => entry.cold_boot_execution(source),
        None => definition.cold_boot_execution(source),
    };
    resolved.map_err(|error| Status::failed_precondition(error.to_string()))
}

fn compiled_environment_by_reference(
    reference: EnvironmentReference,
) -> Option<&'static CompiledEnvironment> {
    use pplx_space_cpu_arch::Arch::{Aarch64, X86_64};
    for arch in [X86_64, Aarch64] {
        let Ok(list) = CompiledEnvironment::cached_for_architecture(arch) else {
            continue;
        };
        if let Some(e) = list
            .iter()
            .find(|e| e.definition().reference() == reference)
        {
            return Some(e);
        }
    }
    None
}

#[cfg(test)]
mod tests;
