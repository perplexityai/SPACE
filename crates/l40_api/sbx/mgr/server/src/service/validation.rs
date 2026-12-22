use pplx_space_sandbox_model::SandboxId;

use super::*;

pub(super) fn snapshot_type_from_proto(value: i32) -> Result<crate::proto::SnapshotType, Status> {
    use crate::proto::SnapshotType;
    let snapshot_type = SnapshotType::try_from(value)
        .map_err(|_| Status::invalid_argument(format!("unknown snapshot type value {value}")))?;
    Ok(match snapshot_type {
        SnapshotType::Unspecified | SnapshotType::Full => SnapshotType::Full,
        SnapshotType::Disk => SnapshotType::Disk,
    })
}

pub(super) fn optional_positive_or_default(
    field: &'static str,
    requested: Option<u32>,
    default: u32,
) -> Result<u32, Status> {
    match requested {
        Some(0) => Err(Status::invalid_argument(format!(
            "{field} must be greater than 0 when set"
        ))),
        Some(value) => Ok(value),
        None => Ok(default),
    }
}

pub(super) fn canonical_batched_sandbox_ids(ids: &[String]) -> Result<Vec<String>, Status> {
    use pplx_space_rpc_contracts::inventory::{InventoryBudget, MAX_ENCODED_BYTES, MAX_ITEMS};
    let mut budget = InventoryBudget::new(MAX_ITEMS, MAX_ENCODED_BYTES);
    for id in ids {
        budget
            .charge(id.len())
            .map_err(crate::inventory_budget::exceeded)?;
    }
    let mut seen = BTreeSet::new();
    let mut out = Vec::new();
    for id in ids.iter().map(|id| id.trim()).filter(|id| !id.is_empty()) {
        let parsed = id.parse::<SandboxId>().map_err(|_| {
            Status::invalid_argument(format!(
                "sandbox_ids must contain canonical sandbox UUIDs; invalid id '{id}'"
            ))
        })?;
        let canonical = parsed.to_string();
        if id != canonical {
            return Err(Status::invalid_argument(format!(
                "sandbox_ids must contain canonical sandbox UUIDs; got non-canonical id '{id}'"
            )));
        }
        if seen.insert(canonical.clone()) {
            out.push(canonical);
        }
    }
    Ok(out)
}

pub(super) fn duration_ceil_secs(duration: Duration) -> u64 {
    duration
        .as_secs()
        .saturating_add(u64::from(duration.subsec_nanos() > 0))
}

pub(super) fn normalize_arch(arch: &str) -> &str {
    match arch {
        "amd64" => "x86_64",
        "arm64" => "aarch64",
        other => other,
    }
}

pub(super) fn reject_incompatible_template_arch(
    template: &str,
    content_hash: &str,
    template_arch: &str,
) -> Result<(), tonic::Status> {
    let node_arch = normalize_arch(std::env::consts::ARCH);
    let template_arch = normalize_arch(template_arch);
    if template_arch == node_arch {
        return Ok(());
    }

    tracing::error!(
        template = %template,
        content_hash = %content_hash,
        template_arch = %template_arch,
        node_arch = %node_arch,
        "rejecting sandbox create from template built for different architecture"
    );
    Err(tonic::Status::failed_precondition(format!(
        "template '{template}' ({content_hash}) was built for {template_arch}, but this node is {node_arch}"
    )))
}

/// What a template lookup takes from `<template_dir>/metadata.json`, all
/// from one read of the document.
pub(super) struct TemplateLookupMetadata {
    /// The document's `arch`, normalised, else template-manager's answer.
    pub(super) arch: String,
    pub(super) spaced: TemplateSpacedCompatibility,
    pub(super) runtime_defaults: TemplateRuntimeDefaults,
    pub(super) execution: pplx_space_execution_spec::ExecutionMetadata,
}

/// Read a template's `metadata.json` once. Without the document, `arch` is
/// template-manager's answer and the other values are their defaults. A
/// document that cannot be read, is not one JSON object, fails the typed
/// schema, or records an `arch` that does not match its execution's guest
/// architecture is refused.
pub(super) fn template_lookup_metadata(
    template_dir: &str,
    response_arch: &str,
) -> Result<TemplateLookupMetadata, Status> {
    use pplx_space_cpu_arch::Arch;
    use pplx_space_execution_spec::ExecutionMetadata;
    use pplx_space_template_manifest::TemplateMetadata;

    let metadata_path = std::path::Path::new(template_dir).join("metadata.json");
    let (metadata, bytes) = match std::fs::read(&metadata_path) {
        Ok(bytes) => (
            serde_json::from_slice::<TemplateMetadata>(&bytes).map_err(|error| {
                Status::failed_precondition(format!(
                    "parse template execution metadata {}: {error}",
                    metadata_path.display()
                ))
            })?,
            Some(bytes),
        ),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            (TemplateMetadata::default(), None)
        }
        Err(error) => {
            return Err(Status::internal(format!(
                "read template execution metadata {}: {error}",
                metadata_path.display()
            )));
        }
    };
    let recorded = metadata
        .execution_metadata()
        .map_err(|error| {
            Status::failed_precondition(format!(
                "invalid template execution metadata {}: {error}",
                metadata_path.display()
            ))
        })?
        .cloned();
    let arch = metadata
        .arch
        .as_deref()
        .map_or(response_arch, normalize_arch)
        .to_owned();
    let execution = match recorded {
        Some(execution) => execution,
        None => {
            let architecture = normalize_arch(&arch)
                .parse::<Arch>()
                .map_err(|error| Status::failed_precondition(error.to_string()))?;
            ExecutionMetadata::initial_firecracker(architecture, vec![])
        }
    };
    // The typed parse skips fields it does not model; every value in the
    // document must still parse, and the document must be one object.
    if let Some(bytes) = bytes {
        let document = serde_json::from_slice::<serde_json::Value>(&bytes).map_err(|error| {
            Status::failed_precondition(format!(
                "parse template metadata {}: {error}",
                metadata_path.display()
            ))
        })?;
        if !document.is_object() {
            return Err(Status::failed_precondition(format!(
                "invalid template metadata {}: the document is not a JSON object",
                metadata_path.display()
            )));
        }
    }
    let guest_architecture = execution.guest().architecture;
    if let Some(recorded_arch) = metadata.arch.as_deref()
        && metadata.execution.is_some()
        && arch != guest_architecture.as_str()
    {
        return Err(Status::failed_precondition(format!(
            "invalid template metadata {}: arch {recorded_arch:?} does not match the execution's guest architecture \"{guest_architecture}\"",
            metadata_path.display()
        )));
    }
    let (vcpu, memory_mib, _) = metadata.runtime_defaults();
    Ok(TemplateLookupMetadata {
        arch,
        spaced: TemplateSpacedCompatibility {
            version: metadata.spaced_version,
            compatibility_family: metadata.spaced_compatibility_family,
        },
        runtime_defaults: TemplateRuntimeDefaults {
            vcpu,
            memory_mib,
            balloon: metadata
                .balloon
                .map_or(TemplateBalloon::Absent, TemplateBalloon::Configured),
        },
        execution,
    })
}

/// The execution [`template_lookup_metadata`] reads from `template_dir`.
#[cfg(test)]
pub(super) fn template_execution_metadata(
    template_dir: &str,
    fallback_arch: &str,
) -> Result<pplx_space_execution_spec::ExecutionMetadata, Status> {
    template_lookup_metadata(template_dir, fallback_arch).map(|metadata| metadata.execution)
}

#[derive(Clone, Debug, Default)]
pub(super) struct TemplateRuntimeDefaults {
    pub(super) vcpu: Option<u32>,
    pub(super) memory_mib: Option<u32>,
    pub(super) balloon: TemplateBalloon,
}

/// The template's opt-in balloon device. Unlike the sizing defaults, a
/// present but invalid setting is kept so a cold boot can reject it rather
/// than silently boot without the device the template asked for.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) enum TemplateBalloon {
    #[default]
    Absent,
    Configured(pplx_space_execution_spec::BalloonConfig),
    Invalid(String),
}

impl TemplateBalloon {
    fn from_metadata(value: Option<serde_json::Value>) -> Self {
        match value {
            None => Self::Absent,
            Some(value) => match serde_json::from_value(value) {
                Ok(config) => Self::Configured(config),
                Err(error) => Self::Invalid(error.to_string()),
            },
        }
    }

    /// The device a cold boot with `memory_mib` of guest memory renders.
    pub(super) fn for_memory_mib(
        &self,
        memory_mib: u32,
    ) -> Result<Option<pplx_space_execution_spec::BalloonConfig>, Status> {
        match self {
            Self::Absent => Ok(None),
            Self::Configured(config) => config
                .validate_for_memory_mib(memory_mib)
                .map(|()| Some(*config))
                .map_err(|error| {
                    Status::failed_precondition(format!("template metadata balloon: {error}"))
                }),
            Self::Invalid(error) => Err(Status::failed_precondition(format!(
                "template metadata balloon: {error}"
            ))),
        }
    }
}

#[derive(Debug, Default, serde::Deserialize)]
struct TemplateMetadataReader {
    vcpu: Option<u8>,
    memory_mib: Option<u32>,
    balloon: Option<serde_json::Value>,
}

impl TemplateMetadataReader {
    fn runtime_defaults(self) -> TemplateRuntimeDefaults {
        let positive = |value: Option<u32>| value.filter(|value| *value > 0);
        TemplateRuntimeDefaults {
            vcpu: self.vcpu.filter(|value| *value > 0).map(u32::from),
            memory_mib: positive(self.memory_mib),
            balloon: TemplateBalloon::from_metadata(self.balloon),
        }
    }
}

pub(super) fn template_runtime_defaults(template_dir: &str) -> TemplateRuntimeDefaults {
    let metadata_path = std::path::Path::new(template_dir).join("metadata.json");
    let Ok(metadata_json) = std::fs::read_to_string(metadata_path) else {
        return TemplateRuntimeDefaults::default();
    };
    let Ok(metadata) = serde_json::from_str::<TemplateMetadataReader>(&metadata_json) else {
        return TemplateRuntimeDefaults::default();
    };
    metadata.runtime_defaults()
}

#[derive(Debug, Default)]
pub(super) struct TemplateSpacedCompatibility {
    pub(super) version: Option<String>,
    pub(super) compatibility_family: Option<String>,
}

pub(super) fn reject_incompatible_template_spaced_compatibility(
    template: &str,
    content_hash: &str,
    template_version: Option<&str>,
    template_compatibility_family: Option<&str>,
) -> Result<(), tonic::Status> {
    pplx_space_spaced_protocol::validate_spaced_guest_compatibility(
        template_version,
        template_compatibility_family,
    )
    .map_err(|error| {
        tracing::error!(
            template,
            content_hash,
            %error,
            "rejecting template with unsupported spaced guest identity"
        );
        tonic::Status::failed_precondition(format!(
            "template '{template}' ({content_hash}): {error}"
        ))
    })
}

/// A bound request must be positively acknowledged before its response is
/// persisted or used to launch. Older node-managers discard the optional field.
pub(super) fn require_environment_acknowledgement(
    requested: &pplx_space_execution_spec::ExecutionMetadata,
    resolved: &pplx_space_execution_spec::ExecutionMetadata,
) -> Result<(), Status> {
    if let Some(expected) = requested.environment()
        && resolved.environment() != Some(expected)
    {
        return Err(Status::failed_precondition(format!(
            "node-manager did not acknowledge requested execution environment {expected}"
        )));
    }
    Ok(())
}

/// Explicit selection cannot relabel a template. Selected and non-default
/// bindings may use snapshots at create and cluster-owned identity once the
/// serving node admits them, and non-default bindings may also fill and adopt
/// pools and boot warm; paths that capture or load memory also require the
/// environment's qualified memory-state support.
pub(super) fn validate_environment_create(
    request: &crate::proto::CreateRequest,
    environment: Option<pplx_space_execution_spec::EnvironmentReference>,
    execution: &pplx_space_execution_spec::ExecutionMetadata,
) -> Result<bool, tonic::Status> {
    if environment.is_some() && environment != execution.environment() {
        return Err(tonic::Status::failed_precondition(
            "requested environment differs from the template binding",
        ));
    }
    let runtime = execution.runtime().kind;
    if runtime == pplx_space_execution_spec::RuntimeKind::CloudHypervisor
        && (request
            .sandbox_id
            .as_deref()
            .is_some_and(|id| !id.is_empty())
            || request.route_identity.is_some())
    {
        return Err(Status::failed_precondition(
            "selected environment requires qualified cluster placement",
        ));
    }
    let capabilities = runtime.baseline_capabilities();
    if !capabilities.prewarmed_pool
        && (is_pool_member(request) || request.boot_mode == crate::proto::BootMode::Pool as i32)
    {
        return Err(Status::failed_precondition(
            "runtime does not support warm pools",
        ));
    }
    if !capabilities.snapshot
        && (request.snapshots_enabled
            || request.boot_mode != crate::proto::BootMode::Cold as i32
            || request.pool_template.is_some())
    {
        return Err(Status::failed_precondition(
            "runtime supports cold creation only",
        ));
    }
    if execution.runtime().kind == pplx_space_execution_spec::RuntimeKind::CloudHypervisor
        && execution.environment().is_none()
    {
        return Err(Status::failed_precondition(
            "standalone runtime requires a bound template",
        ));
    }
    let requested_runtime = request
        .runtime
        .parse::<pplx_space_execution_spec::RuntimeKind>()
        .map_err(|error| Status::invalid_argument(error.to_string()))?;
    if requested_runtime != execution.runtime().kind {
        return Err(Status::failed_precondition(
            "requested runtime differs from the template binding",
        ));
    }
    let non_default = is_non_default_execution(execution);
    // A selected create, or one that requires an environment, always boots
    // cold, so only its snapshots load memory.
    let memory_state = if environment.is_some() || request.required_environment.is_some() {
        request.snapshots_enabled
    } else {
        requests_memory_state(request)
    };
    if (non_default || environment.is_some()) && memory_state && requires_cold_creation(execution) {
        return Err(tonic::Status::failed_precondition(
            "execution environment does not support the memory-state operations that pools, snapshots and base-snapshot boot require",
        ));
    }
    Ok(non_default)
}

/// Pool donors are matched by build, so every member of a build must carry the
/// build's own binding. Checked from the request alone, before any node or
/// template call.
pub(super) fn validate_selected_create_fields(
    request: &crate::proto::CreateRequest,
) -> Result<(), tonic::Status> {
    if is_pool_member(request) {
        return Err(tonic::Status::failed_precondition(
            "pool members take their template's binding; select the environment when building the template",
        ));
    }
    Ok(())
}

/// An empty pool template names no pool, as everywhere else in Create.
fn is_pool_member(request: &crate::proto::CreateRequest) -> bool {
    request
        .pool_template
        .as_deref()
        .is_some_and(|value| !value.is_empty())
}

/// Pool members are paused for adoption and cloning, base-snapshot boot loads
/// memory, and enabled snapshots capture it.
fn requests_memory_state(request: &crate::proto::CreateRequest) -> bool {
    is_pool_member(request)
        || request.snapshots_enabled
        || request.boot_mode != crate::proto::BootMode::Cold as i32
}

/// Node-local cold creation may select a compatible consumer before its first
/// persisted execution. Cluster-directed work, pools and a required
/// environment keep the exact binding their placement and donors were chosen
/// for.
pub(super) fn allows_node_local_environment_selection(
    request: &crate::proto::CreateRequest,
) -> bool {
    request.sandbox_id.as_deref().is_none_or(str::is_empty)
        && request.route_identity.is_none()
        && request.required_environment.is_none()
        && !requests_memory_state(request)
}

/// A non-default base snapshot boots only under the environment that captured
/// it. Restore selects its consumer from this producer, so a snapshot captured
/// under another binding would silently move the sandbox off its template's
/// environment. E0 and legacy executions keep their existing contract, in
/// which missing provenance means E0, and refuse only a snapshot recorded
/// under a non-default environment.
pub(super) fn base_snapshot_matches_execution(
    snapshot_dir: &str,
    execution: &pplx_space_execution_spec::ExecutionMetadata,
) -> bool {
    let producer = super::create_support::read_base_snapshot_execution_metadata(
        std::path::Path::new(snapshot_dir),
    );
    if !is_non_default_execution(execution) {
        // Unreadable provenance keeps failing where it always has, at staging.
        let Ok(producer) = producer else {
            return true;
        };
        if !is_non_default_execution(producer.execution()) {
            return true;
        }
        tracing::info!(
            snapshot_dir,
            producer = ?producer.execution().environment(),
            "base snapshot was captured under a non-default environment; booting cold"
        );
        return false;
    }
    match producer {
        Ok(producer)
            if producer.execution().environment() == execution.environment()
                && boot_components_match(producer.execution(), execution) =>
        {
            true
        }
        Ok(producer) => {
            tracing::info!(
                snapshot_dir,
                producer = ?producer.execution().environment(),
                consumer = ?execution.environment(),
                "base snapshot was captured under another execution binding; booting cold"
            );
            false
        }
        Err(error) => {
            tracing::warn!(
                snapshot_dir,
                %error,
                "base snapshot provenance is unreadable; booting cold"
            );
            false
        }
    }
}

pub(super) fn base_snapshot_execution_matches(
    snapshot_dir: &str,
    producer: &pplx_space_execution_spec::ExecutionMetadata,
    execution: &pplx_space_execution_spec::ExecutionMetadata,
) -> bool {
    let ok = if !is_non_default_execution(execution) {
        !is_non_default_execution(producer)
    } else {
        producer.environment() == execution.environment()
            && boot_components_match(producer, execution)
    };
    if !ok {
        tracing::info!(
            snapshot_dir,
            producer = ?producer.environment(),
            consumer = ?execution.environment(),
            "base snapshot was captured under another execution binding; booting cold"
        );
    }
    ok
}

fn boot_components_match(
    producer: &pplx_space_execution_spec::ExecutionMetadata,
    consumer: &pplx_space_execution_spec::ExecutionMetadata,
) -> bool {
    producer.components().len() == consumer.components().len()
        && consumer.components().iter().all(|exp| {
            exp.digest.is_some()
                && producer
                    .component(exp.kind, exp.role.as_ref())
                    .is_some_and(|act| {
                        let fmt_ok = act
                            .format
                            .as_ref()
                            .zip(exp.format.as_ref())
                            .is_none_or(|(l, r)| l == r);
                        act.digest == exp.digest && fmt_ok
                    })
        })
}

/// The environment a bound pod requires its create to boot a build of
/// (`CreateRequest.required_environment`), parsed. It isn't a selection, so
/// a request naming both is refused rather than one silently winning. It
/// names the build by its exact digest, as a bound pod does, and no runtime,
/// which the create takes from the build it resolves.
pub(super) fn required_environment(
    request: &crate::proto::CreateRequest,
    selected: Option<pplx_space_execution_spec::EnvironmentReference>,
) -> Result<Option<pplx_space_execution_spec::EnvironmentReference>, Status> {
    let Some(value) = request.required_environment.as_deref() else {
        return Ok(None);
    };
    if selected.is_some() {
        return Err(Status::invalid_argument(
            "required_environment excludes the environment create input",
        ));
    }
    // The required build's binding names the runtime. A request that names
    // none is also one an older sandbox-manager, which drops this field,
    // refuses for want of a runtime instead of booting its preferred build.
    if !request.runtime.is_empty() {
        return Err(Status::invalid_argument(
            "required_environment takes no runtime: the required build's binding names it",
        ));
    }
    // A pool member takes its template's binding and is paused for adoption,
    // which a required create, always cold, never is.
    if is_pool_member(request) {
        return Err(Status::invalid_argument(
            "required_environment excludes pool_template",
        ));
    }
    // Template-manager answers a required lookup only for an exact digest.
    if request.content_hash.as_deref().is_none_or(str::is_empty) {
        return Err(Status::invalid_argument(
            "required_environment takes an exact content_hash",
        ));
    }
    value
        .parse()
        .map(Some)
        .map_err(|error: pplx_space_content_digest::DigestParseError| {
            Status::invalid_argument(format!("invalid required_environment: {error}"))
        })
}

/// Refuse a template build whose binding isn't cached in `required`'s
/// partition. The partition, not the reference, is what has to match: E0
/// shares the legacy partition with unbound builds, and a legacy-layout
/// build bound to another environment is adopted in the legacy partition
/// but read by its binding's.
pub(super) fn require_environment_partition(
    required: pplx_space_execution_spec::EnvironmentReference,
    execution: &pplx_space_execution_spec::ExecutionMetadata,
) -> Result<(), Status> {
    if !is_in_environment_partition(required, Some(execution)) {
        return Err(Status::failed_precondition(format!(
            "the node's build of the template is in cache partition {}, not the required \
             environment {required}'s",
            sandbox_template_partition(Some(execution))
        )));
    }
    Ok(())
}

/// Whether a build or sandbox with binding `execution` (`None` for one
/// predating bindings) is in `required`'s cache partition.
pub(super) fn is_in_environment_partition(
    required: pplx_space_execution_spec::EnvironmentReference,
    execution: Option<&pplx_space_execution_spec::ExecutionMetadata>,
) -> bool {
    sandbox_template_partition(execution)
        == pplx_space_node_runtime_core::catalog::template_cache_partition(Some(required))
}

/// Decode the additive input before normal admission. Both legacy inputs must
/// be absent so an old server cannot ignore selection and execute default work.
pub(super) fn normalize_environment_input(
    request: &mut crate::proto::CreateRequest,
) -> Result<Option<pplx_space_execution_spec::EnvironmentReference>, Status> {
    let Some(input) = request.environment.take() else {
        return Ok(None);
    };
    if !request.template.is_empty() || !request.runtime.is_empty() {
        return Err(Status::invalid_argument("provide exactly one create input"));
    }
    let reference =
        input
            .reference
            .parse()
            .map_err(|error: pplx_space_content_digest::DigestParseError| {
                Status::invalid_argument(error.to_string())
            })?;
    request.template = input.template;
    Ok(Some(reference))
}

/// The initial environment's reference for `arch`. Only Linux/x86_64 has
/// one; the execution catalog computes it once, and is the one place that
/// decides which environment is the initial one.
fn initial_environment_reference(
    arch: pplx_space_cpu_arch::Arch,
) -> Option<pplx_space_execution_spec::EnvironmentReference> {
    match arch {
        pplx_space_cpu_arch::Arch::X86_64 => {
            Some(pplx_space_node_runtime_core::catalog::initial_environment_reference())
        }
        pplx_space_cpu_arch::Arch::Aarch64 => None,
    }
}

/// Template cache partition of the build a sandbox with this binding was
/// created from. A sandbox boots its template's binding, so the two agree
/// until a runtime upgrade rebinds the sandbox; callers whose guess then
/// misses fall back through their existing lineage checks.
pub(crate) fn sandbox_template_partition(
    execution: Option<&pplx_space_execution_spec::ExecutionMetadata>,
) -> pplx_space_template_model::TemplateCachePartition {
    pplx_space_node_runtime_core::catalog::template_cache_partition(
        execution.and_then(|execution| execution.environment()),
    )
}

/// Where a capture sandbox's base snapshot is published: under the cache
/// partition of the environment it booted, so a twin's capture never
/// overwrites its legacy sibling's snapshot.
pub(crate) fn template_base_snapshot_dir(
    template: &str,
    content_hash: &str,
    partition: pplx_space_template_model::TemplateCachePartition,
    vcpu: u32,
    memory_mib: u32,
) -> String {
    pplx_space_artifact_model::template_snapshot_dir(
        template,
        content_hash,
        partition,
        vcpu,
        memory_mib,
    )
}

/// The cache partition a template base snapshot is published under: the one
/// template-manager names for the build the capture booted, else the legacy
/// one. A legacy-layout build bound to another environment is adopted in the
/// legacy partition, so the legacy partition is accepted whatever the
/// capture's binding; any other partition must be the binding's own, so a
/// snapshot is never filed under an environment it wasn't captured in.
pub(crate) fn template_snapshot_partition(
    requested: Option<&str>,
    execution: Option<&pplx_space_execution_spec::ExecutionMetadata>,
) -> Result<pplx_space_template_model::TemplateCachePartition, tonic::Status> {
    use pplx_space_template_model::TemplateCachePartition;
    let Some(requested) = requested else {
        return Ok(TemplateCachePartition::Legacy);
    };
    let partition = TemplateCachePartition::from_key(requested).map_err(|error| {
        tonic::Status::invalid_argument(format!(
            "invalid template snapshot cache_partition {requested:?}: {error}"
        ))
    })?;
    if partition != TemplateCachePartition::Legacy
        && partition != sandbox_template_partition(execution)
    {
        return Err(tonic::Status::failed_precondition(format!(
            "template snapshot cache_partition {partition} isn't the capture sandbox's"
        )));
    }
    Ok(partition)
}

/// Fleet placement and pool identity must understand a complete binding before
/// a non-default template can use those paths, independently of snapshot support.
pub(super) fn is_non_default_execution(
    execution: &pplx_space_execution_spec::ExecutionMetadata,
) -> bool {
    sandbox_template_partition(Some(execution))
        != pplx_space_template_model::TemplateCachePartition::Legacy
}

/// Bound environments require qualified memory-state support before any
/// capture or warm creation. Legacy records retain their existing contract.
pub(super) fn requires_cold_creation(
    execution: &pplx_space_execution_spec::ExecutionMetadata,
) -> bool {
    let Some(reference) = execution.environment() else {
        return false;
    };
    use pplx_space_node_runtime_core::catalog::CompiledEnvironment;
    match CompiledEnvironment::for_architecture(execution.guest().architecture) {
        Ok(environments) => !environments.into_iter().any(|entry| {
            entry.supports_memory_state() && entry.definition().reference() == reference
        }),
        Err(error) => {
            tracing::warn!(%error, "additional environment catalog unavailable; retaining initial memory-state support");
            Some(reference) != initial_environment_reference(execution.guest().architecture)
        }
    }
}

#[cfg(test)]
mod tests;

/// Reject timer-driven operations at policy admission, before a sandbox can
/// become resident with a policy its adapter will never execute.
pub(super) fn validate_runtime_lifecycle_policy(
    runtime: pplx_space_execution_spec::RuntimeKind,
    policy: &pplx_space_auto_lifecycle::AutoLifecyclePolicy,
) -> Result<(), Status> {
    let capabilities = runtime.baseline_capabilities();
    if !capabilities.pause_resume
        && policy.contains_action(pplx_space_auto_lifecycle::AutoLifecycleIdleAction::Pause)
    {
        return Err(Status::failed_precondition(
            "runtime does not support automatic pause",
        ));
    }
    if !capabilities.snapshot
        && policy.contains_action(pplx_space_auto_lifecycle::AutoLifecycleIdleAction::Suspend)
    {
        return Err(Status::failed_precondition(
            "runtime does not support automatic suspend",
        ));
    }
    Ok(())
}

/// Runtime support does not qualify every installed environment for persisted
/// state. In particular, historical cold-only CH identities remain cold-only.
pub(super) fn validate_execution_lifecycle_policy(
    execution: Option<&pplx_space_execution_spec::ExecutionMetadata>,
    policy: &pplx_space_auto_lifecycle::AutoLifecyclePolicy,
) -> Result<(), Status> {
    if execution.is_some_and(requires_cold_creation)
        && policy.contains_action(pplx_space_auto_lifecycle::AutoLifecycleIdleAction::Suspend)
    {
        return Err(Status::failed_precondition(
            "execution environment does not support automatic suspend",
        ));
    }
    Ok(())
}
