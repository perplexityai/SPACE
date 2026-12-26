use super::*;
pub(super) use crate::sidecar::sidecar_alive;
use pplx_space_node_runtime_core::cgroup::{DEFAULT_SANDBOX_MEMORY_HEADROOM_MIB, MemoryAllocation};

#[derive(Debug, thiserror::Error)]
pub enum RuntimeArtifactReadError {
    #[error("read runtime metadata {path}: {source}")]
    Read {
        path: std::path::PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("parse runtime metadata {path}: {source}")]
    Parse {
        path: std::path::PathBuf,
        #[source]
        source: serde_json::Error,
    },
    #[error("invalid snapshot runtime metadata {path}: {source}")]
    Snapshot {
        path: std::path::PathBuf,
        #[source]
        source: crate::snapshot_upload::SnapshotRuntimeMetadataError,
    },
    #[error("non-Firecracker sandbox is missing its durable execution binding")]
    MissingBinding,
    #[error("unsupported host architecture: {0}")]
    Architecture(String),
    #[error(transparent)]
    Execution(#[from] pplx_space_execution_spec::ExecutionMetadataError),
}

pub(super) fn host_architecture() -> Result<pplx_space_cpu_arch::Arch, RuntimeArtifactReadError> {
    std::env::consts::ARCH
        .parse()
        .map_err(|error: pplx_space_cpu_arch::ArchParseError| {
            RuntimeArtifactReadError::Architecture(error.to_string())
        })
}

#[cfg(test)]
thread_local! {
    /// How often this thread has read a sandbox's `metadata.json`.
    pub(super) static METADATA_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn sandbox_artifact_metadata_in(
    cache_dir: &std::path::Path,
    sandbox_id: &str,
) -> Result<Option<pplx_space_artifact_model::SandboxArtifactMetadata>, RuntimeArtifactReadError> {
    let path = cache_dir.join(sandbox_id).join("metadata.json");
    #[cfg(test)]
    METADATA_READS.with(|reads| reads.set(reads.get() + 1));
    match std::fs::read(&path) {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|source| RuntimeArtifactReadError::Parse { path, source }),
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(source) => Err(RuntimeArtifactReadError::Read { path, source }),
    }
}

/// The empty disk slots the sandbox's last boot or restore recorded on this
/// node: none when it has no `metadata.json` here. A record that cannot be
/// read is an error for the caller to decide, not a count of zero.
#[cfg(test)]
pub(super) fn recorded_empty_disk_slots(
    cache_dir: &std::path::Path,
    sandbox_id: &str,
) -> Result<pplx_space_execution_spec::EmptyDiskSlots, RuntimeArtifactReadError> {
    Ok(sandbox_artifact_metadata_in(cache_dir, sandbox_id)?
        .map(|metadata| metadata.empty_disk_slots)
        .unwrap_or_default())
}

/// The guest memory a sandbox's activation recorded on the node, if its
/// artifact metadata names one.
pub(super) fn sandbox_guest_memory(sandbox_id: &str) -> Option<pplx_space_byte_size::MemorySize> {
    sandbox_artifact_metadata_in(std::path::Path::new(CACHE_DIR), sandbox_id)
        .ok()
        .flatten()
        .and_then(|metadata| metadata.guest_memory)
}

/// A sandbox ID and even its route can survive a new VM. Only a matching
/// node execution may supply limits for a wake that already completed.
pub(super) fn same_receipt_execution(
    before: &crate::db::SandboxRow,
    after: &crate::db::SandboxRow,
) -> bool {
    before.id == after.id
        && before.node_execution_id.is_some()
        && before.node_execution_id == after.node_execution_id
        && before.pid.is_some()
        && before.pid == after.pid
        && before.state == after.state
        && before.space_api_route_identity == after.space_api_route_identity
}

/// Read the VM controller, not the sidecar, launch reservation or snapshot topology.
pub(super) fn recorded_effective_shape(sandbox_id: &str) -> Option<SandboxEffectiveShape> {
    recorded_effective_shape_in(std::path::Path::new(CACHE_DIR), cgroup_parent(), sandbox_id)
}

fn recorded_effective_shape_in(
    cache: &std::path::Path,
    parent: &std::path::Path,
    sandbox_id: &str,
) -> Option<SandboxEffectiveShape> {
    // Legacy restores with no guest memory evidence use the host ceiling.
    // Metadata proves the limit was guest-derived, but its launch value may
    // have been superseded by a live update.
    // Without the launch policy, a larger ceiling could be scaled overhead
    // or a later resize. Only accept the unambiguous fixed-headroom match.
    let metadata = sandbox_artifact_metadata_in(cache, sandbox_id)
        .ok()
        .flatten();
    let topology = metadata
        .as_ref()
        .and_then(|m| m.effective_guest_vcpu())
        .map(|n| n.get().get());
    let allocation = metadata.and_then(|m| m.guest_memory).and_then(|m| {
        let guest_mib = u32::try_from(m.as_mib_floor()).ok()?;
        Some(MemoryAllocation {
            guest_mib,
            cgroup_mib: u64::from(guest_mib) + DEFAULT_SANDBOX_MEMORY_HEADROOM_MIB,
        })
    });
    live_shape_in(parent, sandbox_id, topology, allocation)
}

pub(super) fn live_shape(
    sandbox_id: &str,
    topology: Option<u32>,
    allocation: Option<MemoryAllocation>,
) -> Option<SandboxEffectiveShape> {
    live_shape_in(cgroup_parent(), sandbox_id, topology, allocation)
}

fn cgroup_parent() -> &'static std::path::Path {
    let mounted = std::path::Path::new(crate::watchdog::SANDBOX_CGROUP_PARENT);
    if mounted.is_dir() {
        mounted
    } else {
        std::path::Path::new(pplx_space_node_runtime_core::cgroup_paths::CGROUP_BASE)
    }
}

fn live_shape_in(
    parent: &std::path::Path,
    sandbox_id: &str,
    topology: Option<u32>,
    allocation: Option<MemoryAllocation>,
) -> Option<SandboxEffectiveShape> {
    let path =
        pplx_space_node_runtime_core::cgroup_paths::jailer_cgroup_path_in(parent, sandbox_id);
    let live = pplx_space_node_runtime_core::cgroup::applied_resources(&path, allocation);
    effective_shape(
        topology,
        allocation.map(|a| a.guest_mib),
        live.vcpu,
        live.memory_mib,
    )
}

pub(super) fn effective_shape(
    vcpu: Option<u32>,
    memory_mib: Option<u32>,
    applied_vcpu: Option<u32>,
    applied_memory_mib: Option<u32>,
) -> Option<SandboxEffectiveShape> {
    let vcpu = vcpu.filter(|count| *count > 0);
    let applied_vcpu = applied_vcpu.filter(|count| *count > 0);
    let memory_mib = memory_mib.filter(|mib| *mib > 0);
    let applied_memory_mib = applied_memory_mib.filter(|mib| *mib > 0);
    (vcpu.is_some()
        || memory_mib.is_some()
        || applied_vcpu.is_some()
        || applied_memory_mib.is_some())
    .then_some(SandboxEffectiveShape {
        vcpu,
        applied_vcpu,
        applied_memory_mib,
        memory_mib,
    })
}

pub(super) fn sandbox_execution_metadata_in(
    cache_dir: &std::path::Path,
    sandbox_id: &str,
) -> Result<pplx_space_execution_spec::ExecutionMetadata, RuntimeArtifactReadError> {
    sandbox_disk_record_in(cache_dir, sandbox_id).map(|(execution, _)| execution)
}

/// One read of the record beside a sandbox's disk: the execution that
/// prepared it, and its empty disk slots.
pub(super) fn sandbox_disk_record_in(
    cache_dir: &std::path::Path,
    sandbox_id: &str,
) -> Result<
    (
        pplx_space_execution_spec::ExecutionMetadata,
        pplx_space_execution_spec::EmptyDiskSlots,
    ),
    RuntimeArtifactReadError,
> {
    match sandbox_artifact_metadata_in(cache_dir, sandbox_id)? {
        Some(metadata) => Ok((metadata.execution, metadata.empty_disk_slots)),
        None => Ok((
            initial_firecracker_execution_metadata()?,
            Default::default(),
        )),
    }
}

pub(super) fn sandbox_snapshot_execution_metadata(
    sandbox: &crate::db::SandboxRow,
) -> Result<pplx_space_execution_spec::SnapshotExecutionMetadata, RuntimeArtifactReadError> {
    sandbox_snapshot_execution_metadata_in(std::path::Path::new(CACHE_DIR), sandbox)
}

pub(super) fn sandbox_snapshot_execution_metadata_in(
    cache_dir: &std::path::Path,
    sandbox: &crate::db::SandboxRow,
) -> Result<pplx_space_execution_spec::SnapshotExecutionMetadata, RuntimeArtifactReadError> {
    use pplx_space_execution_spec::{RuntimeKind, SnapshotExecutionMetadata};
    let metadata = sandbox_artifact_metadata_in(cache_dir, &sandbox.id)?;
    // The durable execution is authoritative; the artifact supplies allocation
    // evidence. Only historical unbound Firecracker may use the E0 fallback.
    let execution = match sandbox.execution_metadata.as_ref() {
        Some(execution) => execution.clone(),
        None if sandbox.runtime.parse::<RuntimeKind>().ok() == Some(RuntimeKind::Firecracker) => {
            match metadata.as_ref() {
                Some(metadata) => metadata.execution.clone(),
                None => initial_firecracker_execution_metadata()?,
            }
        }
        None => return Err(RuntimeArtifactReadError::MissingBinding),
    };
    let mut snapshot = SnapshotExecutionMetadata::new(execution)?;
    if let Some(metadata) = metadata {
        snapshot = snapshot
            .with_cpu_budget(metadata.cpu_budget)
            .with_guest_memory(metadata.guest_memory)
            .with_empty_disk_slots(metadata.empty_disk_slots);
    }
    Ok(snapshot)
}

/// Environment whose template build is the parent of a parent-relative
/// rootfs stream: the snapshot sidecar's binding when it reads, else the
/// sandbox row's durable binding. Dropping to `None` on an unreadable sidecar
/// would name the legacy build, the wrong parent for a sandbox bound to
/// another environment.
pub(super) fn codec_environment(
    sandbox_id: &str,
    sidecar: Result<pplx_space_execution_spec::SnapshotExecutionMetadata, RuntimeArtifactReadError>,
    row: Option<&pplx_space_execution_spec::ExecutionMetadata>,
) -> Option<pplx_space_execution_spec::EnvironmentReference> {
    match sidecar {
        Ok(snapshot) => snapshot.execution().environment(),
        Err(error) => {
            tracing::warn!(
                sandbox_id,
                %error,
                "snapshot execution metadata is unreadable; taking the parent build's environment from the sandbox row"
            );
            row.and_then(|execution| execution.environment())
        }
    }
}

/// `guest_vcpu` is the guest's vCPU topology when it may differ from
/// `cpu_budget` (a restore); see
/// [`pplx_space_artifact_model::SandboxArtifactMetadata::record_guest_vcpu`].
/// `empty_disk_slots` is the count the VM boots with: a cold boot's own, or
/// the one a restore's snapshot recorded.
pub(super) fn activation_metadata_json(
    sandbox: &crate::db::SandboxRow,
    cpu_budget: Option<pplx_space_execution_spec::VcpuCount>,
    guest_memory: Option<pplx_space_byte_size::MemorySize>,
    guest_vcpu: Option<pplx_space_execution_spec::VcpuCount>,
    empty_disk_slots: pplx_space_execution_spec::EmptyDiskSlots,
) -> Result<String, Status> {
    let execution = match sandbox.execution_metadata.clone() {
        Some(execution) => execution,
        None => initial_firecracker_execution_metadata()
            .map_err(|error| Status::failed_precondition(error.to_string()))?,
    };
    let mut metadata = sandbox_artifact_metadata(sandbox, execution, cpu_budget, guest_memory)?;
    metadata.record_guest_vcpu(guest_vcpu);
    metadata.empty_disk_slots = empty_disk_slots;
    serialize_activation_metadata(&metadata)
}

/// The sandbox's `metadata.json`, recording `execution` as its disk's.
/// `empty_disk_slots` is the count the sandbox had when the disk was
/// written; the next snapshot of the sandbox reads it from this record.
pub(super) fn sandbox_artifact_metadata_json(
    sandbox: &crate::db::SandboxRow,
    execution: pplx_space_execution_spec::ExecutionMetadata,
    cpu_budget: Option<pplx_space_execution_spec::VcpuCount>,
    guest_memory: Option<pplx_space_byte_size::MemorySize>,
    empty_disk_slots: pplx_space_execution_spec::EmptyDiskSlots,
) -> Result<String, Status> {
    let mut metadata = sandbox_artifact_metadata(sandbox, execution, cpu_budget, guest_memory)?;
    metadata.empty_disk_slots = empty_disk_slots;
    serialize_activation_metadata(&metadata)
}

fn serialize_activation_metadata(
    metadata: &pplx_space_artifact_model::SandboxArtifactMetadata,
) -> Result<String, Status> {
    serde_json::to_string(metadata)
        .map_err(|error| Status::internal(format!("serialize activation metadata: {error}")))
}

fn sandbox_artifact_metadata(
    sandbox: &crate::db::SandboxRow,
    execution: pplx_space_execution_spec::ExecutionMetadata,
    cpu_budget: Option<pplx_space_execution_spec::VcpuCount>,
    guest_memory: Option<pplx_space_byte_size::MemorySize>,
) -> Result<pplx_space_artifact_model::SandboxArtifactMetadata, Status> {
    use pplx_space_artifact_model::SandboxArtifactMetadata;
    let invalid = |error: String| Status::failed_precondition(error);
    let mut metadata = SandboxArtifactMetadata::new(
        sandbox
            .id
            .parse::<SandboxId>()
            .map_err(|error| invalid(error.to_string()))?,
        execution,
        sandbox
            .template
            .parse::<pplx_space_template_model::TemplateName>()
            .map_err(|error| invalid(error.to_string()))?,
        sandbox
            .template_hash
            .as_deref()
            .map(str::parse::<pplx_space_content_digest::ContentHash>)
            .transpose()
            .map_err(|error| invalid(error.to_string()))?,
    );
    if !sandbox.guest_image.legacy_transport() {
        metadata = metadata.with_guest_image(sandbox.guest_image);
    }
    metadata.cpu_budget = cpu_budget;
    metadata.guest_memory = guest_memory;
    Ok(metadata)
}

fn initial_firecracker_execution_metadata()
-> Result<pplx_space_execution_spec::ExecutionMetadata, RuntimeArtifactReadError> {
    Ok(
        pplx_space_execution_spec::ExecutionMetadata::initial_firecracker(
            host_architecture()?,
            vec![],
        ),
    )
}

fn legacy_snapshot_execution_metadata()
-> Result<pplx_space_execution_spec::SnapshotExecutionMetadata, RuntimeArtifactReadError> {
    Ok(pplx_space_execution_spec::SnapshotExecutionMetadata::new(
        initial_firecracker_execution_metadata()?,
    )?)
}

pub(super) fn checkpoint_execution_metadata(
    snapshot_dir: &str,
) -> Result<pplx_space_execution_spec::SnapshotExecutionMetadata, RuntimeArtifactReadError> {
    let runtime_path = std::path::PathBuf::from(snapshot_dir).join("runtime.json");
    match std::fs::read(&runtime_path) {
        Ok(bytes) => {
            return serde_json::from_slice::<pplx_space_execution_spec::SnapshotExecutionMetadata>(
                &bytes,
            )
            .map_err(|source| RuntimeArtifactReadError::Parse {
                path: runtime_path,
                source,
            });
        }
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => {}
        Err(source) => {
            return Err(RuntimeArtifactReadError::Read {
                path: runtime_path,
                source,
            });
        }
    }

    let snapshot_path = std::path::PathBuf::from(snapshot_dir).join("snapshot.json");
    match std::fs::read(&snapshot_path) {
        Ok(bytes) => match serde_json::from_slice::<crate::snapshot_upload::SnapshotMeta>(&bytes) {
            Ok(metadata) => metadata
                .execution_metadata(host_architecture()?)
                .map_err(|source| RuntimeArtifactReadError::Snapshot {
                    path: snapshot_path,
                    source,
                }),
            // Scheduled legacy sidecars contain only name/type/timestamp. A
            // versioned snapshot that fails validation is not such a sidecar.
            Err(source)
                if source.is_data()
                    && serde_json::from_slice::<serde_json::Value>(&bytes)
                        .is_ok_and(|value| value.get("version").is_none()) =>
            {
                legacy_snapshot_execution_metadata()
            }
            Err(source) => Err(RuntimeArtifactReadError::Parse {
                path: snapshot_path,
                source,
            }),
        },
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => {
            legacy_snapshot_execution_metadata()
        }
        Err(source) => Err(RuntimeArtifactReadError::Read {
            path: snapshot_path,
            source,
        }),
    }
}

#[derive(Debug, thiserror::Error)]
pub(super) enum NodeManagerConnectError {
    #[error("node-manager client: {0}")]
    Client(String),
}

pub(super) async fn connect_node(
    node_manager: &crate::node_manager_transport::NodeManagerConnector,
) -> Result<pplx_space_node_mgr_client::NodeManagerGrpcClient, NodeManagerConnectError> {
    node_manager
        .connect()
        .await
        .map_err(|e| NodeManagerConnectError::Client(e.to_string()))
}

pub(super) fn format_uptime(secs: u64) -> String {
    let h = secs / 3600;
    let m = (secs % 3600) / 60;
    let s = secs % 60;
    if h > 0 {
        format!("{h:02}:{m:02}:{s:02}")
    } else {
        format!("{m:02}:{s:02}")
    }
}

pub(super) fn system_time_to_proto(time: &SystemTime) -> Option<prost_types::Timestamp> {
    let duration = time.duration_since(std::time::UNIX_EPOCH).ok()?;
    Some(prost_types::Timestamp {
        seconds: duration.as_secs() as i64,
        nanos: duration.subsec_nanos() as i32,
    })
}

pub(super) fn duration_to_proto(duration: Duration) -> prost_types::Duration {
    prost_types::Duration {
        seconds: duration.as_secs() as i64,
        nanos: duration.subsec_nanos() as i32,
    }
}

#[cfg(test)]
mod tests;
