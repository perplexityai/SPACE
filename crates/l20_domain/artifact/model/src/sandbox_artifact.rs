//! Durable metadata stored beside a sandbox's node-local files.

use pplx_space_byte_size::MemorySize;
use pplx_space_content_digest::ContentHash;
use pplx_space_execution_spec::{
    EmptyDiskSlots, ExecutionMetadata, VcpuCount, guest_image::GuestImageContract,
};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_template_model::TemplateName;
use serde::{Deserialize, Deserializer, Serialize, Serializer, de};

/// Current sandbox `metadata.json` schema version.
pub const SANDBOX_ARTIFACT_METADATA_VERSION: u32 = 2;
const GUEST_ARTIFACT_METADATA_VERSION: u32 = 4;
/// The version a schema 2 file is written with when its sandbox has empty
/// disk slots. A release that predates the slots reads a schema 2 file that
/// holds a count as a file without slots, and it refuses this version. A
/// guest-image (schema 4) file needs no version of its own: that release
/// refuses a field it does not know.
const SLOTTED_ARTIFACT_METADATA_VERSION: u32 = 5;

/// Metadata stored at the sandbox cache root beside `instance/` and `snapshots/`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SandboxArtifactMetadata {
    schema_version: u32,
    pub sandbox_id: SandboxId,
    pub execution: ExecutionMetadata,
    pub template: TemplateName,
    pub content_hash: Option<ContentHash>,
    /// Admitted CPU allocation, preserved across snapshots and restores.
    /// Absence on older artifacts does not establish a default allocation.
    pub cpu_budget: Option<VcpuCount>,
    /// Admitted guest RAM, independent of the host cgroup overhead.
    pub guest_memory: Option<MemorySize>,
    /// The guest's vCPU topology where it differs from `cpu_budget`: a
    /// restore keeps the snapshot's vCPUs under whatever allocation it was
    /// given. Absent means the guest runs `cpu_budget` vCPUs. Set through
    /// [`Self::record_guest_vcpu`].
    guest_vcpu: Option<VcpuCount>,
    guest_image: Option<GuestImageContract>,
    /// Empty disk slots the VM booted with, which a snapshot of it records.
    /// Absent means zero. A release that predates the field cannot boot the
    /// slots, so a file with a count above zero is one that release refuses
    /// instead of restoring the VM without the drives its saved state names:
    /// a schema 2 file is written with schema version 5, and a guest-image
    /// (schema 4) file holds a field that release does not know.
    pub empty_disk_slots: EmptyDiskSlots,
}

impl SandboxArtifactMetadata {
    pub fn new(
        sandbox_id: SandboxId,
        execution: ExecutionMetadata,
        template: TemplateName,
        content_hash: Option<ContentHash>,
    ) -> Self {
        Self {
            schema_version: SANDBOX_ARTIFACT_METADATA_VERSION,
            sandbox_id,
            execution,
            template,
            content_hash,
            cpu_budget: None,
            guest_memory: None,
            guest_vcpu: None,
            guest_image: None,
            empty_disk_slots: EmptyDiskSlots::default(),
        }
    }

    pub fn with_cpu_budget(mut self, cpu_budget: Option<VcpuCount>) -> Self {
        self.cpu_budget = cpu_budget;
        self
    }

    pub fn with_guest_memory(mut self, memory: Option<MemorySize>) -> Self {
        self.guest_memory = memory;
        self
    }

    pub fn with_empty_disk_slots(mut self, slots: EmptyDiskSlots) -> Self {
        self.empty_disk_slots = slots;
        self
    }

    /// Records the guest's vCPU topology where it differs from `cpu_budget`,
    /// only in a schema 2 file. A release that predates the field refuses
    /// unknown fields in a guest-image (schema 4) file, on rollback and in a
    /// mixed-version pool clone alike, so a schema 4 file keeps reporting
    /// its allocation. Call after the CPU budget and guest image are set.
    pub fn record_guest_vcpu(&mut self, guest_vcpu: Option<VcpuCount>) {
        self.guest_vcpu = guest_vcpu.filter(|count| {
            self.schema_version == SANDBOX_ARTIFACT_METADATA_VERSION
                && Some(*count) != self.cpu_budget
        });
    }

    /// The vCPUs the guest runs: its recorded topology, else its allocation.
    pub fn effective_guest_vcpu(&self) -> Option<VcpuCount> {
        self.guest_vcpu.or(self.cpu_budget)
    }

    pub const fn schema_version(&self) -> u32 {
        self.schema_version
    }
    pub fn with_guest_image(mut self, image: GuestImageContract) -> Self {
        self.schema_version = GUEST_ARTIFACT_METADATA_VERSION;
        self.guest_image = Some(image);
        self.guest_vcpu = None;
        self
    }

    pub fn guest_image(&self) -> GuestImageContract {
        self.guest_image.unwrap_or_default()
    }
}

/// The file as it is written: the fields of [`SandboxArtifactMetadata`] in
/// their order, under the version the file is written with.
#[derive(Serialize)]
struct SandboxArtifactMetadataFile<'a> {
    schema_version: u32,
    sandbox_id: &'a SandboxId,
    execution: &'a ExecutionMetadata,
    template: &'a TemplateName,
    #[serde(skip_serializing_if = "Option::is_none")]
    content_hash: Option<&'a ContentHash>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cpu_budget: Option<&'a VcpuCount>,
    #[serde(skip_serializing_if = "Option::is_none")]
    guest_memory: Option<&'a MemorySize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    guest_vcpu: Option<&'a VcpuCount>,
    #[serde(skip_serializing_if = "Option::is_none")]
    guest_image: Option<&'a GuestImageContract>,
    #[serde(skip_serializing_if = "EmptyDiskSlots::is_zero")]
    empty_disk_slots: EmptyDiskSlots,
}

impl Serialize for SandboxArtifactMetadata {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let slotted = self.schema_version == SANDBOX_ARTIFACT_METADATA_VERSION
            && !self.empty_disk_slots.is_zero();
        SandboxArtifactMetadataFile {
            schema_version: if slotted {
                SLOTTED_ARTIFACT_METADATA_VERSION
            } else {
                self.schema_version
            },
            sandbox_id: &self.sandbox_id,
            execution: &self.execution,
            template: &self.template,
            content_hash: self.content_hash.as_ref(),
            cpu_budget: self.cpu_budget.as_ref(),
            guest_memory: self.guest_memory.as_ref(),
            guest_vcpu: self.guest_vcpu.as_ref(),
            guest_image: self.guest_image.as_ref(),
            empty_disk_slots: self.empty_disk_slots,
        }
        .serialize(serializer)
    }
}

#[derive(Deserialize)]
struct SandboxArtifactMetadataWire {
    schema_version: u32,
    sandbox_id: SandboxId,
    execution: ExecutionMetadata,
    template: TemplateName,
    #[serde(default)]
    content_hash: Option<ContentHash>,
    #[serde(default)]
    cpu_budget: Option<VcpuCount>,
    #[serde(default)]
    guest_memory: Option<MemorySize>,
    #[serde(default)]
    guest_vcpu: Option<VcpuCount>,
    #[serde(default)]
    guest_image: Option<GuestImageContract>,
    #[serde(default)]
    empty_disk_slots: EmptyDiskSlots,
    #[serde(flatten)]
    unknown: std::collections::BTreeMap<String, serde::de::IgnoredAny>,
}

impl<'de> Deserialize<'de> for SandboxArtifactMetadata {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let wire = SandboxArtifactMetadataWire::deserialize(deserializer)?;
        let slotted = !wire.empty_disk_slots.is_zero();
        let supported = match wire.schema_version {
            SANDBOX_ARTIFACT_METADATA_VERSION => wire.guest_image.is_none(),
            SLOTTED_ARTIFACT_METADATA_VERSION => {
                wire.guest_image.is_none() && slotted && wire.unknown.is_empty()
            }
            GUEST_ARTIFACT_METADATA_VERSION => wire.unknown.is_empty(),
            _ => false,
        };
        if !supported {
            return Err(de::Error::custom(format!(
                "unsupported sandbox metadata schema version {}",
                wire.schema_version
            )));
        }
        if slotted && wire.schema_version == SANDBOX_ARTIFACT_METADATA_VERSION {
            return Err(de::Error::custom(
                "sandbox metadata schema version 2 cannot record empty disk slots",
            ));
        }
        // The slot version is a schema 2 file on disk only: in memory the
        // metadata keeps one version, and the count says which is written.
        let schema_version = if wire.schema_version == SLOTTED_ARTIFACT_METADATA_VERSION {
            SANDBOX_ARTIFACT_METADATA_VERSION
        } else {
            wire.schema_version
        };
        Ok(Self {
            schema_version,
            sandbox_id: wire.sandbox_id,
            execution: wire.execution,
            template: wire.template,
            content_hash: wire.content_hash,
            cpu_budget: wire.cpu_budget,
            guest_memory: wire.guest_memory,
            guest_vcpu: wire.guest_vcpu,
            guest_image: wire.guest_image,
            empty_disk_slots: wire.empty_disk_slots,
        })
    }
}

#[cfg(test)]
mod tests;
