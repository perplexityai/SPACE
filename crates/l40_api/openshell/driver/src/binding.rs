//! The pairing between an OpenShell sandbox and the SPACE sandbox that runs it.
//!
//! The pairing is written into the SPACE sandbox's metadata when the sandbox is
//! created, so SPACE holds the only durable copy. [`BindingIndex`] is a cache
//! of it that the driver rebuilds by listing SPACE sandboxes.

use std::collections::HashMap;
use std::fmt;

use pplx_space_public_api::{
    PublicSandbox, PublicSandboxId, PublicSandboxMetadata, PublicSandboxMetadataValue,
};
use pplx_space_template_model::TemplateReference;

/// Metadata key holding the OpenShell sandbox ID. Its presence marks a SPACE
/// sandbox as created by this driver.
pub const SANDBOX_ID_KEY: &str = "openshell.sandbox_id";
/// Metadata key holding the OpenShell sandbox name.
pub const SANDBOX_NAME_KEY: &str = "openshell.sandbox_name";
/// Metadata key holding the OpenShell workspace.
pub const WORKSPACE_KEY: &str = "openshell.workspace";
/// Metadata key holding the user the sandbox was created for.
pub const OWNER_KEY: &str = "openshell.owner";
/// Metadata key holding the SPACE template the sandbox was requested from.
pub const TEMPLATE_KEY: &str = "openshell.template";

/// Longest accepted OpenShell sandbox ID. Keeps the ID inside one SPACE
/// metadata value and inside an idempotency key.
const MAX_SANDBOX_ID_BYTES: usize = 128;
/// Longest accepted name, workspace or owner; well inside SPACE's limit for
/// one metadata value.
const MAX_TEXT_BYTES: usize = 256;

/// A binding field that cannot be stored or was stored malformed. Messages
/// name the field and never echo its value.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum BindingError {
    #[error(
        "sandbox id must be 1 to {MAX_SANDBOX_ID_BYTES} printable ASCII characters without spaces"
    )]
    InvalidSandboxId,
    #[error("sandbox owner must be 1 to {MAX_TEXT_BYTES} bytes without control characters")]
    InvalidOwner,
    #[error("sandbox {field} must be at most {MAX_TEXT_BYTES} bytes without control characters")]
    InvalidText { field: &'static str },
    #[error("SPACE sandbox metadata has no string value for {key}")]
    MissingMetadata { key: &'static str },
    #[error("SPACE sandbox metadata {TEMPLATE_KEY} is not a SPACE template reference")]
    InvalidTemplateMetadata,
}

/// The ID the OpenShell Gateway assigned to a sandbox.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct OpenShellSandboxId(String);

impl OpenShellSandboxId {
    pub fn parse(raw: &str) -> Result<Self, BindingError> {
        if raw.is_empty()
            || raw.len() > MAX_SANDBOX_ID_BYTES
            || !raw.bytes().all(|byte| byte.is_ascii_graphic())
        {
            return Err(BindingError::InvalidSandboxId);
        }
        Ok(Self(raw.to_owned()))
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for OpenShellSandboxId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.0, f)
    }
}

impl fmt::Display for OpenShellSandboxId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// The user a sandbox was created for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SandboxOwner(String);

impl SandboxOwner {
    pub fn parse(raw: &str) -> Result<Self, BindingError> {
        let owner = raw.trim();
        if owner.is_empty() {
            return Err(BindingError::InvalidOwner);
        }
        bounded_text(owner)
            .map(Self)
            .ok_or(BindingError::InvalidOwner)
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

fn bounded_text(raw: &str) -> Option<String> {
    (raw.len() <= MAX_TEXT_BYTES && !raw.contains(char::is_control)).then(|| raw.to_owned())
}

/// What OpenShell asked for under one sandbox ID, recorded on the SPACE
/// sandbox. Two requests for the same ID are the same request only when their
/// bindings are equal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Binding {
    pub sandbox_id: OpenShellSandboxId,
    /// OpenShell sandbox name; unique within a workspace on the Gateway.
    pub name: String,
    pub workspace: String,
    pub owner: SandboxOwner,
    /// The SPACE template the sandbox is created from.
    pub template: TemplateReference,
}

impl Binding {
    pub fn new(
        sandbox_id: OpenShellSandboxId,
        name: &str,
        workspace: &str,
        owner: SandboxOwner,
        template: TemplateReference,
    ) -> Result<Self, BindingError> {
        Ok(Self {
            sandbox_id,
            name: bounded_text(name).ok_or(BindingError::InvalidText { field: "name" })?,
            workspace: bounded_text(workspace)
                .ok_or(BindingError::InvalidText { field: "workspace" })?,
            owner,
            template,
        })
    }

    /// The metadata a SPACE sandbox carries for this binding.
    #[must_use]
    pub fn to_metadata(&self) -> PublicSandboxMetadata {
        [
            (SANDBOX_ID_KEY, self.sandbox_id.as_str().to_owned()),
            (SANDBOX_NAME_KEY, self.name.clone()),
            (WORKSPACE_KEY, self.workspace.clone()),
            (OWNER_KEY, self.owner.as_str().to_owned()),
            (TEMPLATE_KEY, self.template.to_string()),
        ]
        .into_iter()
        .map(|(key, value)| (key.to_owned(), PublicSandboxMetadataValue::String(value)))
        .collect()
    }

    /// Reads the binding a SPACE sandbox carries. `Ok(None)` means the sandbox
    /// was not created by this driver.
    pub fn from_metadata(metadata: &PublicSandboxMetadata) -> Result<Option<Self>, BindingError> {
        if !metadata.contains_key(SANDBOX_ID_KEY) {
            return Ok(None);
        }
        let text = |key: &'static str| match metadata.get(key) {
            Some(PublicSandboxMetadataValue::String(value)) => Ok(value.as_str()),
            _ => Err(BindingError::MissingMetadata { key }),
        };
        Self::new(
            OpenShellSandboxId::parse(text(SANDBOX_ID_KEY)?)?,
            text(SANDBOX_NAME_KEY)?,
            text(WORKSPACE_KEY)?,
            SandboxOwner::parse(text(OWNER_KEY)?)?,
            text(TEMPLATE_KEY)?
                .parse()
                .map_err(|_| BindingError::InvalidTemplateMetadata)?,
        )
        .map(Some)
    }
}

/// A SPACE sandbox together with the binding it carries.
#[derive(Clone, Debug, PartialEq)]
pub struct BoundSandbox {
    pub binding: Binding,
    pub sandbox: PublicSandbox,
}

/// Selects the sandboxes this driver created out of a SPACE sandbox listing.
///
/// Sandboxes without the binding metadata belong to other callers and are
/// skipped. Each OpenShell sandbox ID resolves to one SPACE sandbox: if
/// several claim the same ID the oldest wins, so the answer does not change
/// between listings, and the others are reported and left alone.
#[must_use]
pub fn bound_sandboxes(listing: Vec<PublicSandbox>) -> Vec<BoundSandbox> {
    let mut chosen: HashMap<OpenShellSandboxId, BoundSandbox> = HashMap::new();
    for sandbox in listing {
        let binding = match Binding::from_metadata(&sandbox.metadata) {
            Ok(Some(binding)) => binding,
            Ok(None) => continue,
            Err(error) => {
                tracing::warn!(
                    space_sandbox_id = %sandbox.id,
                    %error,
                    "ignoring SPACE sandbox with malformed OpenShell binding metadata"
                );
                continue;
            }
        };
        let candidate = BoundSandbox { binding, sandbox };
        let age = |bound: &BoundSandbox| (bound.sandbox.created_at, bound.sandbox.id);
        match chosen.remove(&candidate.binding.sandbox_id) {
            None => {
                chosen.insert(candidate.binding.sandbox_id.clone(), candidate);
            }
            Some(existing) => {
                let (kept, ignored) = if age(&existing) <= age(&candidate) {
                    (existing, candidate)
                } else {
                    (candidate, existing)
                };
                tracing::warn!(
                    openshell_sandbox_id = %kept.binding.sandbox_id,
                    space_sandbox_id = %kept.sandbox.id,
                    ignored_space_sandbox_id = %ignored.sandbox.id,
                    "several SPACE sandboxes claim one OpenShell sandbox; using the oldest"
                );
                chosen.insert(kept.binding.sandbox_id.clone(), kept);
            }
        }
    }
    let mut bound: Vec<_> = chosen.into_values().collect();
    bound.sort_by_key(|bound| (bound.sandbox.created_at, bound.sandbox.id));
    bound
}

/// One indexed pairing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IndexedBinding {
    pub binding: Binding,
    pub space_id: PublicSandboxId,
}

/// In-memory lookup between OpenShell sandbox IDs and SPACE sandbox IDs.
///
/// Both directions always describe the same set of pairings.
#[derive(Debug, Default)]
pub struct BindingIndex {
    by_openshell: HashMap<OpenShellSandboxId, IndexedBinding>,
    by_space: HashMap<PublicSandboxId, OpenShellSandboxId>,
}

impl BindingIndex {
    /// Builds the index for a set of bound sandboxes with distinct OpenShell
    /// IDs, as [`bound_sandboxes`] returns.
    #[must_use]
    pub fn from_bound(bound: &[BoundSandbox]) -> Self {
        let mut index = Self::default();
        for bound in bound {
            index.insert(bound.binding.clone(), bound.sandbox.id);
        }
        index
    }

    /// Records a pairing, replacing any earlier pairing of either ID.
    pub fn insert(&mut self, binding: Binding, space_id: PublicSandboxId) {
        self.remove(&binding.sandbox_id);
        if let Some(previous) = self.by_space.remove(&space_id) {
            self.by_openshell.remove(&previous);
        }
        self.by_space.insert(space_id, binding.sandbox_id.clone());
        self.by_openshell.insert(
            binding.sandbox_id.clone(),
            IndexedBinding { binding, space_id },
        );
    }

    pub fn remove(&mut self, sandbox_id: &OpenShellSandboxId) -> Option<IndexedBinding> {
        let removed = self.by_openshell.remove(sandbox_id)?;
        self.by_space.remove(&removed.space_id);
        Some(removed)
    }

    /// The SPACE sandbox bound to an OpenShell sandbox.
    #[must_use]
    pub fn by_openshell_id(&self, sandbox_id: &OpenShellSandboxId) -> Option<&IndexedBinding> {
        self.by_openshell.get(sandbox_id)
    }

    /// The OpenShell sandbox a SPACE sandbox is bound to.
    #[must_use]
    pub fn by_space_id(&self, space_id: PublicSandboxId) -> Option<&IndexedBinding> {
        self.by_openshell.get(self.by_space.get(&space_id)?)
    }
}

#[cfg(test)]
mod tests;
