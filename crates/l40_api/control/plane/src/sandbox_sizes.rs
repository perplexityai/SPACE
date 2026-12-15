//! Named sandbox sizes: a catalog, read from
//! [`SPACE_API_SANDBOX_SIZES_FLAG`], that maps a size name such as `tier-b` to
//! the vCPU, memory and disk a create would otherwise spell out as resources.
//!
//! The catalog is data, not code, so a deployment adds, retires or reshapes a
//! size without a release, and a cluster that offers none (the flag's
//! default) refuses every create that names one. A create that names no size
//! never reads the flag.
//!
//! A size resolves to an ordinary resources block before the create is
//! recorded, so everything downstream (pool matching, placement, the
//! sandbox's stored shape) sees a declared shape and never a name. Only the
//! API's create events carry the name, as a [`SandboxSizeTag`].

use std::collections::BTreeMap;

use pplx_space_feature_flags::{Attributes, FeatureFlagClient, SPACE_API_SANDBOX_SIZES_FLAG};
use pplx_space_public_api::{SandboxResources, limits::validate_resources};
use serde::Deserialize;

use crate::models::SandboxSizeTag;

#[cfg(test)]
mod tests;

/// The subject the catalog flag is evaluated on. The catalog describes a
/// cluster, not a caller, so it is the same constant the cluster-wide
/// limiter flags use.
const SUBJECT: &str = "space-cluster";

const CLUSTER_ID_ATTRIBUTE: &str = "cluster_id";

/// Longest size name echoed back in an error, so a refusal can't be used to
/// reflect an arbitrarily large request field.
const MAX_ECHOED_NAME_BYTES: usize = 64;

/// One size as the flag spells it.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SizeEntry {
    vcpu: u32,
    memory_mib: u32,
    #[serde(default)]
    disk_mib: Option<u32>,
    #[serde(default)]
    aliases: Vec<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SandboxSize {
    /// The canonical name, which the catalog keys the entry by.
    pub name: String,
    /// The first alias the catalog lists, as it spells it, which is the
    /// size's short display name (e.g. `B`).
    pub primary_alias: Option<String>,
    pub resources: SandboxResources,
}

impl SandboxSize {
    /// The tag a create naming this size carries onto its create events.
    pub fn tag(&self) -> SandboxSizeTag {
        SandboxSizeTag {
            template: self.name.clone(),
            alias: self.primary_alias.clone(),
        }
    }
}

/// The sizes a create may name. Lookup is case-insensitive over canonical
/// names and aliases alike.
#[derive(Clone, Debug, Default)]
pub struct SandboxSizeCatalog {
    by_lookup_name: BTreeMap<String, SandboxSize>,
}

#[derive(Debug, Eq, PartialEq, thiserror::Error)]
pub enum SandboxSizeError {
    #[error("size cannot be combined with resources")]
    CombinedWithResources,
    #[error("size {0:?} is not offered")]
    NotOffered(String),
    #[error("size is not offered")]
    NotOfferedLongName,
}

impl SandboxSizeCatalog {
    /// The catalog this cluster offers now. Nothing resolved, or a value that
    /// is not an object, is an empty catalog.
    pub fn from_flags(flags: &FeatureFlagClient) -> Self {
        let attributes = pplx_space_cluster_id::process_cluster_id()
            .map(|cluster_id| {
                Attributes::from([(
                    CLUSTER_ID_ATTRIBUTE.to_owned(),
                    cluster_id.as_str().to_owned().into(),
                )])
            })
            .unwrap_or_default();
        flags
            .json_value(SPACE_API_SANDBOX_SIZES_FLAG, SUBJECT, attributes)
            .map(|value| Self::from_value(&value))
            .unwrap_or_default()
    }

    /// Parses the flag's document. An entry that does not decode, is outside
    /// the raw-resource bounds, or claims a name another entry already holds
    /// is dropped and logged, so one bad entry can't take the rest down.
    pub fn from_value(value: &serde_json::Value) -> Self {
        let mut catalog = Self::default();
        let Some(entries) = value.as_object() else {
            tracing::warn!(
                flag = SPACE_API_SANDBOX_SIZES_FLAG.key(),
                "sandbox size catalog is not a JSON object; offering no sizes"
            );
            return catalog;
        };
        for (name, entry) in entries {
            match catalog.insert(name, entry) {
                Ok(()) => {}
                Err(reason) => tracing::warn!(
                    flag = SPACE_API_SANDBOX_SIZES_FLAG.key(),
                    size = %name,
                    %reason,
                    "ignoring sandbox size catalog entry"
                ),
            }
        }
        catalog
    }

    fn insert(&mut self, name: &str, entry: &serde_json::Value) -> Result<(), String> {
        let entry: SizeEntry = match entry {
            // flagd's in-process resolver serves every nested object as its
            // JSON text; other providers serve the object itself.
            serde_json::Value::String(encoded) => serde_json::from_str(encoded),
            other => SizeEntry::deserialize(other),
        }
        .map_err(|error| error.to_string())?;
        let resources = SandboxResources {
            vcpu: Some(entry.vcpu),
            memory_mib: Some(entry.memory_mib),
            disk_mib: entry.disk_mib,
        };
        validate_resources(&resources).map_err(|error| error.to_string())?;
        let size = SandboxSize {
            name: name.to_owned(),
            primary_alias: entry.aliases.first().cloned(),
            resources,
        };
        let mut lookup_names = Vec::with_capacity(entry.aliases.len() + 1);
        for candidate in std::iter::once(name).chain(entry.aliases.iter().map(String::as_str)) {
            let key = lookup_key(candidate)
                .ok_or_else(|| format!("{candidate:?} is not a valid size name"))?;
            if self.by_lookup_name.contains_key(&key) || lookup_names.contains(&key) {
                return Err(format!("{candidate:?} is already a size name or alias"));
            }
            lookup_names.push(key);
        }
        for key in lookup_names {
            self.by_lookup_name.insert(key, size.clone());
        }
        Ok(())
    }

    pub fn lookup(&self, requested: &str) -> Result<&SandboxSize, SandboxSizeError> {
        lookup_key(requested)
            .and_then(|key| self.by_lookup_name.get(&key))
            .ok_or_else(|| {
                if requested.len() > MAX_ECHOED_NAME_BYTES {
                    SandboxSizeError::NotOfferedLongName
                } else {
                    SandboxSizeError::NotOffered(requested.to_owned())
                }
            })
    }

    /// The entry a create naming `size` gets. A size stands for the whole
    /// shape, so it refuses resources given alongside it rather than merging
    /// the two.
    pub fn resolve(
        &self,
        size: &str,
        resources: Option<&SandboxResources>,
    ) -> Result<&SandboxSize, SandboxSizeError> {
        if resources.is_some() {
            return Err(SandboxSizeError::CombinedWithResources);
        }
        self.lookup(size)
    }
}

/// Size names are short ASCII tokens compared without case.
fn lookup_key(name: &str) -> Option<String> {
    let valid = !name.is_empty()
        && name.len() <= MAX_ECHOED_NAME_BYTES
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'));
    valid.then(|| name.to_ascii_lowercase())
}
