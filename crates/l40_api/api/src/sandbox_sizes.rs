//! Named sandbox sizes a create can ask for instead of raw resources.
//!
//! The catalog is operator policy read from the JSON flag
//! [`SPACE_API_SANDBOX_SIZES_FLAG`]: an object mapping each size name to the
//! shape it stands for, for example
//! `{"m": {"vcpu": 4, "memory_mib": 16384}}`. A create naming a size is
//! resolved here, at the API edge, into the same `vcpu`, `memory_mib` and
//! `disk_mib` a caller could have sent, so nothing past admission knows a size
//! was named.
//!
//! An unresolved flag, or a value that is not an object, is an empty catalog,
//! which turns the feature off: every create naming a size is refused. One
//! entry that is malformed or outside the bounds raw resources are checked
//! against ([`validate_resources`]) is left out and logged; the other entries
//! still resolve.
//!
//! The flag is evaluated on a constant subject with the process's cluster id
//! as the `cluster_id` attribute, the convention the admission limiters'
//! cluster-wide flags use, so a targeting rule can offer sizes on one cluster
//! of a shared flag environment while the others fall through to its default.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Arc, LazyLock, Mutex, PoisonError};

use pplx_space_cluster_id::{ClusterId, process_cluster_id};
use pplx_space_feature_flags::{Attributes, FeatureFlagClient, SPACE_API_SANDBOX_SIZES_FLAG};
use pplx_space_public_api::SandboxResources;
use pplx_space_public_api::limits::validate_resources;

/// The constant cluster subject the size catalog is evaluated on.
const SANDBOX_SIZES_FLAG_SUBJECT: &str = "space-cluster";

/// The attribute that carries the process's cluster id.
const CLUSTER_ID_ATTRIBUTE: &str = "cluster_id";

/// The shape one size name resolves to.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct SandboxSize {
    vcpu: u32,
    memory_mib: u32,
    #[serde(default)]
    disk_mib: Option<u32>,
}

impl SandboxSize {
    fn resources(self) -> SandboxResources {
        SandboxResources {
            vcpu: Some(self.vcpu),
            memory_mib: Some(self.memory_mib),
            disk_mib: self.disk_mib,
        }
    }
}

/// The sizes a create can name, keyed by name.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct SandboxSizeCatalog {
    sizes: BTreeMap<String, SandboxSize>,
}

/// Why a named size did not resolve. The display names neither the rejected
/// value nor its field; callers prefix the field as their surface spells it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum SandboxSizeError {
    /// The catalog is empty, so this deployment offers no named sizes.
    Disabled,
    /// The name is not in a non-empty catalog.
    Unknown { known: Vec<String> },
}

impl fmt::Display for SandboxSizeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Disabled => formatter.write_str("named sandbox sizes are not enabled"),
            Self::Unknown { known } => write!(
                formatter,
                "is not a known sandbox size; known sizes: {}",
                known.join(", ")
            ),
        }
    }
}

/// A flag value and the catalog parsed from it.
type ParsedFlag = (serde_json::Value, Arc<SandboxSizeCatalog>);

/// The last flag value parsed, so a sized create parses, and logs a bad entry,
/// once per distinct flag value rather than once per request.
static LAST_PARSED: LazyLock<Mutex<Option<ParsedFlag>>> = LazyLock::new(Default::default);

impl SandboxSizeCatalog {
    /// The catalog the flag currently resolves to for this process's
    /// cluster, empty when it resolves nothing.
    pub(crate) fn from_flags(feature_flags: &FeatureFlagClient) -> Arc<Self> {
        Self::from_flags_for_cluster(feature_flags, process_cluster_id())
    }

    /// The catalog the flag resolves to for `cluster_id`; a process with no
    /// cluster id sends no attribute.
    fn from_flags_for_cluster(
        feature_flags: &FeatureFlagClient,
        cluster_id: Option<&ClusterId>,
    ) -> Arc<Self> {
        let attributes = cluster_id
            .map(|cluster_id| {
                Attributes::from([(
                    CLUSTER_ID_ATTRIBUTE.to_owned(),
                    cluster_id.as_str().to_owned().into(),
                )])
            })
            .unwrap_or_default();
        let Some(value) = feature_flags.json_value(
            SPACE_API_SANDBOX_SIZES_FLAG,
            SANDBOX_SIZES_FLAG_SUBJECT,
            attributes,
        ) else {
            return Arc::default();
        };
        let mut last = LAST_PARSED.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((parsed, catalog)) = last.as_ref()
            && *parsed == value
        {
            return Arc::clone(catalog);
        }
        let catalog = Arc::new(Self::from_value(&value));
        *last = Some((value, Arc::clone(&catalog)));
        catalog
    }

    /// Parse a flag value. An entry is either an object or, as flagd serves a
    /// nested object, that object's JSON text.
    fn from_value(value: &serde_json::Value) -> Self {
        let flag = SPACE_API_SANDBOX_SIZES_FLAG.key();
        let Some(entries) = value.as_object() else {
            tracing::warn!(
                flag,
                "sandbox size catalog is not a JSON object; no named sizes are offered"
            );
            return Self::default();
        };
        let sizes = entries
            .iter()
            .filter_map(|(name, entry)| match parse_entry(entry) {
                Ok(size) => Some((name.clone(), size)),
                Err(error) => {
                    tracing::warn!(
                        flag,
                        size = %name,
                        %error,
                        "ignoring invalid sandbox size catalog entry"
                    );
                    None
                }
            })
            .collect();
        Self { sizes }
    }

    /// The raw resources `name` stands for.
    pub(crate) fn resolve(&self, name: &str) -> Result<SandboxResources, SandboxSizeError> {
        if self.sizes.is_empty() {
            return Err(SandboxSizeError::Disabled);
        }
        self.sizes
            .get(name)
            .map(|size| size.resources())
            .ok_or_else(|| SandboxSizeError::Unknown {
                known: self.sizes.keys().cloned().collect(),
            })
    }
}

fn parse_entry(entry: &serde_json::Value) -> Result<SandboxSize, String> {
    let size = match entry {
        serde_json::Value::String(text) => serde_json::from_str::<SandboxSize>(text),
        entry => serde_json::from_value::<SandboxSize>(entry.clone()),
    }
    .map_err(|error| error.to_string())?;
    validate_resources(&size.resources()).map_err(|error| error.to_string())?;
    Ok(size)
}

#[cfg(test)]
mod tests;
