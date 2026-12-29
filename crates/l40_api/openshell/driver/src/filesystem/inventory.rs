use std::collections::BTreeMap;

use pplx_space_execution_spec::RuntimeKind;
use pplx_space_template_model::ResolvedTemplateVariant;
use serde::Deserialize;
use tonic::Status;

use super::{Access, GuestInventory, GuestPath, validate_path};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    version: u32,
    variant: ResolvedTemplateVariant,
    roots: Vec<(String, Option<Target>)>,
}

#[derive(Clone, Copy, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "lowercase")]
enum Kind {
    File,
    Directory,
    Device,
}

#[derive(Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
struct Target {
    path: String,
    kind: Kind,
    component: Option<u16>,
}

/// A snapshot of the named grants in one qualified Linux template.
/// Share across creates for that exact variant, not across mutable tags.
pub struct QualifiedInventory {
    variant: ResolvedTemplateVariant,
    roots: BTreeMap<String, Option<Target>>,
    components: BTreeMap<String, Option<u16>>,
}

impl QualifiedInventory {
    /// Load operator-owned output of scripts/guest_path_inventory.py once.
    /// The independently resolved variant prevents accidental mix-ups; it
    /// does not authenticate a manifest supplied by a workload.
    pub fn load(expected: &ResolvedTemplateVariant, bytes: &[u8]) -> Result<Self, Status> {
        let invalid = || Status::failed_precondition("invalid guest path inventory");
        if bytes.len() > 8 * 1024 * 1024 {
            return Err(invalid());
        }
        let manifest: Manifest = serde_json::from_slice(bytes).map_err(|_| invalid())?;
        if manifest.version != 1
            || manifest.variant != *expected
            || !matches!(
                expected.runtime(),
                RuntimeKind::Firecracker | RuntimeKind::CloudHypervisor
            )
            || !(1..=512).contains(&manifest.roots.len())
        {
            return Err(invalid());
        }
        let mut roots = BTreeMap::new();
        for (name, target) in manifest.roots {
            validate_path(&name, Access::ReadOnly)?;
            if roots.insert(name, target).is_some() {
                return Err(invalid());
            }
        }
        let mut canonical = BTreeMap::new();
        for target in roots.values().flatten() {
            validate_path(&target.path, Access::ReadOnly)?;
            if roots
                .get(&target.path)
                .is_some_and(|t| t.as_ref() != Some(target))
                || canonical
                    .insert(&target.path, target)
                    .is_some_and(|old| old != target)
            {
                return Err(invalid());
            }
        }
        let components = canonical
            .into_values()
            .map(|t| (t.path.clone(), t.component))
            .collect();
        Ok(Self {
            variant: manifest.variant,
            roots,
            components,
        })
    }

    /// Pin native create to the same runtime and artifact used for compilation.
    pub fn variant(&self) -> &ResolvedTemplateVariant {
        &self.variant
    }
}

impl GuestInventory for QualifiedInventory {
    fn resolve(&self, path: &str) -> Result<Option<GuestPath>, Status> {
        let target = self.roots.get(path).ok_or_else(|| {
            Status::failed_precondition("guest path not covered by qualification")
        })?;
        Ok(target.as_ref().map(|t| match t.kind {
            Kind::File => GuestPath::File(t.path.clone()),
            Kind::Directory => GuestPath::Directory(t.path.clone()),
            Kind::Device => GuestPath::Device(t.path.clone()),
        }))
    }

    fn disjoint(&self, writable: &str, read_only: &str) -> Result<bool, Status> {
        Ok(matches!(
            (self.components.get(writable), self.components.get(read_only)),
            (Some(Some(a)), Some(Some(b))) if a != b
        ))
    }
}
