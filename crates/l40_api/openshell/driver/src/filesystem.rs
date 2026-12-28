//! Translate the effective startup policy, not user YAML or live network updates.
//! Translation alone is not evidence that the guest has installed the profile.

use std::collections::BTreeMap;

use pplx_space_guest_config::{SandboxConfinement, registry::ConfinementLevel};
use pplx_space_openshell_protocol::openshell::compute::v1::{
    DriverSandboxSpec, ResolvedWorkloadIdentity,
};
use pplx_space_spaced_guest_protocol::proto::operations::ConfinementProfile;
use tonic::Status;

mod inventory;
pub use inventory::QualifiedInventory;

/// Canonical, symlink-free path in the pinned guest filesystem, never the host.
pub enum GuestPath {
    File(String),
    Directory(String),
    Device(String),
}

/// One trusted, pinned view of the guest namespace through installation.
pub trait GuestInventory {
    /// Reject links through mutable directories. Only absence is `None`.
    fn resolve(&self, path: &str) -> Result<Option<GuestPath>, Status>;

    /// Return true only if the grants cannot reach a common object, including
    /// through bind mounts and hard links. Distinct root names or inodes are
    /// insufficient: nested mounts can alias only part of a tree.
    fn disjoint(&self, writable: &str, read_only: &str) -> Result<bool, Status>;
}

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
enum Access {
    ReadOnly,
    ReadWrite,
}

/// Install the profile and retain its guest-name bindings for the same lifetime.
#[derive(Debug)]
pub struct CompiledFilesystem {
    pub profile: ConfinementProfile,
    bindings: BTreeMap<String, String>,
}

impl CompiledFilesystem {
    /// Native create input. Retain this compiler result for admission_path.
    pub fn sandbox_confinement(&self) -> Result<SandboxConfinement, Status> {
        let profile = SandboxConfinement {
            read_only: self.profile.read_only.clone(),
            read_write: self.profile.read_write.clone(),
            execute: self.profile.execute.clone(),
            execute_roots: self.profile.execute_roots.clone(),
            minimum_level: if self.profile.allow_rpc_only {
                ConfinementLevel::RpcOnly
            } else {
                ConfinementLevel::ProcessTree
            },
        };
        if !profile.is_valid() {
            return Err(Status::invalid_argument(
                "invalid native confinement profile",
            ));
        }
        Ok(profile)
    }

    /// Translate an absolute program or file path before sending it to spaced.
    /// This does not authorize access. Never rewrite command arguments or follow
    /// new links: admission and Landlock still check the translated request.
    pub fn admission_path(&self, path: &str) -> Result<String, Status> {
        validate_path(path, Access::ReadOnly)?;
        let Some((suffix, target)) = self
            .bindings
            .iter()
            .filter_map(|(name, target)| suffix(name, path).map(|rest| (rest, target)))
            .min_by_key(|(rest, _)| rest.len())
        else {
            return Ok(path.into());
        };
        let translated = if suffix.is_empty() || suffix == "/" {
            target.clone()
        } else {
            format!("{}{suffix}", target.trim_end_matches('/'))
        };
        validate_path(&translated, Access::ReadOnly)?;
        Ok(translated)
    }
}

// Guest paths use Linux separators, including when the driver runs elsewhere.
fn suffix<'a>(root: &str, path: &'a str) -> Option<&'a str> {
    path.strip_prefix(root.trim_end_matches('/'))
        .filter(|rest| rest.is_empty() || rest.starts_with('/'))
}

/// Compile the v0.1.13 structured policy for a guest bound to the resolved
/// sandbox account. Keep the inventory stable through installation.
///
/// The caller must still enforce network policy independently and verify the
/// guest's Landlock acknowledgement before dispatching the first workload.
pub fn compile_filesystem(
    spec: &DriverSandboxSpec,
    identity: &ResolvedWorkloadIdentity,
    workdir: &str,
    inventory: &impl GuestInventory,
) -> Result<CompiledFilesystem, Status> {
    compile(spec, identity, workdir, inventory, false)
}

/// Explicit SPACE compatibility mode, weaker than upstream best_effort.
/// Without Landlock only direct process and file requests are checked.
/// A hard requirement cannot opt out of kernel enforcement.
pub fn compile_with_rpc_fallback(
    spec: &DriverSandboxSpec,
    identity: &ResolvedWorkloadIdentity,
    workdir: &str,
    inventory: &impl GuestInventory,
) -> Result<CompiledFilesystem, Status> {
    compile(spec, identity, workdir, inventory, true)
}

fn compile(
    spec: &DriverSandboxSpec,
    identity: &ResolvedWorkloadIdentity,
    workdir: &str,
    inventory: &impl GuestInventory,
    allow_rpc_fallback: bool,
) -> Result<CompiledFilesystem, Status> {
    let policy = spec
        .policy
        .as_ref()
        .ok_or_else(|| Status::invalid_argument("missing effective policy"))?;
    if policy.version != 1 || policy.cedar_policy.is_some() {
        return Err(Status::unimplemented("expected a structured v1 policy"));
    }
    let allow_rpc_only = match policy.landlock.as_ref().map(|p| p.compatibility.as_str()) {
        None | Some("" | "best_effort") => allow_rpc_fallback,
        Some("hard_requirement") => false,
        Some(_) => return Err(Status::invalid_argument("unknown Landlock mode")),
    };
    let matches_id =
        |selector: &str, id: u32| matches!(selector, "" | "sandbox") || selector == id.to_string();
    if [identity.uid, identity.gid]
        .into_iter()
        .chain(identity.supplementary_gids.iter().copied())
        .any(|id| id == 0 || id == u32::MAX)
        || policy.process.as_ref().is_some_and(|p| {
            !matches_id(&p.run_as_user, identity.uid) || !matches_id(&p.run_as_group, identity.gid)
        })
        || spec.workload_identity.as_ref().is_some_and(|p| {
            !matches_id(&p.user, identity.uid) || !matches_id(&p.group, identity.gid)
        })
    {
        return Err(Status::failed_precondition("workload identity mismatch"));
    }

    let fs = policy.filesystem.as_ref();
    let mut required = BTreeMap::new();
    if let Some(fs) = fs {
        if fs.read_only.len() + fs.read_write.len() > 256 {
            return Err(Status::resource_exhausted("too many filesystem paths"));
        }
        for path in &fs.read_only {
            required.insert(path.as_str(), Access::ReadOnly);
        }
        for path in &fs.read_write {
            required.insert(path.as_str(), Access::ReadWrite);
        }
    }
    let include_workdir = fs.is_none_or(|fs| fs.include_workdir);
    if include_workdir {
        required.insert(workdir, Access::ReadWrite);
    }
    // OpenShell v0.1.13 default-policy.mdx: baseline paths only fill
    // missing entries, never upgrade a caller's explicit read-only path.
    let mut paths = required.clone();
    if !policy.network_policies.is_empty() {
        for path in [
            "/usr",
            "/lib",
            "/etc",
            "/app",
            "/var/log",
            "/proc",
            "/dev/urandom",
        ] {
            paths.entry(path).or_insert(Access::ReadOnly);
        }
        for path in ["/tmp", "/dev/null"] {
            paths.entry(path).or_insert(Access::ReadWrite);
        }
    }

    let mut resolved = BTreeMap::new();
    let mut bindings = BTreeMap::new();
    for (path, access) in paths {
        validate_path(path, access)?;
        let Some(target) = inventory.resolve(path)? else {
            if !required.contains_key(path) {
                continue;
            }
            return Err(Status::failed_precondition("required guest path absent"));
        };
        if include_workdir && path == workdir && !matches!(target, GuestPath::Directory(_)) {
            return Err(Status::failed_precondition("expected a working directory"));
        }
        let (canonical, executable) = match target {
            GuestPath::File(name) | GuestPath::Directory(name) => (name, true),
            GuestPath::Device(name) => (name, false),
        };
        validate_path(&canonical, access)?;
        bindings.insert(path.to_owned(), canonical.clone());
        // Different spellings can identify one guest object. Explicit grants
        // outrank defaults; among explicit grants, writes remain additive.
        let priority = (required.contains_key(path), access);
        let (current, can_execute) = resolved.entry(canonical).or_insert((priority, executable));
        if *can_execute != executable {
            return Err(Status::failed_precondition("inconsistent guest path type"));
        }
        *current = (*current).max(priority);
    }
    // Additive grants cannot carve a read-only exception out of a writable
    // ancestor, or keep a subtree read-only after adding a writable child.
    for (default, _) in resolved
        .iter()
        .filter(|(_, (p, _))| *p == (false, Access::ReadWrite))
    {
        for (path, (priority, _)) in &resolved {
            if *priority == (true, Access::ReadOnly)
                && (suffix(default, path).is_some()
                    || suffix(path, default).is_some()
                    || !inventory.disjoint(default, path)?)
            {
                return Err(Status::failed_precondition(
                    "writable baseline not isolated from read-only grant",
                ));
            }
        }
    }
    let mut profile = ConfinementProfile {
        allow_rpc_only,
        ..Default::default()
    };
    for (canonical, ((_, access), executable)) in resolved {
        if executable {
            profile.execute_roots.push(canonical.clone());
        }
        match access {
            Access::ReadWrite => profile.read_write.push(canonical),
            Access::ReadOnly => profile.read_only.push(canonical),
        }
    }
    if profile.read_only.is_empty() && profile.read_write.is_empty() {
        // No upstream filesystem restriction is not a deny-all SPACE profile.
        return Err(Status::failed_precondition(
            "no effective filesystem grants",
        ));
    }
    profile.validate()?;
    Ok(CompiledFilesystem { profile, bindings })
}

fn validate_path(path: &str, access: Access) -> Result<(), Status> {
    if !path.starts_with('/')
        || path.len() > 4096
        || path.contains('\0')
        || (path != "/"
            && path
                .split('/')
                .skip(1)
                .any(|part| matches!(part, "" | "." | "..")))
        || (matches!(access, Access::ReadWrite) && path == "/")
    {
        return Err(Status::invalid_argument("invalid guest policy path"));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
