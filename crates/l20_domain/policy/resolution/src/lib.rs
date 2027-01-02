//! Resolve one trusted input revision without a database, daemon or ambient clock.
//! The caller authenticates the subject, obtains all layers and selects authorized
//! profiles. A failed lookup must never be represented as an absent override.
//! Replace the entire snapshot on revision changes and retire old operations.
//! Decisions do not bind filesystem objects, install filters or revoke open handles.

use std::path::Path;

use pplx_space_guest_config::registry::{ConfinementLevel, ObservedConfinement};
use pplx_space_guest_config::{
    EffectiveGuestConfig, GuestAccessConfigV1, GuestConfigV1, PrivilegeElevation,
    SandboxConfinement, SshAccessConfigV1, SshAccessPolicy, resolve_guest_config_at,
};
use pplx_space_net_common::NetworkPolicyV1;
use pplx_space_net_egress_profiles::{BoundedEgress, SelectedEgressProfiles};
use pplx_space_policy_decision::{Action, Decision, PathPolicy, Target};
use time::OffsetDateTime;

/// Required ceilings are never inferred from a template or a missing lookup.
pub struct Organization<'a> {
    pub sudo: PrivilegeElevation,
    pub ssh: SshAccessPolicy,
    pub paths: &'a PathPolicy,
    pub network: &'a NetworkPolicyV1,
}

/// Absent documents inherit. An explicit path or network document replaces
/// the corresponding default, never the independent organization limit.
#[derive(Default)]
pub struct Layer<'a> {
    pub guest: Option<&'a GuestConfigV1>,
    pub paths: Option<&'a PathPolicy>,
    pub network: Option<&'a NetworkPolicyV1>,
}

/// The caller advances the generation on policy changes and replaces
/// the service generation when the enforcing instance changes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Revision<'a> {
    pub sandbox: &'a str,
    pub generation: u64,
    pub service_generation: &'a str,
}

pub struct PolicyInputs<'a> {
    pub revision: Revision<'a>,
    pub platform_sudo: PrivilegeElevation,
    pub platform_paths: &'a PathPolicy,
    pub platform_network: &'a NetworkPolicyV1,
    pub organization: Organization<'a>,
    pub template: Layer<'a>,
    pub sandbox: Layer<'a>,
    pub selected_profiles: &'a SelectedEgressProfiles,
}

/// Construct only from a successful installation. The adapter owns
/// object identity; the profile, not the adapter, supplies the rights.
pub struct InstalledConfinement<'a> {
    revision: Revision<'a>,
    profile: &'a SandboxConfinement,
    paths: PathPolicy,
}

impl<'a> InstalledConfinement<'a> {
    pub fn from_applied(
        sandbox: &'a str,
        observed: &'a ObservedConfinement,
        profile: &'a SandboxConfinement,
        mut bound_target: impl FnMut(&Path) -> Option<Target>,
    ) -> Result<Self, ResolveError> {
        if !profile.is_valid() || !observed.level.satisfies(profile.minimum_level) {
            return Err(ResolveError::Confinement);
        }
        let mut paths = PathPolicy::default();
        for (anchors, actions, exact) in [
            (&profile.read_only, &[Action::Read][..], false),
            (
                &profile.read_write,
                &[Action::Read, Action::Write][..],
                false,
            ),
            (&profile.execute, &[Action::Execute][..], true),
            (&profile.execute_roots, &[Action::Execute][..], false),
        ] {
            for anchor in anchors {
                let path = Path::new(anchor);
                let target = bound_target(path).ok_or(ResolveError::Confinement)?;
                if exact && target == Target::Tree {
                    return Err(ResolveError::Confinement);
                }
                for &action in actions {
                    paths
                        .add(action, target, path, Decision::Allow)
                        .map_err(|_| ResolveError::Confinement)?;
                    // Mirror the guest's parent existence probe, not a directory grant.
                    if action == Action::Write
                        && observed.level == ConfinementLevel::ProcessTree
                        && let Some(parent) = path.parent()
                    {
                        paths
                            .add(
                                Action::CheckDirectory,
                                Target::Exact,
                                parent,
                                Decision::Allow,
                            )
                            .map_err(|_| ResolveError::Confinement)?;
                    }
                }
            }
        }
        Ok(Self {
            revision: Revision {
                sandbox,
                generation: observed.generation,
                service_generation: &observed.service_generation,
            },
            profile,
            paths,
        })
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ResolveError {
    #[error("confinement and temporary access grants are sandbox-only")]
    InvalidTemplate,
    #[error("sandbox confinement is invalid, missing or insufficient")]
    Confinement,
    #[error("missing sandbox, generation or enforcing service identity")]
    InvalidRevision,
}

pub struct EffectivePolicy<'a> {
    revision: Revision<'a>,
    platform_sudo: PrivilegeElevation,
    ceiling: GuestConfigV1,
    template: Option<&'a GuestConfigV1>,
    sandbox: Option<&'a GuestConfigV1>,
    paths: &'a PathPolicy,
    organization: &'a PathPolicy,
    confinement: Option<PathPolicy>,
    network: BoundedEgress<'a>,
}

impl<'a> PolicyInputs<'a> {
    pub fn resolve(
        self,
        installed: Option<InstalledConfinement<'a>>,
    ) -> Result<EffectivePolicy<'a>, ResolveError> {
        if self.revision.sandbox.is_empty()
            || self.revision.generation == 0
            || self.revision.service_generation.is_empty()
        {
            return Err(ResolveError::InvalidRevision);
        }
        if self.template.guest.is_some_and(|g| {
            g.has_confinement()
                || g.unreadable_confinement()
                || g.privilege_elevation_expires_at().is_some()
                || g.ssh_expires_at().is_some()
        }) {
            return Err(ResolveError::InvalidTemplate);
        }
        if self
            .sandbox
            .guest
            .is_some_and(GuestConfigV1::unreadable_confinement)
        {
            return Err(ResolveError::Confinement);
        }
        let requested = self.sandbox.guest.filter(|g| g.has_confinement());
        let confinement = match (requested, installed) {
            (None, None) => None,
            (Some(g), Some(bound))
                if g.valid_confinement()
                    && bound.revision == self.revision
                    && g.confinement.as_ref() == Some(bound.profile) =>
            {
                Some(bound.paths)
            }
            _ => return Err(ResolveError::Confinement),
        };
        let org = self.organization;
        let network = self.selected_profiles.bounded(
            org.network,
            self.sandbox
                .network
                .or(self.template.network)
                .unwrap_or(self.platform_network),
        );
        Ok(EffectivePolicy {
            revision: self.revision,
            platform_sudo: self.platform_sudo,
            ceiling: GuestConfigV1 {
                access: Some(GuestAccessConfigV1 {
                    privilege_elevation: Some(org.sudo),
                    ssh: Some(SshAccessConfigV1::from(org.ssh)),
                    ..Default::default()
                }),
                ..Default::default()
            },
            template: self.template.guest,
            sandbox: self.sandbox.guest,
            paths: self
                .sandbox
                .paths
                .or(self.template.paths)
                .unwrap_or(self.platform_paths),
            organization: org.paths,
            confinement,
            network,
        })
    }
}

impl EffectivePolicy<'_> {
    pub fn revision(&self) -> Revision<'_> {
        self.revision
    }

    /// Evaluate at use time: a cached revision must not extend a temporary grant.
    pub fn guest_at(&self, now: OffsetDateTime) -> EffectiveGuestConfig {
        resolve_guest_config_at(
            self.platform_sudo,
            Some(&self.ceiling),
            self.template,
            self.sandbox,
            now,
        )
    }

    /// An approval requirement is not permission. Bind the checked object
    /// and enforce the same constraints on descendants before execution.
    pub fn path(
        &self,
        action: Action,
        path: impl AsRef<Path>,
        command: Option<&PathPolicy>,
    ) -> Decision {
        self.paths.evaluate_with_limits(
            action,
            path,
            [Some(self.organization), self.confinement.as_ref(), command]
                .into_iter()
                .flatten(),
        )
    }

    pub fn network(&self) -> &BoundedEgress<'_> {
        &self.network
    }
}

#[cfg(test)]
mod tests;
