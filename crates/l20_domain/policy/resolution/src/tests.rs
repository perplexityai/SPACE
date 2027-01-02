use super::*;
use pplx_space_guest_config::{GuestConfigSource, SshAccess};
use time::Duration;

const TOOL: &str = if cfg!(windows) {
    r"C:\bin\tool"
} else {
    "/bin/tool"
};

#[derive(Default)]
struct Fixture {
    paths: PathPolicy,
    network: NetworkPolicyV1,
    selected: SelectedEgressProfiles,
}

impl Fixture {
    fn inputs(&self) -> PolicyInputs<'_> {
        PolicyInputs {
            revision: Revision {
                sandbox: "sandbox",
                generation: 2,
                service_generation: "service",
            },
            platform_sudo: PrivilegeElevation::Disabled,
            platform_paths: &self.paths,
            platform_network: &self.network,
            organization: Organization {
                sudo: PrivilegeElevation::Enabled,
                ssh: SshAccessPolicy::enabled(false),
                paths: &self.paths,
                network: &self.network,
            },
            template: Layer::default(),
            sandbox: Layer::default(),
            selected_profiles: &self.selected,
        }
    }
}

fn enabled() -> GuestConfigV1 {
    GuestConfigV1 {
        access: Some(GuestAccessConfigV1 {
            privilege_elevation: Some(PrivilegeElevation::Enabled),
            ssh: Some(SshAccessConfigV1::from(SshAccessPolicy::enabled(true))),
            ..Default::default()
        }),
        ..Default::default()
    }
}

#[test]
fn inherited_defaults_reach_each_decision_until_replaced() {
    let mut fixture = Fixture {
        network: NetworkPolicyV1::allow_all(),
        ..Default::default()
    };
    fixture
        .paths
        .add(Action::Execute, Target::Exact, TOOL, Decision::Allow)
        .unwrap();
    let guest = enabled();
    let deny = NetworkPolicyV1::deny_all();
    let empty = PathPolicy::default();
    let peer = "192.0.2.1:443".parse().unwrap();
    for replace in [false, true] {
        let mut inputs = fixture.inputs();
        inputs.template.guest = Some(&guest);
        inputs.template.network = Some(&deny);
        inputs.template.paths = Some(&empty);
        if replace {
            inputs.sandbox.paths = Some(&fixture.paths);
            inputs.sandbox.network = Some(&fixture.network);
        }
        let policy = inputs.resolve(None).unwrap();
        let access = policy.guest_at(OffsetDateTime::UNIX_EPOCH).access;
        assert_eq!(
            access.privilege_elevation.source,
            GuestConfigSource::Template
        );
        assert_eq!(
            policy.path(Action::Execute, TOOL, None) == Decision::Allow,
            replace
        );
        assert_eq!(policy.network().authorize_tcp(peer).is_ok(), replace);
    }
}

#[test]
fn cached_revision_rechecks_both_deadlines_without_falling_back() {
    let fixture = Fixture::default();
    let template = enabled();
    let mut sandbox = enabled();
    let end = OffsetDateTime::UNIX_EPOCH;
    let access = sandbox.access.as_mut().unwrap();
    access.privilege_elevation_expires_at = Some(end);
    access.ssh_expires_at = Some(end + Duration::SECOND);
    let mut inputs = fixture.inputs();
    inputs.template.guest = Some(&template);
    inputs.sandbox.guest = Some(&sandbox);
    let policy = inputs.resolve(None).unwrap();
    let before = policy.guest_at(end - Duration::SECOND).access;
    assert_eq!(
        before.privilege_elevation.value,
        PrivilegeElevation::Enabled
    );
    assert_eq!(before.ssh.source, GuestConfigSource::OrgCeiling);
    assert_eq!(before.ssh.value, SshAccessPolicy::enabled(false));
    let at = policy.guest_at(end).access;
    assert_eq!(at.privilege_elevation.value, PrivilegeElevation::Disabled);
    assert_eq!(at.ssh.value.state, SshAccess::Enabled);
    assert_eq!(
        policy
            .guest_at(end + Duration::SECOND)
            .access
            .ssh
            .value
            .state,
        SshAccess::Disabled
    );
}

#[test]
fn replacements_cannot_escape_independent_limits() {
    let mut fixture = Fixture::default();
    fixture
        .paths
        .add(Action::Read, Target::Exact, TOOL, Decision::Allow)
        .unwrap();
    fixture
        .paths
        .add(Action::Write, Target::Exact, TOOL, Decision::AskUser)
        .unwrap();
    let mut grants = PathPolicy::default();
    for action in [Action::Read, Action::Write, Action::Execute] {
        grants
            .add(action, Target::Exact, TOOL, Decision::Allow)
            .unwrap();
    }
    let empty = PathPolicy::default();
    let allow = NetworkPolicyV1::allow_all();
    let sandbox = enabled();
    let mut inputs = fixture.inputs();
    inputs.platform_paths = &grants;
    inputs.platform_network = &allow;
    inputs.organization.sudo = PrivilegeElevation::Disabled;
    inputs.organization.ssh = SshAccessPolicy::disabled();
    inputs.template.paths = Some(&empty);
    inputs.sandbox = Layer {
        guest: Some(&sandbox),
        paths: Some(&grants),
        network: Some(&allow),
    };
    let policy = inputs.resolve(None).unwrap();
    let guest = policy.guest_at(OffsetDateTime::UNIX_EPOCH).access;
    assert_eq!(
        guest.privilege_elevation.value,
        PrivilegeElevation::Disabled
    );
    assert_eq!(guest.ssh.value.state, SshAccess::Disabled);
    assert_eq!(policy.path(Action::Read, TOOL, None), Decision::Allow);
    assert_eq!(
        policy.path(Action::Read, TOOL, Some(&empty)),
        Decision::Deny
    );
    assert_eq!(policy.path(Action::Write, TOOL, None), Decision::AskUser);
    assert_eq!(policy.path(Action::Execute, TOOL, None), Decision::Deny);
    assert!(
        policy
            .network()
            .authorize_tcp("192.0.2.1:443".parse().unwrap())
            .is_err()
    );
    let mut inputs = fixture.inputs();
    inputs.sandbox.paths = Some(&empty);
    assert_eq!(
        inputs.resolve(None).unwrap().path(Action::Read, TOOL, None),
        Decision::Deny
    );
}

#[test]
fn require_installed_confinement_and_never_grant_the_maximum() {
    let mut fixture = Fixture::default();
    fixture
        .paths
        .add(Action::Execute, Target::Exact, TOOL, Decision::Allow)
        .unwrap();
    let mut sandbox = enabled();
    let profile = SandboxConfinement {
        minimum_level: ConfinementLevel::ProcessTree,
        ..Default::default()
    };
    sandbox.confinement = Some(profile.clone());
    sandbox.maximum_confinement = Some(SandboxConfinement {
        execute: vec!["/bin/tool".into()],
        ..profile
    });
    let observed = ObservedConfinement {
        generation: 2,
        service_generation: "service".into(),
        level: ConfinementLevel::ProcessTree,
    };
    let ordinary = sandbox.confinement.as_ref().unwrap();
    let install = |profile| {
        InstalledConfinement::from_applied("sandbox", &observed, profile, |_| Some(Target::Exact))
    };
    let inputs = || {
        let mut inputs = fixture.inputs();
        inputs.sandbox.guest = Some(&sandbox);
        inputs
    };
    assert!(matches!(
        inputs().resolve(None),
        Err(ResolveError::Confinement)
    ));
    assert!(
        InstalledConfinement::from_applied(
            "sandbox",
            &ObservedConfinement {
                level: ConfinementLevel::RpcOnly,
                ..observed.clone()
            },
            ordinary,
            |_| None
        )
        .is_err()
    );
    assert!(matches!(
        install(sandbox.maximum_confinement.as_ref().unwrap())
            .and_then(|bound| inputs().resolve(Some(bound))),
        Err(ResolveError::Confinement)
    ));
    let revision = inputs().revision;
    for changed in [
        Revision {
            sandbox: "other",
            ..revision
        },
        Revision {
            generation: 3,
            ..revision
        },
        Revision {
            service_generation: "restart",
            ..revision
        },
    ] {
        let mut next = inputs();
        next.revision = changed;
        assert!(matches!(
            next.resolve(Some(install(ordinary).unwrap())),
            Err(ResolveError::Confinement)
        ));
    }
    let policy = inputs().resolve(Some(install(ordinary).unwrap())).unwrap();
    assert_eq!(policy.revision(), revision);
    let access = policy.guest_at(OffsetDateTime::UNIX_EPOCH).access;
    assert_eq!(
        access.privilege_elevation.value,
        PrivilegeElevation::Disabled
    );
    assert_eq!(access.ssh.value.state, SshAccess::Disabled);
    assert_eq!(policy.path(Action::Execute, TOOL, None), Decision::Deny);
    let mut inputs = fixture.inputs();
    inputs.template.guest = Some(&sandbox);
    assert!(matches!(
        inputs.resolve(None),
        Err(ResolveError::InvalidTemplate)
    ));
}

#[cfg(unix)]
#[test]
fn bound_objects_supply_shape_but_not_rights() {
    let observed = ObservedConfinement {
        generation: 2,
        service_generation: "service".into(),
        level: ConfinementLevel::ProcessTree,
    };
    let profile = SandboxConfinement {
        read_only: vec!["/data".into()],
        read_write: vec!["/work/out".into()],
        execute: vec![TOOL.into()],
        ..Default::default()
    };
    let install = |target| {
        InstalledConfinement::from_applied("sandbox", &observed, &profile, |path| {
            if path == Path::new(TOOL) {
                target
            } else {
                Some(Target::Tree)
            }
        })
    };
    assert!(install(None).is_err());
    assert!(install(Some(Target::Tree)).is_err());
    let paths = install(Some(Target::Exact)).unwrap().paths;
    assert_eq!(paths.evaluate(Action::Read, "/data/file"), Decision::Allow);
    assert_eq!(paths.evaluate(Action::Write, "/data/file"), Decision::Deny);
    assert_eq!(
        paths.evaluate(Action::Write, "/work/out/file"),
        Decision::Allow
    );
    assert_eq!(paths.evaluate(Action::Execute, TOOL), Decision::Allow);
    assert_eq!(
        paths.evaluate(Action::Execute, "/work/out/file"),
        Decision::Deny
    );
    assert_eq!(
        paths.evaluate(Action::CheckDirectory, "/work"),
        Decision::Allow
    );
    assert_eq!(
        paths.evaluate(Action::CheckDirectory, "/work/other"),
        Decision::Deny
    );
    assert_eq!(paths.evaluate(Action::Write, "/work"), Decision::Deny);
    let rpc = ObservedConfinement {
        level: ConfinementLevel::RpcOnly,
        ..observed
    };
    let paths =
        InstalledConfinement::from_applied("sandbox", &rpc, &profile, |_| Some(Target::Exact))
            .unwrap()
            .paths;
    assert_eq!(
        paths.evaluate(Action::CheckDirectory, "/work"),
        Decision::Deny
    );
}

#[test]
fn unreadable_projection_is_not_absence() {
    let fixture = Fixture::default();
    let mut guest = GuestConfigV1::default();
    guest
        .extra
        .insert(GuestConfigV1::UNREADABLE_CONFINEMENT.into(), true.into());
    let mut inputs = fixture.inputs();
    inputs.sandbox.guest = Some(&guest);
    assert!(matches!(
        inputs.resolve(None),
        Err(ResolveError::Confinement)
    ));
    let mut inputs = fixture.inputs();
    inputs.template.guest = Some(&guest);
    assert!(matches!(
        inputs.resolve(None),
        Err(ResolveError::InvalidTemplate)
    ));
}
