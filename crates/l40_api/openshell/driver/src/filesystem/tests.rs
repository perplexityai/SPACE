use super::*;
use pplx_space_openshell_protocol::openshell::{
    compute::v1::WorkloadIdentityRequest,
    sandbox::v1::{FilesystemPolicy, LandlockPolicy, SandboxPolicy},
};
use tonic::Code;

fn compile(spec: &DriverSandboxSpec) -> Result<CompiledFilesystem, Status> {
    let identity = ResolvedWorkloadIdentity {
        uid: 1000,
        gid: 100,
        ..Default::default()
    };
    compile_filesystem(spec, &identity, "/work", &Inventory)
}

struct Inventory;

impl GuestInventory for Inventory {
    fn resolve(&self, path: &str) -> Result<Option<GuestPath>, Status> {
        Ok(match path {
            "/bin" => Some(GuestPath::Directory("/usr/bin".into())),
            "/bin/special" => Some(GuestPath::File("/opt/tool".into())),
            "/lib" => Some(GuestPath::Directory("/usr/lib".into())),
            "/scratch" => Some(GuestPath::Directory("/tmp".into())),
            "/dev/null" | "/dev/urandom" => Some(GuestPath::Device(path.into())),
            "/app" => None,
            "/program" => Some(GuestPath::File(path.into())),
            "/unsafe" => return Err(Status::permission_denied("mutable link")),
            _ => Some(GuestPath::Directory(path.into())),
        })
    }

    fn disjoint(&self, writable: &str, read_only: &str) -> Result<bool, Status> {
        match (writable, read_only) {
            ("/tmp", "/mounted-scratch") => Ok(false),
            (_, "/unknown") => Err(Status::failed_precondition("mount inventory incomplete")),
            _ => Ok(true),
        }
    }
}

fn spec() -> DriverSandboxSpec {
    DriverSandboxSpec {
        policy: Some(SandboxPolicy {
            version: 1,
            ..Default::default()
        }),
        ..Default::default()
    }
}

#[test]
fn workdir_defaults_and_execution_are_adapter_decisions() {
    let mut request = spec();
    let profile = compile(&request).unwrap().profile;
    assert_eq!(profile.read_write, ["/work"]);
    assert_eq!(profile.execute_roots, ["/work"]);
    for compatibility in ["best_effort", "hard_requirement"] {
        let policy = request.policy.as_mut().unwrap();
        policy.landlock = Some(LandlockPolicy {
            compatibility: compatibility.into(),
        });
        policy.filesystem = Some(FilesystemPolicy {
            read_only: vec!["/program".into()],
            read_write: vec!["/data".into()],
            include_workdir: false,
        });
        let profile = compile(&request).unwrap().profile;
        assert_eq!(profile.read_only, ["/program"]);
        assert_eq!(profile.read_write, ["/data"]);
        assert_eq!(profile.execute_roots, ["/data", "/program"]);
        assert!(!profile.allow_rpc_only);
    }
}

#[test]
fn network_baseline_uses_guest_inventory_without_upgrading_explicit_paths() {
    let mut request = spec();
    let policy = request.policy.as_mut().unwrap();
    policy
        .network_policies
        .insert("service".into(), Default::default());
    policy.filesystem = Some(FilesystemPolicy {
        read_only: vec!["/scratch".into()],
        include_workdir: true,
        ..Default::default()
    });
    let profile = compile(&request).unwrap().profile;
    assert_eq!(profile.read_write, ["/dev/null", "/work"]);
    assert_eq!(
        profile.read_only,
        [
            "/dev/urandom",
            "/etc",
            "/proc",
            "/tmp",
            "/usr",
            "/usr/lib",
            "/var/log"
        ]
    );
    assert_eq!(
        profile.execute_roots,
        [
            "/etc", "/proc", "/tmp", "/usr", "/usr/lib", "/var/log", "/work"
        ]
    );
    request
        .policy
        .as_mut()
        .unwrap()
        .filesystem
        .as_mut()
        .unwrap()
        .read_write
        .push("/tmp".into());
    let profile = compile(&request).unwrap().profile;
    assert_eq!(profile.read_write, ["/dev/null", "/tmp", "/work"]);
    assert!(!profile.read_only.iter().any(|path| path == "/tmp"));
}

#[test]
fn admission_uses_the_most_specific_trusted_guest_name() {
    let mut request = spec();
    request.policy.as_mut().unwrap().filesystem = Some(FilesystemPolicy {
        read_only: vec!["/bin".into(), "/bin/special".into()],
        ..Default::default()
    });
    let compiled = compile(&request).unwrap();
    assert_eq!(compiled.profile.execute_roots, ["/opt/tool", "/usr/bin"]);
    assert_eq!(
        compiled.admission_path("/bin/tool").unwrap(),
        "/usr/bin/tool"
    );
    assert_eq!(
        compiled.admission_path("/bin/special").unwrap(),
        "/opt/tool"
    );
    assert_eq!(compiled.admission_path("/binary").unwrap(), "/binary");
    assert_eq!(
        compiled.admission_path("/bin/../other").unwrap_err().code(),
        Code::InvalidArgument
    );
}

#[test]
fn writable_defaults_cannot_override_read_only_subtrees() {
    let mut request = spec();
    let policy = request.policy.as_mut().unwrap();
    policy
        .network_policies
        .insert("service".into(), Default::default());
    for path in [
        "/tmp/private",
        "/dev",
        "/mounted-scratch",
        "/unknown",
        "/tmp2",
    ] {
        request.policy.as_mut().unwrap().filesystem = Some(FilesystemPolicy {
            read_only: vec![path.into()],
            ..Default::default()
        });
        if path == "/tmp2" {
            assert!(
                compile(&request)
                    .unwrap()
                    .profile
                    .read_write
                    .contains(&"/tmp".into())
            );
        } else {
            assert_eq!(
                compile(&request).unwrap_err().code(),
                Code::FailedPrecondition
            );
        }
    }
}

#[test]
fn unsupported_or_unsafe_input_never_returns_a_partial_profile() {
    let mut request = spec();
    request.workload_identity = Some(WorkloadIdentityRequest {
        user: "sandbox".into(),
        group: "101".into(),
    });
    assert_eq!(
        compile(&request).unwrap_err().code(),
        Code::FailedPrecondition
    );
    request.workload_identity.as_mut().unwrap().group = "100".into();
    compile(&request).unwrap();
    for (path, code) in [
        ("/", Code::InvalidArgument),
        ("/work/../etc", Code::InvalidArgument),
        ("/unsafe", Code::PermissionDenied),
        ("/app", Code::FailedPrecondition),
    ] {
        request.policy.as_mut().unwrap().filesystem = Some(FilesystemPolicy {
            read_write: vec![path.into()],
            include_workdir: true,
            ..Default::default()
        });
        assert_eq!(compile(&request).unwrap_err().code(), code);
    }
    request.policy.as_mut().unwrap().cedar_policy = Some(Default::default());
    assert_eq!(compile(&request).unwrap_err().code(), Code::Unimplemented);
}
