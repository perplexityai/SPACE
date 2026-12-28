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
fn qualified_build_compiles_network_defaults_and_rejects_incomplete_evidence() {
    use serde_json::json;

    let identity = ResolvedWorkloadIdentity {
        uid: 1000,
        gid: 100,
        ..Default::default()
    };
    let mut request = spec();
    let policy = request.policy.as_mut().unwrap();
    policy
        .network_policies
        .insert("service".into(), Default::default());
    policy.filesystem = Some(FilesystemPolicy {
        read_only: vec!["/bin".into()],
        include_workdir: true,
        ..Default::default()
    });
    for runtime in ["firecracker", "cloud-hypervisor"] {
        let variant = json!({"runtime":runtime,"name":"seed","artifact_digest":format!("sha256:{}", "0".repeat(64))});
        let expected = serde_json::from_value(variant.clone()).unwrap();
        // Debian with merged /usr and no /app. Component IDs are local to one walk.
        let manifest = json!({"version":1,"variant":variant,"roots":[
            ["/app",null],
            ["/bin",{"path":"/usr/bin","kind":"directory","component":5}],
            ["/dev/null",{"path":"/dev/null","kind":"device","component":0}],
            ["/dev/urandom",{"path":"/dev/urandom","kind":"device","component":1}],
            ["/etc",{"path":"/etc","kind":"directory","component":2}],
            ["/lib",{"path":"/usr/lib","kind":"directory","component":5}],
            ["/proc",{"path":"/proc","kind":"directory","component":null}],
            ["/tmp",{"path":"/tmp","kind":"directory","component":4}],
            ["/usr",{"path":"/usr","kind":"directory","component":5}],
            ["/var/log",{"path":"/var/log","kind":"directory","component":8}],
            ["/work",{"path":"/work","kind":"directory","component":9}]
        ]});
        let load = |data: &serde_json::Value| {
            QualifiedInventory::load(&expected, &serde_json::to_vec(data).unwrap())
        };
        let inventory = load(&manifest).unwrap();
        assert_eq!(inventory.variant(), &expected);
        let compile = |view: &QualifiedInventory| {
            compile_with_rpc_fallback(&request, &identity, "/work", view)
        };
        let compiled = compile(&inventory).unwrap();
        assert_eq!(
            compiled.admission_path("/bin/tool").unwrap(),
            "/usr/bin/tool"
        );
        let native = compiled.sandbox_confinement().unwrap();
        assert_eq!(native.read_write, ["/dev/null", "/tmp", "/work"]);
        assert_eq!(native.minimum_level, ConfinementLevel::RpcOnly);
        assert!(!native.read_only.iter().any(|p| p == "/app"));
        for (pointer, value) in [
            ("/version", json!(2)),
            ("/variant/name", json!("other")),
            (
                "/variant/runtime",
                json!(if runtime == "firecracker" {
                    "cloud-hypervisor"
                } else {
                    "firecracker"
                }),
            ),
            (
                "/variant/artifact_digest",
                json!(format!("sha256:{}", "1".repeat(64))),
            ),
            ("/roots/0/0", json!("/usr")),
            ("/roots/0/0", json!("/usr/bin")),
            ("/roots/1/1/path", json!("/../bin")),
        ] {
            let mut bad = manifest.clone();
            *bad.pointer_mut(pointer).unwrap() = value;
            assert!(load(&bad).is_err(), "{pointer}");
        }
        for (pointer, value) in [
            ("/roots/0/0", json!("/other")),
            ("/roots/1/1/component", json!(4)),
            ("/roots/1/1/component", json!(null)),
            ("/roots/10/1", json!(null)),
        ] {
            let mut bad = manifest.clone();
            *bad.pointer_mut(pointer).unwrap() = value;
            assert_eq!(
                compile(&load(&bad).unwrap()).unwrap_err().code(),
                Code::FailedPrecondition
            );
        }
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
fn rpc_fallback_is_explicit_and_never_weakens_a_hard_requirement() {
    let identity = ResolvedWorkloadIdentity {
        uid: 1000,
        gid: 100,
        ..Default::default()
    };
    let mut request = spec();
    let compatibility =
        |spec: &DriverSandboxSpec| compile_with_rpc_fallback(spec, &identity, "/work", &Inventory);
    for mode in [
        None,
        Some(""),
        Some("best_effort"),
        Some("hard_requirement"),
        Some("unknown"),
    ] {
        request.policy.as_mut().unwrap().landlock = mode.map(|mode| LandlockPolicy {
            compatibility: mode.into(),
        });
        if mode == Some("unknown") {
            assert_eq!(
                compatibility(&request).unwrap_err().code(),
                Code::InvalidArgument
            );
            continue;
        }
        let mut strict = compile(&request).unwrap().sandbox_confinement().unwrap();
        assert_eq!(strict.minimum_level, ConfinementLevel::ProcessTree);
        if mode != Some("hard_requirement") {
            strict.minimum_level = ConfinementLevel::RpcOnly;
        }
        let compiled = compatibility(&request).unwrap();
        assert_eq!(compiled.sandbox_confinement().unwrap(), strict);
        assert_eq!(
            compiled.profile.allow_rpc_only,
            mode != Some("hard_requirement")
        );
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
