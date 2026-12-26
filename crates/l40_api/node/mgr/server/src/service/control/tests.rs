use super::*;

#[test]
fn ingress_dnat_namespace_policy_rejects_root_namespace() {
    let err = validate_ingress_dnat_namespace(
        None,
        "tcp",
        9012,
        crate::slot_pool::ServicePortIngressIsolation::SharedHost,
    )
    .expect_err("root namespace ingress DNAT must be rejected");

    assert!(err.contains("tcp/9012"));
    validate_ingress_dnat_namespace(
        Some("pod-netns"),
        "tcp",
        9012,
        crate::slot_pool::ServicePortIngressIsolation::SharedHost,
    )
    .unwrap();
}

#[test]
fn ingress_dnat_namespace_policy_allows_root_namespace_for_exclusive_host() {
    validate_ingress_dnat_namespace(
        None,
        "tcp",
        9012,
        crate::slot_pool::ServicePortIngressIsolation::ExclusiveHost,
    )
    .unwrap();
}

#[test]
fn missing_pod_netns_maps_to_terminal_failed_precondition() {
    let error = crate::net::DefaultIfaceError::NetnsMissing {
        path: "/run/netns/cni-0123".to_string(),
        source: std::io::Error::from(std::io::ErrorKind::NotFound),
    };
    let status = ingress_iface_error_status(&error);
    assert_eq!(status.code(), tonic::Code::FailedPrecondition);
    assert!(status.message().contains("/run/netns/cni-0123"));
    assert_eq!(ingress_iface_error_reason(&error), "pod_netns_missing");
    // The terminal contract is the metadata marker, not the bare code:
    // node-ctl keys on this so the root-namespace ingress rejection (same
    // code, no marker) stays retryable.
    assert_eq!(
        status
            .metadata()
            .get(pplx_space_rpc_contracts::port_exposure_signals::EXPOSE_TERMINAL_REASON_METADATA_KEY)
            .and_then(|value| value.to_str().ok()),
        Some(pplx_space_rpc_contracts::port_exposure_signals::EXPOSE_TERMINAL_REASON_STALE_POD_NETNS)
    );
}

#[test]
fn root_ns_ingress_rejection_carries_no_terminal_marker() {
    // The root-namespace ingress-safety rejection returns the same
    // FailedPrecondition code but must NOT be tagged terminal.
    let message = validate_ingress_dnat_namespace(
        None,
        "tcp",
        9012,
        crate::slot_pool::ServicePortIngressIsolation::SharedHost,
    )
    .expect_err("root namespace ingress DNAT must be rejected");
    let status = Status::failed_precondition(message);
    assert!(
        status
            .metadata()
            .get(pplx_space_rpc_contracts::port_exposure_signals::EXPOSE_TERMINAL_REASON_METADATA_KEY)
            .is_none()
    );
}

#[test]
fn other_ingress_iface_failures_stay_retryable_internal() {
    let error =
        crate::net::DefaultIfaceError::Other("netlink operation timed out after 5s".to_string());
    let status = ingress_iface_error_status(&error);
    assert_eq!(status.code(), tonic::Code::Internal);
    assert_eq!(
        ingress_iface_error_reason(&error),
        "resolve_ingress_iface_failed"
    );
}

/// UpdateCgroup forwards the sandbox's current execution and the requested
/// limits, with memory clamped to the node's per-sandbox cap. A stale
/// execution is refused before the runtime supervisor sees it.
#[tokio::test]
async fn update_cgroup_forwards_current_execution_with_clamped_memory() {
    use crate::runtime_supervisor_client::tests::{SupervisorScript, scripted_in_process_client};
    use crate::service::tests::service_tests::{
        bind_test_execution, root_request, service_for_unit_tests, stale_test_fence,
    };
    use pplx_space_node_runtime_core::proto as supervisor;

    let forwarded = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let recorder = std::sync::Arc::clone(&forwarded);
    let mut service = service_for_unit_tests().await;
    service.sandbox_cgroup_config = SandboxCgroupConfig {
        vcpu_count: Some(2),
        memory_mib: Some(4096),
        memory_headroom_guest_mib_per_mib: std::num::NonZeroU64::new(256),
        cpu_weight_per_vcpu: std::num::NonZeroU32::new(100),
    };
    service.runtime_supervisor = scripted_in_process_client(SupervisorScript {
        update_cgroup: Some(std::sync::Arc::new(move |request| {
            recorder.lock().unwrap().push(request);
            Ok(supervisor::UpdateCgroupResponse {})
        })),
        ..Default::default()
    });
    let sandbox_id = pplx_space_sandbox_model::SandboxId::new().to_string();
    let fence = bind_test_execution(&service, &sandbox_id);
    let request = |execution_fence| UpdateCgroupRequest {
        sandbox_id: sandbox_id.clone(),
        vcpu_count: Some(1),
        memory_mib: Some(8192),
        pids_max: Some(64),
        execution_fence: Some(execution_fence),
    };

    let stale = service
        .update_cgroup(root_request(request(stale_test_fence())))
        .await
        .unwrap_err();
    assert_eq!(stale.code(), tonic::Code::FailedPrecondition, "{stale}");
    assert!(forwarded.lock().unwrap().is_empty());

    service
        .update_cgroup(root_request(request(fence.clone())))
        .await
        .unwrap();
    assert_eq!(
        *forwarded.lock().unwrap(),
        [supervisor::UpdateCgroupRequest {
            memory_headroom_guest_mib_per_mib: Some(256),
            execution_id: fence.execution_id,
            sandbox_id: sandbox_id.clone(),
            cgroup_limits: Some(supervisor::CgroupLimits {
                vcpu_count: Some(1),
                memory_mib: Some(4096),
                pids_max: Some(64),
                // The update's weight follows its vCPU count.
                cpu_weight: Some(100),
            }),
        }]
    );
}

/// A supervisor refusal keeps its code; the message names the operation.
#[tokio::test]
async fn update_cgroup_reports_a_supervisor_refusal_with_its_code() {
    use crate::service::tests::service_tests::{
        bind_test_execution, root_request, service_for_unit_tests,
    };

    // The unit-test service's own supervisor refuses every RPC.
    let service = service_for_unit_tests().await;
    let sandbox_id = pplx_space_sandbox_model::SandboxId::new().to_string();
    let fence = bind_test_execution(&service, &sandbox_id);

    let error = service
        .update_cgroup(root_request(UpdateCgroupRequest {
            sandbox_id,
            execution_fence: Some(fence),
            ..Default::default()
        }))
        .await
        .unwrap_err();

    assert_eq!(error.code(), tonic::Code::Unimplemented, "{error}");
    assert!(
        error
            .message()
            .starts_with("runtime-supervisor update cgroup failed: "),
        "{error}"
    );
}

/// A memory raise past the configured bound is refused before the runtime
/// supervisor applies it.
#[tokio::test(flavor = "current_thread")]
async fn update_cgroup_refuses_a_memory_raise_past_the_configured_bound() {
    use crate::runtime_supervisor_client::tests::{SupervisorScript, scripted_in_process_client};
    use crate::service::tests::service_tests::{
        bind_test_execution, root_request, service_with_admission_bounds,
    };

    let forwarded = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let recorder = std::sync::Arc::clone(&forwarded);
    let (_root, mut service) = service_with_admission_bounds(2, Some(8448), None).await;
    service.runtime_supervisor = scripted_in_process_client(SupervisorScript {
        update_cgroup: Some(std::sync::Arc::new(move |request| {
            recorder.lock().unwrap().push(request);
            Ok(pplx_space_node_runtime_core::proto::UpdateCgroupResponse {})
        })),
        ..Default::default()
    });
    let sandbox_id = pplx_space_sandbox_model::SandboxId::new();
    let other_id = pplx_space_sandbox_model::SandboxId::new();
    for id in [sandbox_id, other_id] {
        service.allocate_new_lease(id, None, 4224, 2).await.unwrap();
    }
    let fence = bind_test_execution(&service, &sandbox_id.to_string());

    let refusal = service
        .update_cgroup(root_request(UpdateCgroupRequest {
            sandbox_id: sandbox_id.to_string(),
            memory_mib: Some(8448),
            execution_fence: Some(fence),
            ..Default::default()
        }))
        .await
        .unwrap_err();

    assert_eq!(refusal.code(), tonic::Code::ResourceExhausted, "{refusal}");
    assert!(
        refusal
            .message()
            .starts_with(pplx_space_node_mgr_client::MEMORY_ADMISSION_REFUSAL_PREFIX),
        "{refusal}"
    );
    assert!(forwarded.lock().unwrap().is_empty());
}

#[cfg(target_os = "linux")]
mod self_bind {
    use std::path::{Path, PathBuf};
    use std::process::Command;

    const CHILD: &str = "SELF_BIND_TEST_CHILD";

    /// Runs `body` alone in a child with its own user and mount namespace.
    fn in_private_mounts(name: &str, module: &str, body: fn()) {
        let test = format!("{}::{name}", module.split_once("::").unwrap().1);
        if std::env::var_os(CHILD).is_some() {
            body();
            println!("body finished: {test}");
            return;
        }
        let probe = Command::new("unshare")
            .args(["-Urm", "--", "true"])
            .output();
        if !probe.as_ref().is_ok_and(|p| p.status.success()) {
            println!("NOT RUN {test}: no user and mount namespace: {probe:?}");
            panic!("NOT RUN {test}");
        }
        let out = Command::new("unshare")
            .args(["-Urm", "--"])
            .arg(std::env::current_exe().unwrap())
            .args(["--exact", &test, "--nocapture", "--test-threads=1"])
            .env(CHILD, "1")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&out.stdout);
        print!("{stdout}");
        eprint!("{}", String::from_utf8_lossy(&out.stderr));
        assert!(
            out.status.success() && stdout.contains(&format!("body finished: {test}")),
            "{test}: {}",
            out.status
        );
        println!("{test}: ran with real mounts");
    }

    fn run(command: &str, args: &[&Path]) -> bool {
        Command::new(command).args(args).status().unwrap().success()
    }
    fn bind(source: &Path, target: &Path) {
        assert!(
            run("mount", &[Path::new("--bind"), source, target]),
            "mount --bind {target:?}"
        );
    }
    fn umount(target: &Path) {
        assert!(run("umount", &[target]), "umount {target:?}");
    }
    fn mounted(target: &Path) -> bool {
        let info = std::fs::read_to_string("/proc/self/mountinfo").unwrap();
        info.lines()
            .any(|line| line.split(' ').nth(4) == target.to_str())
    }
    fn dir(path: PathBuf) -> PathBuf {
        std::fs::create_dir_all(&path).unwrap();
        path
    }
    fn file(path: PathBuf, held: &str) -> PathBuf {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, held).unwrap();
        path
    }
    /// The names below `top`, sorted, mounts entered.
    fn names(top: &Path) -> Vec<String> {
        let mut out = Vec::new();
        let mut todo = vec![top.to_path_buf()];
        while let Some(at) = todo.pop() {
            let Ok(entries) = std::fs::read_dir(&at) else {
                continue;
            };
            for entry in entries.flatten() {
                out.push(
                    entry
                        .path()
                        .strip_prefix(top)
                        .unwrap()
                        .display()
                        .to_string(),
                );
                if entry.file_type().unwrap().is_dir() {
                    todo.push(entry.path());
                }
            }
        }
        out.sort();
        out
    }
    /// A volume outside the tree, with bytes that must not change.
    fn volume(root: &Path) -> PathBuf {
        let volume = dir(root.join("outside/volume"));
        file(volume.join("below/data"), "bytes of the volume");
        file(volume.join("top"), "more bytes");
        volume
    }
    fn say<T: std::fmt::Debug, E: std::fmt::Display>(what: &str, result: &Result<T, E>) {
        match result {
            Ok(v) => println!("result of {what}: Ok({v:?})"),
            Err(e) => println!("result of {what}: Err({e})"),
        }
    }
    fn temp() -> (tempfile::TempDir, PathBuf) {
        let t = tempfile::tempdir().unwrap();
        let root = t.path().canonicalize().unwrap();
        (t, root)
    }

    #[test]
    fn dispose_a_self_bind_on_the_top_is_kept_whole() {
        in_private_mounts(
            "dispose_a_self_bind_on_the_top_is_kept_whole",
            module_path!(),
            || {
                use std::os::unix::fs::{MetadataExt, PermissionsExt};
                let (_t, root) = temp();
                let id = "018f03b0-1832-7000-8000-000000000001";
                let _volume = volume(&root);
                let (cache, rundir) = (dir(root.join("cache")), dir(root.join("run")));
                let tree = dir(cache.join(id));
                std::fs::set_permissions(&tree, std::fs::Permissions::from_mode(0o700)).unwrap();
                dir(rundir.join(id));
                for i in 0..20 {
                    file(tree.join(format!("f{i}")), "x");
                }
                file(tree.join("sub/g"), "y");
                let m = std::fs::metadata(&tree).unwrap();
                let req = crate::proto::CleanupPreparedCloneRequest {
                    sandbox_id: id.to_string(),
                    prepared_destination: Some(crate::proto::CloneDirectoryIdentity {
                        device: m.dev(),
                        inode: m.ino(),
                    }),
                };
                let call = || super::super::dispose_prepared_clone_resources(&cache, &rundir, &req);

                bind(&tree, &tree);
                let before = names(&tree);
                let result = call();
                say("self bind on the top", &result);
                println!("names left: {} of {}", names(&tree).len(), before.len());
                assert!(mounted(&tree), "still mounted");
                assert_eq!(names(&tree), before, "kept whole");
                assert_eq!(
                    result.expect_err("refused").code(),
                    tonic::Code::FailedPrecondition
                );
                umount(&tree);
                let result = call();
                say("after umount", &result);
                result.unwrap();
                assert!(!tree.exists() && !rundir.join(id).exists());
            },
        );
    }
}
