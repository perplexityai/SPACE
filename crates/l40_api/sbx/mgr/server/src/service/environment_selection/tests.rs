use super::*;
use crate::node_manager_transport::fake::FakeNodeManager;
use crate::service::SandboxManagerServiceOptions;
use pplx_space_cpu_arch::Arch;
use pplx_space_node_mgr_client::proto::ResolveExecutionEnvironmentResponse;
use pplx_space_node_runtime_core::catalog::CompiledEnvironment;

#[tokio::test]
async fn only_missing_acknowledgement_retains_the_exact_source_during_rollout() {
    if !crate::service::tests::enter_route_test_process(&[
        ("EPPO_SDK_KEY", None),
        ("SPACE_FLAGD_ENABLED", None),
    ]) {
        return;
    }
    let catalog = CompiledEnvironment::for_architecture(Arch::X86_64).unwrap();
    let source = catalog[0].definition().execution_requirements().unwrap();
    let candidate = catalog
        .iter()
        .find(|entry| {
            entry.release().release.version.as_str() == "1.17.0"
                && entry
                    .kernel()
                    .is_some_and(|kernel| kernel.version.as_str() == "6.1.155")
        })
        .unwrap();
    for (intent, acknowledgement, exact_allowed, expected) in [
        (
            ExecutionEnvironmentSelection::ColdBoot,
            0,
            true,
            Some("1.15.1"),
        ),
        (ExecutionEnvironmentSelection::ColdBoot, 0, false, None),
        (
            ExecutionEnvironmentSelection::Restore,
            0,
            false,
            Some("1.15.1"),
        ),
        (
            ExecutionEnvironmentSelection::ColdBoot,
            ExecutionEnvironmentSelection::ColdBoot as i32,
            true,
            Some("1.17.0"),
        ),
        (ExecutionEnvironmentSelection::ColdBoot, 99, true, None),
    ] {
        let response = ResolveExecutionEnvironmentResponse {
            accepted_selection: acknowledgement,
            definition: Some(candidate.definition().into()),
            execution: Some((&candidate.definition().execution_requirements().unwrap()).into()),
        };
        let exact_definition = catalog[0].definition().clone();
        let exact_source = source.clone();
        let node = FakeNodeManager::default()
            .unary(
                "ResolveExecutionEnvironment",
                move |request: ResolveExecutionEnvironmentRequest| {
                    if let Some(compatible) = request.compatible {
                        assert!(request.reference.is_none());
                        assert!(matches!(
                            (intent, compatible),
                            (
                                ExecutionEnvironmentSelection::ColdBoot,
                                Compatible::ColdBootSource(_)
                            ) | (
                                ExecutionEnvironmentSelection::Restore,
                                Compatible::RestoreSource(_)
                            )
                        ));
                        return Ok(response.clone());
                    }
                    assert_eq!(intent, ExecutionEnvironmentSelection::ColdBoot);
                    assert_eq!(
                        request.reference,
                        Some(exact_definition.reference().to_string())
                    );
                    if !exact_allowed {
                        return Err(Status::failed_precondition("exact source unavailable"));
                    }
                    Ok(ResolveExecutionEnvironmentResponse {
                        accepted_selection: 0,
                        definition: Some((&exact_definition).into()),
                        execution: Some((&exact_source).into()),
                    })
                },
            )
            .serve();
        let service = SandboxManagerService::new_with_options(
            crate::db::test_conn(),
            SandboxManagerServiceOptions {
                node_manager: node.connector(),
                ..SandboxManagerServiceOptions::for_test()
            },
        );
        let result = service.select_compatible_execution(&source, intent).await;
        if let Some(expected) = expected {
            assert_eq!(result.unwrap().runtime().version.as_str(), expected);
        } else {
            result.unwrap_err();
        }
        service.shutdown_token.cancel();
        service.task_tracker.close();
        tokio::time::timeout(
            std::time::Duration::from_secs(30),
            service.task_tracker.wait(),
        )
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn exact_execution_sends_boot_component_and_fails_closed_when_ignored() {
    use pplx_space_content_digest::Digest;
    use std::time::Duration;
    let env_vars = [("EPPO_SDK_KEY", None), ("SPACE_FLAGD_ENABLED", None)];
    if !crate::service::tests::enter_route_test_process(&env_vars) {
        return;
    }
    let cat = CompiledEnvironment::for_architecture(Arch::X86_64).unwrap();
    let is_e1 = |e: &&CompiledEnvironment| e.name() == "fc-1.17.0-linux-6.1.155";
    let e1 = cat.iter().find(is_e1).unwrap().definition();
    let stock_e1 = e1.execution_requirements().unwrap();
    let mut boot = stock_e1.components()[0].clone();
    let c_ver = Some("6.1.155-custom".parse().unwrap());
    (boot.digest, boot.version) = (Some(Digest::sha256([0x5a; 32])), c_ver);
    let custom_e1 = e1.execution_requirements_with_boot_component(&boot);
    let custom_e1 = custom_e1.unwrap();
    for (ret, ok) in [(custom_e1.clone(), true), (stock_e1, false)] {
        let (def, b) = (e1.clone(), boot.clone());
        let handle = move |req: ResolveExecutionEnvironmentRequest| {
            let want = (Some(def.reference().to_string()), Some((&b).into()));
            assert_eq!((req.reference, req.boot_component), want);
            let mut r = ResolveExecutionEnvironmentResponse::default();
            (r.definition, r.execution) = (Some((&def).into()), Some((&ret).into()));
            Ok(r)
        };
        let nm = FakeNodeManager::default();
        let node = nm.unary("ResolveExecutionEnvironment", handle).serve();
        let mut opts = SandboxManagerServiceOptions::for_test();
        opts.node_manager = node.connector();
        let svc = SandboxManagerService::new_with_options(crate::db::test_conn(), opts);
        let res = svc.admit_exact_execution(&custom_e1).await;
        if ok {
            res.unwrap();
        } else {
            let e = res.unwrap_err();
            let fp = tonic::Code::FailedPrecondition;
            assert!(e.code() == fp && e.message().contains("boot component"));
        }
        svc.shutdown_token.cancel();
        svc.task_tracker.close();
        let wait = svc.task_tracker.wait();
        tokio::time::timeout(Duration::from_secs(30), wait)
            .await
            .unwrap();
    }
}

#[test]
fn cold_boot_execution_for_selected_accepts_componentless_legacy_e0_base_on_e1() {
    let catalog = CompiledEnvironment::for_architecture(Arch::X86_64).unwrap();
    let e1 = catalog
        .iter()
        .find(|entry| entry.name() == "fc-1.17.0-linux-6.1.155")
        .unwrap()
        .definition();
    let e2 = catalog
        .iter()
        .find(|entry| entry.name() == "fc-1.17.0-linux-6.18.44")
        .unwrap()
        .definition();
    let legacy =
        pplx_space_execution_spec::ExecutionMetadata::initial_firecracker(Arch::X86_64, vec![]);
    let resolved = cold_boot_execution_for_selected(e1, &legacy).unwrap();
    assert_eq!(resolved, e1.execution_requirements().unwrap());
    assert_eq!(
        cold_boot_execution_for_selected(e2, &legacy)
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
}
