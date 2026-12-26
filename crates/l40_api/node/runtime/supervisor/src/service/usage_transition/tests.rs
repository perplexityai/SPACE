use pplx_space_sandbox_model::SandboxActivationAttemptId;

use super::*;

/// Reports are fenced: only the bound execution can start a meter, and a
/// completed stop ends it.
#[tokio::test]
async fn reports_follow_the_bound_execution_until_the_stop_completes() {
    let temp = tempfile::tempdir().unwrap();
    let sandbox = SandboxId::new();
    let execution = SandboxActivationAttemptId::new();
    let cgroup = temp.path().join("cgroup").join(sandbox.to_string());
    std::fs::create_dir_all(&cgroup).unwrap();
    std::fs::write(cgroup.join("cgroup.events"), "populated 1\n").unwrap();
    let service = RuntimeSupervisorService {
        execution_store: crate::execution_store::ExecutionStore::at(temp.path().join("executions")),
        usage: crate::usage::UsageMeters::at(
            temp.path().join("cgroup"),
            Arc::new(crate::usage::LogSink),
        ),
        ..Default::default()
    };
    service.execution_store.write(sandbox, execution).unwrap();
    let continuity = uuid::Uuid::now_v7();
    let request = |execution: SandboxActivationAttemptId, transition: UsageTransition| {
        RecordUsageTransitionRequest {
            sandbox_id: sandbox.to_string(),
            execution_id: execution.to_string(),
            transition: transition.into(),
            continuity_id: continuity.to_string(),
            observed_monotonic_ns: usage_report::monotonic_nanos().unwrap(),
            ..Default::default()
        }
    };

    for (request, code) in [
        (
            request(execution, UsageTransition::Unspecified),
            tonic::Code::InvalidArgument,
        ),
        (
            request(
                SandboxActivationAttemptId::new(),
                UsageTransition::VerifiedRunning,
            ),
            tonic::Code::FailedPrecondition,
        ),
        (
            RecordUsageTransitionRequest {
                observed_monotonic_ns: 0,
                ..request(execution, UsageTransition::VerifiedRunning)
            },
            tonic::Code::InvalidArgument,
        ),
        (
            RecordUsageTransitionRequest {
                continuity_id: String::new(),
                ..request(execution, UsageTransition::VerifiedRunning)
            },
            tonic::Code::InvalidArgument,
        ),
    ] {
        let error = service
            .record_usage_transition_owned(request, None)
            .await
            .unwrap_err();
        assert_eq!(error.code(), code);
        assert!(!service.usage.is_metered(sandbox));
    }

    service
        .record_usage_transition_owned(request(execution, UsageTransition::VerifiedRunning), None)
        .await
        .unwrap();
    assert!(service.usage.is_metered(sandbox));

    for cleanup_fails in [true, false] {
        let result = service
            .stop_sandbox_runtime_with(
                StopSandboxRuntimeRequest {
                    sandbox_id: sandbox.to_string(),
                    execution_id: execution.to_string(),
                    ..Default::default()
                },
                None,
                |_| Ok(()),
                |_, _| async move {
                    if cleanup_fails {
                        return Err(Status::unavailable("injected cleanup failure"));
                    }
                    Ok(Response::new(StopSandboxRuntimeResponse::default()))
                },
            )
            .await;
        assert_eq!(result.is_err(), cleanup_fails);
        assert_eq!(service.usage.is_metered(sandbox), cleanup_fails);
    }
}
