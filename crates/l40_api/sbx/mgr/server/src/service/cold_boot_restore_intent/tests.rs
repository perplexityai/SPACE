use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_sandbox_model::SandboxActivationAttemptId;
use uuid::Uuid;

use super::{SUSPEND_COLD_BOOT_CHECKPOINT, decode_cold_boot_restore_intent, refuse_unsupported};
use crate::proto::{SpaceApiRouteIdentity, StartRequest};

fn target() -> String {
    format!("sha256:{}", "e".repeat(64))
}

fn route(attempt: Option<String>) -> Option<SpaceApiRouteIdentity> {
    Some(SpaceApiRouteIdentity {
        execution_generation: Some(7),
        activation_attempt_id: attempt,
        ..Default::default()
    })
}

fn cold_boot(target: Option<String>, attempt: Option<String>) -> StartRequest {
    StartRequest {
        sandbox_id: Uuid::now_v7().to_string(),
        checkpoint: Some(SUSPEND_COLD_BOOT_CHECKPOINT.to_string()),
        cold_boot_target_environment: target,
        route_identity: route(attempt),
        ..Default::default()
    }
}

fn invalid_argument(req: &StartRequest) -> String {
    let error = decode_cold_boot_restore_intent(req).expect_err("must be refused");
    assert_eq!(error.code(), tonic::Code::InvalidArgument, "{error}");
    error.message().to_string()
}

#[test]
fn requests_without_a_cold_boot_checkpoint_or_target_carry_no_intent() {
    for checkpoint in [None, Some("suspend"), Some("snapshot")] {
        let req = StartRequest {
            checkpoint: checkpoint.map(str::to_string),
            route_identity: route(Some(Uuid::now_v7().to_string())),
            ..Default::default()
        };
        assert_eq!(
            decode_cold_boot_restore_intent(&req).unwrap(),
            None,
            "{checkpoint:?}"
        );
    }
}

#[test]
fn a_target_on_any_other_checkpoint_is_invalid() {
    for checkpoint in [None, Some("suspend")] {
        let req = StartRequest {
            checkpoint: checkpoint.map(str::to_string),
            cold_boot_target_environment: Some(target()),
            route_identity: route(Some(Uuid::now_v7().to_string())),
            ..Default::default()
        };
        let message = invalid_argument(&req);
        assert!(message.contains("requires checkpoint"), "{message}");
    }
}

#[test]
fn a_cold_boot_checkpoint_without_a_target_is_invalid() {
    let message = invalid_argument(&cold_boot(None, Some(Uuid::now_v7().to_string())));
    assert!(
        message.contains("requires Start.cold_boot_target_environment"),
        "{message}"
    );
}

#[test]
fn an_unparseable_target_is_invalid() {
    for bad in ["", "latest", "sha256:abc"] {
        let message = invalid_argument(&cold_boot(
            Some(bad.to_string()),
            Some(Uuid::now_v7().to_string()),
        ));
        assert!(
            message.contains("invalid Start.cold_boot_target_environment"),
            "{message}"
        );
    }
}

#[test]
fn a_cold_boot_without_the_route_attempt_is_invalid() {
    let message = invalid_argument(&cold_boot(Some(target()), None));
    assert!(
        message.contains("route_identity.activation_attempt_id"),
        "{message}"
    );

    let mut no_route = cold_boot(Some(target()), None);
    no_route.route_identity = None;
    let message = invalid_argument(&no_route);
    assert!(
        message.contains("route_identity.activation_attempt_id"),
        "{message}"
    );
}

#[test]
fn the_operation_attempt_doesnt_stand_in_for_the_route_attempt() {
    let mut req = cold_boot(Some(target()), None);
    req.operation_activation_attempt_id = Some(Uuid::now_v7().to_string());
    let message = invalid_argument(&req);
    assert!(
        message.contains("route_identity.activation_attempt_id"),
        "{message}"
    );
}

#[test]
fn a_well_formed_cold_boot_decodes_the_exact_target_and_route_attempt() {
    let attempt = Uuid::now_v7();
    let intent =
        decode_cold_boot_restore_intent(&cold_boot(Some(target()), Some(attempt.to_string())))
            .unwrap()
            .expect("a cold-boot intent");
    assert_eq!(
        intent.target_environment,
        target().parse::<EnvironmentReference>().unwrap()
    );
    assert_eq!(
        intent.activation_attempt_id,
        attempt
            .to_string()
            .parse::<SandboxActivationAttemptId>()
            .unwrap()
    );

    let refusal = refuse_unsupported(&intent);
    assert_eq!(refusal.code(), tonic::Code::FailedPrecondition, "{refusal}");
    assert!(refusal.message().contains(&target()), "{refusal}");
}
