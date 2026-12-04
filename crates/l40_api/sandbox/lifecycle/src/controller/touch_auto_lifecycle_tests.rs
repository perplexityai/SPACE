use pplx_space_sandbox_model::SandboxId;
use pplx_space_sbx_mgr_client::proto::{AutoLifecycleTouchResult, TouchAutoLifecycleResponse};

use super::updates::{self, AutoLifecycleTouchOutcome};

#[test]
fn deadline_generation_requires_current_authoritative_runtime_identity() {
    use pplx_space_sbx_mgr_client::proto::{SandboxInfo, SandboxLifecycleState, StateResponse};

    let sandbox_id = SandboxId::new();
    let observed = SandboxInfo {
        sandbox_id: sandbox_id.to_string(),
        lifecycle: Some(SandboxLifecycleState::Started as i32),
        execution_generation: Some(7),
        // Historical provenance must never substitute for current identity.
        route_provenance_execution_generation: Some(42),
        ..Default::default()
    };
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Observation {
        Current,
        Missing,
        Foreign,
        Duplicate,
        UnexpectedSibling,
        ContradictoryAbsence,
        Degraded,
        MissingLifecycle,
        InvalidLifecycle,
        NotStarted,
        MissingGeneration,
        ZeroGeneration,
        NegativeGeneration,
    }
    use Observation::*;
    for scenario in [
        Current,
        Missing,
        Foreign,
        Duplicate,
        UnexpectedSibling,
        ContradictoryAbsence,
        Degraded,
        MissingLifecycle,
        InvalidLifecycle,
        NotStarted,
        MissingGeneration,
        ZeroGeneration,
        NegativeGeneration,
    ] {
        let mut response = StateResponse {
            sandboxes: vec![observed.clone()],
            ..Default::default()
        };
        match scenario {
            Current => {}
            Missing => response.sandboxes.clear(),
            Foreign => response.sandboxes[0].sandbox_id = SandboxId::new().to_string(),
            Duplicate => response.sandboxes.push(observed.clone()),
            UnexpectedSibling => response.sandboxes.push(SandboxInfo {
                sandbox_id: SandboxId::new().to_string(),
                ..observed.clone()
            }),
            ContradictoryAbsence => response.missing_ids.push(sandbox_id.to_string()),
            Degraded => response.sandboxes[0].state_degraded = true,
            MissingLifecycle => response.sandboxes[0].lifecycle = None,
            InvalidLifecycle => response.sandboxes[0].lifecycle = Some(i32::MAX),
            NotStarted => {
                response.sandboxes[0].lifecycle = Some(SandboxLifecycleState::Starting as i32)
            }
            MissingGeneration => response.sandboxes[0].execution_generation = None,
            ZeroGeneration => response.sandboxes[0].execution_generation = Some(0),
            NegativeGeneration => response.sandboxes[0].execution_generation = Some(-1),
        }
        let result = updates::observed_access_idle_generation(sandbox_id, response);
        assert_eq!(
            result.ok().map(|generation| generation.get()),
            (scenario == Current).then_some(7),
            "{scenario:?}"
        );
    }
}

#[test]
fn deadline_success_requires_specific_acknowledgement() {
    for (result, successful) in [
        (AutoLifecycleTouchResult::Unspecified as i32, false),
        (AutoLifecycleTouchResult::Applied as i32, true),
        (AutoLifecycleTouchResult::AlreadyCurrent as i32, true),
        (AutoLifecycleTouchResult::NotStarted as i32, false),
        (AutoLifecycleTouchResult::Disabled as i32, false),
        (i32::MAX, false),
    ] {
        for acknowledgement in [None, Some("1"), Some("0"), Some("")] {
            let mut response = tonic::Response::new(TouchAutoLifecycleResponse { result });
            if let Some(value) = acknowledgement {
                response.metadata_mut().insert(
                    pplx_space_sbx_mgr_client::ACCESS_IDLE_UPDATE_ACK_METADATA,
                    tonic::metadata::MetadataValue::from_static(value),
                );
            }
            let outcome = updates::require_access_idle_update_acknowledgement(response);
            assert_eq!(
                outcome.is_ok(),
                acknowledgement == Some("1") && successful,
                "result={result}, acknowledgement={acknowledgement:?}"
            );
        }
    }
}

#[test]
fn touch_response_returns_typed_result() {
    let outcome = updates::touch_auto_lifecycle_response_outcome(Ok(tonic::Response::new(
        TouchAutoLifecycleResponse {
            result: AutoLifecycleTouchResult::AlreadyCurrent as i32,
        },
    )))
    .unwrap();

    assert_eq!(outcome, AutoLifecycleTouchOutcome::AlreadyCurrent);
}

#[test]
fn touch_response_rejects_an_unknown_result() {
    for result in [AutoLifecycleTouchResult::Unspecified as i32, i32::MAX] {
        updates::touch_auto_lifecycle_response_outcome(Ok(tonic::Response::new(
            TouchAutoLifecycleResponse { result },
        )))
        .unwrap_err();
    }
}

#[test]
fn touch_response_classifies_transport_error_separately() {
    let outcome = updates::touch_auto_lifecycle_response_outcome(Err(tonic::Status::unknown(
        "transport error",
    )))
    .unwrap();

    assert_eq!(outcome, AutoLifecycleTouchOutcome::TransportUnavailable);
}

#[test]
fn touch_response_propagates_application_rpc_error() {
    let result = updates::touch_auto_lifecycle_response_outcome(Err(
        tonic::Status::failed_precondition("sandbox is not started"),
    ));

    result.unwrap_err();
}
