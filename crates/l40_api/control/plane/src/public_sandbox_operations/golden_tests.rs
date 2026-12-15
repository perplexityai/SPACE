//! Golden fixtures for the create, lifecycle and update operation payloads.
//!
//! Each file under `fixtures/` holds payloads the admin and native routes
//! write into the `jsonb` column `public_operations.payload_json`; the
//! executor of another release reads them during a deploy or rollback.
//! Payloads compare as JSON values, because `jsonb` keeps no key order. A
//! mismatch means the stored format changed: do not regenerate the file.
//! Keep the old fixture decoding, and add the new form beside it with a
//! mixed-version plan.

use pplx_space_public_api::{CreateSandboxRequest, PublicSandboxMetadataValue, SandboxResources};
use pplx_space_test_env::TestResult;
use uuid::Uuid;

use super::*;

const SANDBOX: PublicSandboxId =
    PublicSandboxId::from_uuid(Uuid::from_u128(0x0193_0000_0000_7000_8000_0000_0000_0021));

/// Decodes each element of `fixture` the way the executor reads a payload,
/// hands it to `check` beside the expected value, and requires the decoded
/// payload to re-encode with `serde_json::to_value`, as the routes' `into_json`
/// does, to the fixture's JSON value.
fn assert_payload_fixture<T>(
    name: &str,
    fixture: &str,
    expected: &[(&str, T)],
    check: impl Fn(&str, &T, &T),
) -> TestResult
where
    T: Serialize + serde::de::DeserializeOwned,
{
    let stored: Vec<serde_json::Value> = serde_json::from_str(fixture)?;
    assert_eq!(stored.len(), expected.len(), "{name}: case count");
    for (value, (case, want)) in stored.into_iter().zip(expected) {
        let payload: T = serde_json::from_value(value.clone())?;
        check(&format!("{name}: {case}"), &payload, want);
        assert_eq!(
            serde_json::to_value(&payload)?,
            value,
            "{name}: {case}: re-encoded value"
        );
    }
    Ok(())
}

fn assert_same_create(
    case: &str,
    got: &CreateSandboxOperationPayload,
    want: &CreateSandboxOperationPayload,
) {
    let CreateSandboxOperationPayload {
        sandbox_id,
        request,
        metric_client_id,
        node_pool,
        federated_create,
        pool_claim,
        requested_by_user_id,
        size,
    } = got;
    assert_eq!(sandbox_id, &want.sandbox_id, "{case}: sandbox_id");
    assert_eq!(request, &want.request, "{case}: request");
    assert_eq!(
        metric_client_id, &want.metric_client_id,
        "{case}: metric_client_id"
    );
    assert_eq!(node_pool, &want.node_pool, "{case}: node_pool");
    assert_eq!(
        federated_create, &want.federated_create,
        "{case}: federated_create"
    );
    assert_eq!(pool_claim, &want.pool_claim, "{case}: pool_claim");
    assert_eq!(
        requested_by_user_id, &want.requested_by_user_id,
        "{case}: requested_by_user_id"
    );
    assert_eq!(size, &want.size, "{case}: size");
}

fn create_request() -> TestResult<CreateSandboxRequest> {
    Ok(CreateSandboxRequest {
        template: "seed:latest".parse()?,
        runtime: None,
        name: None,
        env: Default::default(),
        metadata: Default::default(),
        resources: None,
        size: None,
        network_policy: None,
        auto_lifecycle: None,
        idle_timeout: None,
        idle_action: None,
    })
}

fn federated_create() -> TestResult<crate::fork_operations::ForkFederatedCreateContext> {
    let owner = pplx_space_federated_identity_resolver::FederatedOwner {
        issuer: pplx_space_accounts::UpstreamIssuer::parse("example-issuer")?,
        org_id: pplx_space_accounts::UpstreamOrgId::parse("upstream-org")?,
        subject_id: pplx_space_accounts::UpstreamSubjectId::parse("upstream-user")?,
    };
    let grant = pplx_space_federated_identity_resolver::FederatedServiceGrant::from_unix_expiry(
        b"opaque-grant".to_vec(),
        1_797_120_000,
    )?
    .with_issued_at_unix(1_796_515_200)?;
    let mut context =
        crate::fork_operations::ForkFederatedCreateContext::from_request(&owner, &grant);
    // A native create stores its full selection here.
    context.egress_profiles = Some(
        crate::egress_profiles::EgressProfiles::from_config(
            r#"{"sensor":{"default":true,"allow":[{"domain":"sensor.example.test"}]}}"#,
        )?
        .select(None, true)?,
    );
    Ok(context)
}

#[test]
fn create_payload_fixture_decodes_and_re_encodes() -> TestResult {
    let minimal = CreateSandboxOperationPayload {
        sandbox_id: SANDBOX,
        request: create_request()?,
        metric_client_id: None,
        node_pool: None,
        federated_create: None,
        pool_claim: None,
        requested_by_user_id: None,
        size: None,
    };
    // The admin route pins placement and records who asked; it sets nothing
    // the native route sets.
    let admin = CreateSandboxOperationPayload {
        node_pool: Some(NodePoolName::parse("isolated")?),
        requested_by_user_id: Some(UserId::from_uuid(Uuid::from_u128(
            0x0193_0000_0000_7000_8000_0000_0000_0024,
        ))),
        ..minimal.clone()
    };
    // The native route never pins placement or records a requester.
    let native_federated = CreateSandboxOperationPayload {
        metric_client_id: Some("example-client".to_string()),
        federated_create: Some(federated_create()?),
        pool_claim: Some(CreateSandboxPoolClaim {
            claim_id: Uuid::from_u128(0x0193_0000_0000_7000_8000_0000_0000_0022),
            pool_slot_id: Uuid::from_u128(0x0193_0000_0000_7000_8000_0000_0000_0023),
        }),
        ..minimal.clone()
    };
    // A create that named a catalog size records the shape it stands for in
    // `request.resources`, and the name beside it for the create events.
    let native_sized = CreateSandboxOperationPayload {
        request: CreateSandboxRequest {
            resources: Some(SandboxResources {
                vcpu: Some(2),
                memory_mib: Some(2048),
                disk_mib: None,
            }),
            ..create_request()?
        },
        size: Some(crate::models::SandboxSizeTag {
            template: "tier-b".to_owned(),
            alias: Some("B".to_owned()),
        }),
        ..minimal.clone()
    };
    assert_payload_fixture(
        "create-sandbox.json",
        include_str!("fixtures/create-sandbox.json"),
        &[
            ("minimal", minimal),
            ("admin with node pool and requester", admin),
            (
                "native federated with client attribution and pool claim",
                native_federated,
            ),
            ("native named size", native_sized),
        ],
        assert_same_create,
    )
}

/// The cases that pin `action`'s persisted label: the payloads the routes
/// write for it, each with the rollback body and wake activity it carries.
/// Every action is one a binary writes: the native `:action` route queues
/// each except delete, which has its own route, and the admin
/// `:force-<action>` route queues all of them. The `match` names every
/// variant, so a new action fails to compile here until it has a case, and the
/// test then fails until `fixtures/sandbox-lifecycle.json` has its payload.
fn lifecycle_cases(
    action: SandboxLifecycleAction,
) -> Vec<(
    &'static str,
    Option<RollbackSandboxRequest>,
    Option<ImplicitWakeActivity>,
)> {
    let plain = |case| vec![(case, None, None)];
    match action {
        SandboxLifecycleAction::Start => plain("start"),
        SandboxLifecycleAction::Stop => plain("stop"),
        SandboxLifecycleAction::Pause => plain("pause"),
        SandboxLifecycleAction::Resume => plain("resume"),
        SandboxLifecycleAction::Suspend => plain("suspend"),
        SandboxLifecycleAction::Restore => plain("restore"),
        SandboxLifecycleAction::Wake => vec![
            ("wake", None, None),
            (
                "implicit wake for a command",
                None,
                Some(ImplicitWakeActivity::Command),
            ),
            (
                "implicit wake for access",
                None,
                Some(ImplicitWakeActivity::Access),
            ),
        ],
        SandboxLifecycleAction::Kill => plain("kill"),
        SandboxLifecycleAction::Checkpoint => plain("checkpoint"),
        SandboxLifecycleAction::EnableSnapshots => plain("enable_snapshots"),
        SandboxLifecycleAction::DisableSnapshots => plain("disable_snapshots"),
        SandboxLifecycleAction::Rollback => vec![(
            "rollback",
            Some(RollbackSandboxRequest {
                snapshot_name: "before-upgrade".to_string(),
                auto_restart: true,
            }),
            None,
        )],
        SandboxLifecycleAction::Delete => plain("delete"),
    }
}

#[test]
fn lifecycle_payload_fixture_decodes_and_re_encodes() -> TestResult {
    let mut cases: Vec<(&str, SandboxLifecycleOperationPayload)> = SandboxLifecycleAction::ALL
        .iter()
        .flat_map(|&action| {
            lifecycle_cases(action)
                .into_iter()
                .map(move |(case, rollback, wake_activity)| {
                    (
                        case,
                        SandboxLifecycleOperationPayload {
                            sandbox_id: SANDBOX,
                            action,
                            rollback,
                            wake_activity,
                            delete_if_idle: None,
                        },
                    )
                })
        })
        .collect();
    cases.push((
        "delete if idle",
        SandboxLifecycleOperationPayload {
            sandbox_id: SANDBOX,
            action: SandboxLifecycleAction::Delete,
            rollback: None,
            wake_activity: None,
            delete_if_idle: Some(DeleteIfIdle {
                idle_since: time::OffsetDateTime::from_unix_timestamp(1_767_323_045)?,
            }),
        },
    ));
    assert_payload_fixture(
        "sandbox-lifecycle.json",
        include_str!("fixtures/sandbox-lifecycle.json"),
        &cases,
        |case, got, want| {
            let SandboxLifecycleOperationPayload {
                sandbox_id,
                action,
                rollback,
                wake_activity,
                delete_if_idle,
            } = got;
            assert_eq!(sandbox_id, &want.sandbox_id, "{case}: sandbox_id");
            assert_eq!(action, &want.action, "{case}: action");
            assert_eq!(rollback, &want.rollback, "{case}: rollback");
            assert_eq!(wake_activity, &want.wake_activity, "{case}: wake_activity");
            assert_eq!(
                delete_if_idle, &want.delete_if_idle,
                "{case}: delete_if_idle"
            );
        },
    )
}

#[test]
fn update_payload_fixture_decodes_and_re_encodes() -> TestResult {
    let update = |request| UpdateSandboxOperationPayload {
        sandbox_id: SANDBOX,
        request,
    };
    assert_payload_fixture(
        "update-sandbox.json",
        include_str!("fixtures/update-sandbox.json"),
        &[
            (
                "metadata and resources",
                update(PublicUpdateSandboxRequest {
                    metadata: Some(
                        [
                            (
                                "owner".to_string(),
                                PublicSandboxMetadataValue::String("team-a".to_string()),
                            ),
                            (
                                "replicas".to_string(),
                                PublicSandboxMetadataValue::Number(2),
                            ),
                        ]
                        .into(),
                    ),
                    resources: Some(SandboxResources {
                        vcpu: Some(4),
                        memory_mib: Some(4096),
                        disk_mib: None,
                    }),
                    network_policy: None,
                    auto_lifecycle: None,
                }),
            ),
            (
                "network policy inherits the template default",
                update(PublicUpdateSandboxRequest {
                    metadata: None,
                    resources: None,
                    network_policy: Some(PublicSandboxNetworkPolicyPatch::InheritTemplateDefault),
                    auto_lifecycle: None,
                }),
            ),
        ],
        |case, got, want| {
            let UpdateSandboxOperationPayload {
                sandbox_id,
                request,
            } = got;
            assert_eq!(sandbox_id, &want.sandbox_id, "{case}: sandbox_id");
            assert_eq!(request, &want.request, "{case}: request");
        },
    )
}
