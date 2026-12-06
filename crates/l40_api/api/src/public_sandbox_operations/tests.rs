use pplx_space_sql_locator::sql;
use sqlx::PgPool;
use std::{collections::BTreeMap, fmt};
use uuid::Uuid;

use pplx_space_accounts::{
    NodeId, OrgId, UpstreamIssuer, UpstreamOrgId, UpstreamSubjectId, UserId,
};
use pplx_space_db_test_fixtures::{
    insert_suspended_sandbox, insert_uploading_snapshot, pg_test_db,
};
use pplx_space_execution_spec::RuntimeKind;
use pplx_space_public_api::{
    OperationId, OperationState, OperationTargetType, PublicSandboxMetadataValue,
    SandboxResources as PublicSandboxResources,
};
use pplx_space_snapshot_model::SnapshotId;
use pplx_space_template_model::TemplateReference;

use super::*;
use crate::controllers::ControllerError;
use crate::controllers::sandbox::SandboxController;
#[cfg(feature = "kubernetes")]
use crate::models::SandboxNetworkPolicyPatch as ControllerSandboxNetworkPolicyPatch;
use crate::public_operation_driver::PublicOperationExecutionResult;
use crate::public_operations::{ApiProduct, ClaimedPublicOperation, PublicOperationRequeueReason};
#[cfg(feature = "kubernetes")]
use axum::http::StatusCode;
use pplx_space_public_api::{
    OperationKind, PublicErrorCode, PublicSandboxId, SandboxLifecycleAction,
};
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_substrate::fetch_sandbox;
use std::sync::Arc;

use pplx_space_test_env::TestResult;

#[cfg(feature = "kubernetes")]
mod kubernetes;

fn claimed_create_operation_for(
    sandbox_id: SandboxId,
    org_id: OrgId,
    actor_user_id: UserId,
) -> ClaimedPublicOperation {
    let public_sandbox_id = PublicSandboxId::from(sandbox_id);
    ClaimedPublicOperation {
        id: OperationId::new(),
        org_id,
        actor_user_id: Some(actor_user_id),
        api_product: ApiProduct::Native,
        kind: OperationKind::CreateSandbox,
        target_type: None,
        target_id: Some(public_sandbox_id.to_string()),
        payload: CreateSandboxOperationPayload {
            sandbox_id: public_sandbox_id,
            request: public_create_request(),
            node_pool: None,
            federated_create: None,
            pool_claim: None,
            metric_client_id: None,
            requested_by_user_id: None,
        }
        .into_json(),
        attempts: 1,
        claim_generation: 1,
        traceparent: None,
        age_at_first_claim_secs: None,
    }
}

// Direct is a placeholder for the existing-row tests, which never reach the
// substrate, and for the delete tests, whose seeded sandboxes have no runtime for
// it to tear down. The admitted re-execution test differs on Kubernetes; its twin
// in the `kubernetes` submodule pins how.
fn direct_sandbox_controller(pool: &PgPool) -> SandboxController {
    SandboxController::new(crate::controllers::substrate::Substrate::from_direct(
        crate::controllers::substrate::direct::DirectSubstrate::new(pool.clone()),
    ))
}

/// A create executor over `controller`, as production builds one.
fn create_executor(pool: &PgPool, controller: SandboxController) -> CreateSandboxOperationExecutor {
    CreateSandboxOperationExecutor::new(pool.clone(), Arc::new(controller))
}

#[cfg(feature = "kubernetes")]
#[rstest::rstest]
#[case::unconfigured(false, false, false)]
#[case::configured(true, false, false)]
// Legacy federated payload: no saved selection.
#[case::configured_legacy_federated(true, true, false)]
#[case::configured_federated_with_selection(true, true, true)]
#[tokio::test(flavor = "current_thread")]
async fn native_create_executor_preserves_operator_policy_across_replacements(
    #[case] configured: bool,
    #[case] federated: bool,
    #[case] selected: bool,
) -> TestResult {
    use std::sync::{Arc, Mutex};

    use crate::controllers::substrate::kubernetes::test_fixtures::{
        running_pod_kubernetes_client, substrate_with_store_client_proxy_port_and_pod,
    };
    use pplx_space_net_common::NetworkPolicyV1;
    use pplx_space_net_common::tls_interception_exemptions::TlsInterceptionExemptions;

    // The fully instrumented native create path needs more than libtest's
    // default stack, and its readiness wait calls the sim worker.
    if !crate::test_support::enter_sim_worker_process_with(&[(
        "RUST_MIN_STACK",
        Some(std::ffi::OsStr::new("16777216")),
    )]) {
        return Ok(());
    }
    let db = pg_test_db().await?;
    let org_id = seed_org(&db.pool).await?;
    let user_id = seed_user(&db.pool, org_id).await?;
    let policy: NetworkPolicyV1 = serde_json::from_value(serde_json::json!({
        "egress": {
            "default_action": "deny",
            "allow": [{"domain": "allowed.example.test"}],
            "deny": [{"domain": "blocked.example.test"}]
        },
        "tls_interception": "on"
    }))?;
    pplx_space_template_store::templates::insert_if_absent(
        &db.pool,
        pplx_space_template_store::templates::NewTemplate {
            id: pplx_space_template_model::TemplateId::new(),
            name: "seed",
            description: None,
            org_id: None,
            visibility: pplx_space_template_model::TemplateVisibility::Generic,
            network_policy: &policy,
            desired_state: pplx_space_template_model::TemplateDesiredState::Present,
        },
    )
    .await?
    .ok_or("the seed template is already registered")?;
    let release_id =
        crate::test_support::insert_release(&db.pool, "seed", "sha256:native-policy-test").await?;
    crate::test_support::insert_tag(&db.pool, "seed", release_id, "latest").await?;

    let exemptions =
        TlsInterceptionExemptions::from_config(r#"[{"wildcard_domain":"*.relay.example.test"}]"#)?;
    let profiles = crate::egress_profiles::EgressProfiles::from_config(
        r#"{
        "sensor":{"default":true,"allow":[{"domain":"sensor.example.test"}],
                  "tls_interception_exemptions":[{"domain":"sensor.example.test"}]}
    }"#,
    )?;
    let owner = pplx_space_federated_identity_resolver::FederatedOwner {
        issuer: UpstreamIssuer::parse("example-issuer")?,
        org_id: UpstreamOrgId::parse("profile-org")?,
        subject_id: UpstreamSubjectId::parse("profile-subject")?,
    };
    let effective_owner = pplx_space_federated_identity_resolver::materialize_owner(
        &pplx_space_postgres_pool::Db::from(db.pool.clone()),
        &owner,
    )
    .await?;
    let grant = pplx_space_federated_identity_resolver::FederatedServiceGrant::new(
        b"test-profile-grant".to_vec(),
        time::OffsetDateTime::now_utc() + time::Duration::hours(1),
    )?;
    let captured_pods = Arc::new(Mutex::new(Vec::new()));
    // Native create waits for the guest, which the worker behind the pod's
    // proxy port answers for.
    let worker = pplx_space_node_api_sim::SimWorkerHarness::builder(NodeId::new().to_string())
        .with_internal_api()
        .as_sandbox_pod()
        .start()
        .await?;
    let substrate = crate::controllers::substrate::Substrate::from_kubernetes(
        substrate_with_store_client_proxy_port_and_pod(
            db.pool.clone(),
            running_pod_kubernetes_client(Arc::clone(&captured_pods), "127.0.0.1"),
            worker.port(),
            None,
        ),
    );
    let controller = SandboxController::new(substrate)
        .with_egress_profiles(profiles.clone())
        .with_tls_interception_exemptions(configured.then(|| exemptions.clone()));
    let executor = create_executor(&db.pool, controller.clone());
    for inherit_template in [false, true] {
        let sandbox_id = SandboxId::new();
        let (org_id, user_id) = if federated {
            (effective_owner.org_id, effective_owner.user_id)
        } else {
            (org_id, user_id)
        };
        let mut operation = claimed_create_operation_for(sandbox_id, org_id, user_id);
        let mut context =
            crate::fork_operations::ForkFederatedCreateContext::from_request(&owner, &grant);
        // The payload freezes names, while execution uses current destinations.
        let admission = direct_sandbox_controller(&db.pool).with_egress_profiles(
            crate::egress_profiles::EgressProfiles::from_config(
                r#"{"sensor":{"allow":[{"domain":"retired.example.test"}]}}"#,
            )?,
        );
        let mut headers = axum::http::HeaderMap::new();
        headers.insert(crate::egress_profiles::HEADER, "+sensor".parse()?);
        context.egress_profiles = if selected {
            Some(admission.select_egress_profiles(&headers, true)?)
        } else {
            None
        };
        let mut request = public_create_request();
        request.network_policy = (!inherit_template).then(|| policy.clone());
        operation.payload = CreateSandboxOperationPayload {
            sandbox_id: sandbox_id.into(),
            request,
            node_pool: None,
            federated_create: federated.then_some(context),
            pool_claim: None,
            metric_client_id: None,
            requested_by_user_id: None,
        }
        .into_json();

        if selected {
            let unconfigured = create_executor(
                &db.pool,
                controller.clone().with_egress_profiles(Default::default()),
            );
            let result = Box::pin(unconfigured.execute(&operation)).await;
            assert_eq!(result.state, OperationState::Queued, "{result:?}");
            assert_eq!(result.retry_after, Some(CREATE_RETRY_AFTER_FOR_TESTS));
            assert!(fetch_sandbox(&db.pool, sandbox_id).await?.is_none());
        }
        let result = Box::pin(executor.execute(&operation)).await;
        assert_eq!(result.state, OperationState::Succeeded, "{result:?}");
        assert_eq!(
            pplx_space_public_operation_engine::sandbox_provisioning::load_egress_profiles(
                &pplx_space_postgres_pool::Db::from(db.pool.clone()),
                sandbox_id
            )
            .await?
            .as_names(),
            if selected { vec!["sensor"] } else { vec![] },
        );
        let persisted: Option<NetworkPolicyV1> =
            pplx_space_sandbox_store::debug_reads::record(&db.pool, sandbox_id)
                .await?
                .ok_or("the sandbox row exists")?
                .network_policy_override_json
                .map(serde_json::from_value)
                .transpose()?;
        assert_eq!(persisted.is_some(), configured || !inherit_template);
        let effective = persisted.as_ref().unwrap_or(&policy);
        let mut expected = policy.clone();
        if configured {
            expected.tls_interception_exemptions = serde_json::from_value(serde_json::json!([
                {"wildcard_domain": "*.relay.example.test"}
            ]))?;
        }
        if selected {
            assert!(effective.allows_domain("sensor.example.test"));
            assert!(!effective.allows_domain("retired.example.test"));
            assert!(!effective.allows_domain("blocked.example.test"));
            let updated_controller = controller.clone().with_egress_profiles(
                crate::egress_profiles::EgressProfiles::from_config(
                    r#"{"sensor":{"allow":[{"domain":"updated.example.test"}]}}"#,
                )?,
            );
            assert!(!effective.allows_domain("unlisted.example.test"));
            for patch in [
                ControllerSandboxNetworkPolicyPatch::Set {
                    policy: NetworkPolicyV1::deny_all(),
                },
                ControllerSandboxNetworkPolicyPatch::InheritTemplateDefault,
            ] {
                let sandbox = fetch_sandbox(&db.pool, sandbox_id)
                    .await?
                    .expect("created sandbox");
                updated_controller
                    .set_network_policy(
                        &pplx_space_postgres_pool::Db::from(db.pool.clone()),
                        &sandbox,
                        patch,
                        None,
                    )
                    .await?;
                let updated = fetch_sandbox(&db.pool, sandbox_id)
                    .await?
                    .expect("updated sandbox");
                let effective = updated.network_policy.expect("profile remains composed");
                assert!(effective.allows_domain("updated.example.test"));
                assert!(!effective.allows_domain("sensor.example.test"));
                assert!(!effective.allows_domain("retired.example.test"));
                assert!(!effective.allows_domain("unlisted.example.test"));
                assert!(!effective.tls_interception_exemptions.contains(
                    &pplx_space_net_common::EgressDestinationV1::Domain(
                        "sensor.example.test".parse()?,
                    ),
                ));
                let sandbox = fetch_sandbox(&db.pool, sandbox_id).await?.unwrap();
                let error = controller
                    .clone()
                    .with_egress_profiles(Default::default())
                    .set_network_policy(
                        &pplx_space_postgres_pool::Db::from(db.pool.clone()),
                        &sandbox,
                        ControllerSandboxNetworkPolicyPatch::Set {
                            policy: NetworkPolicyV1::deny_all(),
                        },
                        None,
                    )
                    .await
                    .expect_err("missing selected profile must fail composition");
                assert_eq!(error.status(), StatusCode::SERVICE_UNAVAILABLE);
                assert_eq!(
                    fetch_sandbox(&db.pool, sandbox_id)
                        .await?
                        .unwrap()
                        .network_policy,
                    sandbox.network_policy,
                    "failed composition must preserve the saved policy"
                );
            }
        } else {
            assert_eq!(effective, &expected);
        }
    }
    assert_eq!(
        captured_pods.lock().expect("capture mutex poisoned").len(),
        2,
        "one pod for each of the two creates"
    );
    Ok(())
}

async fn seed_org(pool: &PgPool) -> TestResult<OrgId> {
    let id = OrgId::new();
    crate::test_support::create_organization(
        pool,
        id,
        &format!("Org {id}"),
        &format!("org-{}", id.as_uuid().simple()),
    )
    .await?;
    Ok(id)
}

async fn seed_user(pool: &PgPool, org_id: OrgId) -> TestResult<UserId> {
    let id = UserId::new();
    crate::test_support::create_member(
        pool,
        id,
        org_id,
        &format!("{id}@example.test"),
        "hash",
        "Test User",
    )
    .await?;
    Ok(id)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SeedSandboxPlacement {
    Unplaced,
    OnNode(NodeId),
}

impl SeedSandboxPlacement {
    fn as_str(self) -> &'static str {
        match self {
            Self::Unplaced => "unplaced",
            Self::OnNode(_) => "on_node",
        }
    }

    fn active_node_id(self) -> Option<NodeId> {
        match self {
            Self::Unplaced => None,
            Self::OnNode(node_id) => Some(node_id),
        }
    }
}

impl fmt::Display for SeedSandboxPlacement {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Copy)]
struct SandboxSeed {
    org_id: OrgId,
    user_id: UserId,
    lifecycle: SandboxLifecycle,
    placement: SeedSandboxPlacement,
}

async fn seed_sandbox(pool: &PgPool, seed: SandboxSeed) -> TestResult<SandboxId> {
    let id = SandboxId::new();
    crate::test_support::seed_sandbox(
        pool,
        crate::test_support::SandboxSeed {
            managed_by: pplx_space_node_model::SubstrateKind::Kubernetes,
            placement: match seed.placement {
                SeedSandboxPlacement::Unplaced => crate::test_support::SeedPlacement::Unplaced,
                SeedSandboxPlacement::OnNode(node_id) => {
                    crate::test_support::SeedPlacement::OnNode(Some(node_id))
                }
            },
            ..crate::test_support::SandboxSeed::new(id, seed.user_id, seed.org_id, seed.lifecycle)
        },
    )
    .await?;
    Ok(id)
}

/// A row an older release left in a lifecycle no writer stores today
/// (`starting`, `pausing`, `resuming`, `stopping` or `checkpointing`; see
/// `pplx_space_sandbox_store::action_stamp` and the transient-lifecycle
/// sweeper). Such rows can remain in the database.
async fn seed_left_by_older_writer(pool: &PgPool, seed: SandboxSeed) -> TestResult<SandboxId> {
    use pplx_space_sandbox_test_fixtures::other_release::{LegacyLifecycle, LegacyRow, legacy_row};

    let id = SandboxId::new();
    let lifecycle = LegacyLifecycle::from_stored(seed.lifecycle.as_str())
        .ok_or_else(|| format!("production writes {}", seed.lifecycle))?;
    legacy_row(
        pool,
        LegacyRow {
            id,
            user_id: seed.user_id,
            org_id: seed.org_id,
            lifecycle,
            active_node_id: seed.placement.active_node_id(),
        },
    )
    .await?;
    Ok(id)
}

#[tokio::test]
async fn unconfirmed_creating_row_retries_through_executor() -> TestResult {
    let db = pg_test_db().await?;
    let org_id = seed_org(&db.pool).await?;
    let user_id = seed_user(&db.pool, org_id).await?;
    let sandbox_id = seed_sandbox(
        &db.pool,
        SandboxSeed {
            org_id,
            user_id,
            lifecycle: SandboxLifecycle::Creating,
            placement: SeedSandboxPlacement::Unplaced,
        },
    )
    .await?;

    // A `creating` row with no `active_node_id` is an unconfirmed create
    // (in-flight, pre-placement, or a failed-rollback zombie). The executor
    // must retry, never report an idempotent success — otherwise the client
    // is told a sandbox exists that may never run.
    let executor = create_executor(&db.pool, direct_sandbox_controller(&db.pool));
    let operation = claimed_create_operation_for(sandbox_id, org_id, user_id);
    let result = executor.execute(&operation).await;

    assert_eq!(result.state, OperationState::Queued);
    assert_eq!(result.retry_after, Some(CREATE_RETRY_AFTER_FOR_TESTS));
    assert_eq!(
        result.requeue_reason,
        PublicOperationRequeueReason::TransientFailure,
        "the retry must count toward the budget"
    );
    assert!(
        fetch_sandbox(&db.pool, sandbox_id).await?.is_some(),
        "an unconfirmed creating row must not be deleted"
    );

    Ok(())
}

/// A retry can renew the grant after an earlier attempt already persisted the
/// row. Completion scrubs the grant from the payload, so the existing-row
/// branch must store it or the sandbox keeps the older, expiring grant.
#[tokio::test]
async fn existing_row_create_persists_the_renewed_grant() -> TestResult {
    let db = pg_test_db().await?;
    let controller = direct_sandbox_controller(&db.pool);
    let owner = pplx_space_federated_identity_resolver::FederatedOwner {
        issuer: UpstreamIssuer::parse("example-issuer")?,
        org_id: UpstreamOrgId::parse("renewal-org")?,
        subject_id: UpstreamSubjectId::parse("renewal-subject")?,
    };
    let effective = pplx_space_federated_identity_resolver::materialize_owner(
        &pplx_space_postgres_pool::Db::from(db.pool.clone()),
        &owner,
    )
    .await?;
    let org_id = effective.org_id;
    let user_id = effective.user_id;
    let now = time::OffsetDateTime::now_utc().unix_timestamp();
    let expires_at = time::OffsetDateTime::from_unix_timestamp(now + 86_400)?;
    for (lifecycle, placement) in [
        (
            SandboxLifecycle::Started,
            SeedSandboxPlacement::OnNode(NodeId::new()),
        ),
        (SandboxLifecycle::Creating, SeedSandboxPlacement::Unplaced),
    ] {
        let sandbox_id = seed_sandbox(
            &db.pool,
            SandboxSeed {
                org_id,
                user_id,
                lifecycle,
                placement,
            },
        )
        .await?;
        let stored = pplx_space_federated_identity_resolver::FederatedServiceGrant::new(
            b"first-attempt-grant".to_vec(),
            expires_at,
        )?
        .with_issued_at_unix(now - 600)?;
        controller
            .upsert_federated_service_grant(
                &pplx_space_postgres_pool::Db::from(db.pool.clone()),
                sandbox_id,
                &owner,
                &stored,
            )
            .await?;
        let renewed = pplx_space_federated_identity_resolver::FederatedServiceGrant::new(
            b"renewed-grant".to_vec(),
            expires_at,
        )?
        .with_issued_at_unix(now - 60)?;
        let mut operation = claimed_create_operation_for(sandbox_id, org_id, user_id);
        operation.payload = CreateSandboxOperationPayload {
            sandbox_id: PublicSandboxId::from(sandbox_id),
            request: public_create_request(),
            node_pool: None,
            federated_create: Some(
                crate::fork_operations::ForkFederatedCreateContext::from_request(&owner, &renewed),
            ),
            pool_claim: None,
            metric_client_id: None,
            requested_by_user_id: None,
        }
        .into_json();

        let result = create_executor(&db.pool, controller.clone())
            .execute(&operation)
            .await;

        // Both outcomes of the existing-row branch — success, and the retry of
        // an unconfirmed row — must leave the renewed grant stored.
        let expected_state = match lifecycle {
            SandboxLifecycle::Creating => OperationState::Queued,
            _ => OperationState::Succeeded,
        };
        assert_eq!(result.state, expected_state, "{lifecycle}");
        // Its grant is live, so the read that prefers it returns it.
        let stored = pplx_space_federated_grant_store::live_federated_grant_prefer_sandbox(
            &db.pool,
            org_id,
            pplx_space_federated_identity_resolver::DEFAULT_FEDERATED_GRANT_AUDIENCE,
            pplx_space_federated_identity_resolver::FEDERATED_OWNER_GRANT_PURPOSE,
            sandbox_id,
        )
        .await?
        .filter(|grant| grant.sandbox_id == sandbox_id)
        .ok_or("the sandbox's grant is stored")?;
        assert_eq!(stored.grant_blob, b"renewed-grant", "{lifecycle}");
    }

    Ok(())
}

#[tokio::test]
async fn deleting_row_retries_through_executor() -> TestResult {
    let db = pg_test_db().await?;
    let org_id = seed_org(&db.pool).await?;
    let user_id = seed_user(&db.pool, org_id).await?;
    let sandbox_id = seed_sandbox(
        &db.pool,
        SandboxSeed {
            org_id,
            user_id,
            lifecycle: SandboxLifecycle::Deleting,
            placement: SeedSandboxPlacement::Unplaced,
        },
    )
    .await?;

    // A `deleting` row is the residue a create rollback leaves when substrate
    // teardown failed: it claims the row for deletion (`lifecycle='deleting'`)
    // so the leaked pod/VM stays reapable rather than deleting the row and
    // stranding the leak. A create retry that reached this row must not report
    // it as an idempotent success — the sandbox is on its way out. Retry.
    let executor = create_executor(&db.pool, direct_sandbox_controller(&db.pool));
    let operation = claimed_create_operation_for(sandbox_id, org_id, user_id);
    let result = executor.execute(&operation).await;

    assert_eq!(result.state, OperationState::Queued);
    assert_eq!(result.retry_after, Some(CREATE_RETRY_AFTER_FOR_TESTS));

    Ok(())
}

#[tokio::test]
async fn existing_rows_are_classified_exhaustively_through_executor() -> TestResult {
    let db = pg_test_db().await?;
    let org_id = seed_org(&db.pool).await?;
    let user_id = seed_user(&db.pool, org_id).await?;
    let executor = create_executor(&db.pool, direct_sandbox_controller(&db.pool));

    let cases = [
        (
            SandboxLifecycle::Created,
            SeedSandboxPlacement::Unplaced,
            OperationState::Succeeded,
        ),
        (
            SandboxLifecycle::Creating,
            SeedSandboxPlacement::Unplaced,
            OperationState::Queued,
        ),
        (
            SandboxLifecycle::Creating,
            SeedSandboxPlacement::OnNode(NodeId::new()),
            OperationState::Succeeded,
        ),
        (
            SandboxLifecycle::Starting,
            SeedSandboxPlacement::OnNode(NodeId::new()),
            OperationState::Succeeded,
        ),
        (
            SandboxLifecycle::Started,
            SeedSandboxPlacement::OnNode(NodeId::new()),
            OperationState::Succeeded,
        ),
        (
            SandboxLifecycle::Restoring,
            SeedSandboxPlacement::OnNode(NodeId::new()),
            OperationState::Succeeded,
        ),
        (
            SandboxLifecycle::Pausing,
            SeedSandboxPlacement::OnNode(NodeId::new()),
            OperationState::Succeeded,
        ),
        (
            SandboxLifecycle::Paused,
            SeedSandboxPlacement::OnNode(NodeId::new()),
            OperationState::Succeeded,
        ),
        (
            SandboxLifecycle::Resuming,
            SeedSandboxPlacement::OnNode(NodeId::new()),
            OperationState::Succeeded,
        ),
        (
            SandboxLifecycle::Suspending,
            SeedSandboxPlacement::OnNode(NodeId::new()),
            OperationState::Succeeded,
        ),
        (
            SandboxLifecycle::Suspended,
            SeedSandboxPlacement::Unplaced,
            OperationState::Succeeded,
        ),
        (
            SandboxLifecycle::Stopping,
            SeedSandboxPlacement::OnNode(NodeId::new()),
            OperationState::Succeeded,
        ),
        (
            SandboxLifecycle::Stopped,
            SeedSandboxPlacement::Unplaced,
            OperationState::Succeeded,
        ),
        (
            SandboxLifecycle::Deleting,
            SeedSandboxPlacement::OnNode(NodeId::new()),
            OperationState::Queued,
        ),
        (
            SandboxLifecycle::Checkpointing,
            SeedSandboxPlacement::OnNode(NodeId::new()),
            OperationState::Succeeded,
        ),
        // A quarantine hold is its node's report.
        (
            SandboxLifecycle::Quarantined,
            SeedSandboxPlacement::OnNode(NodeId::new()),
            OperationState::Queued,
        ),
        // The orphan reconciler's quarantine leaves the row unplaced.
        (
            SandboxLifecycle::Quarantined,
            SeedSandboxPlacement::Unplaced,
            OperationState::Queued,
        ),
        (
            SandboxLifecycle::Failed,
            SeedSandboxPlacement::Unplaced,
            OperationState::Queued,
        ),
    ];

    for (lifecycle, placement, expected_state) in cases {
        let seed = SandboxSeed {
            org_id,
            user_id,
            lifecycle,
            placement,
        };
        let sandbox_id = if matches!(
            lifecycle,
            SandboxLifecycle::Starting
                | SandboxLifecycle::Pausing
                | SandboxLifecycle::Resuming
                | SandboxLifecycle::Stopping
                | SandboxLifecycle::Checkpointing
        ) {
            seed_left_by_older_writer(&db.pool, seed).await?
        } else {
            seed_sandbox(&db.pool, seed).await?
        };
        let result = executor
            .execute(&claimed_create_operation_for(sandbox_id, org_id, user_id))
            .await;

        assert_eq!(
            result.state, expected_state,
            "unexpected create-operation disposition for {lifecycle} with placement {placement:?}"
        );
        if expected_state == OperationState::Queued {
            assert_eq!(result.retry_after, Some(CREATE_RETRY_AFTER_FOR_TESTS));
            assert_eq!(
                result.requeue_reason,
                PublicOperationRequeueReason::TransientFailure,
                "the retry for {lifecycle} must count toward the budget"
            );
        }
    }

    Ok(())
}

/// The retry-deferral switch governs a drain's deferred refusal as it does
/// every deferral: on, the refusal is requeued without spending an attempt;
/// off, it spends one, and with the budget spent the operation fails with
/// the drain's code and cause, not the driver's `internal`.
#[tokio::test]
async fn with_retry_deferral_off_a_drain_refusal_spends_an_attempt() -> TestResult {
    use crate::public_operation_driver::{
        OperationExecutionConfig, OperationExecutor, drive_deferrable_operation,
    };
    use crate::public_operations::{
        ClaimLimits, ClaimPublicOperations, CreatePublicOperation, CreatePublicOperationResult,
        PublicOperationStore,
    };

    let db = pg_test_db().await?;
    let org_id = seed_org(&db.pool).await?;
    let store = PublicOperationStore::new(db.pool.clone());
    for defer_retry_waits in [true, false] {
        // A start has no age deadline, and a single attempt means a requeue
        // that spent one fails.
        let config = OperationExecutionConfig {
            max_retry_attempts: 1,
            defer_retry_waits,
            ..OperationExecutionConfig::default()
        };
        let created = store
            .create_operation(CreatePublicOperation {
                org_id,
                actor_user_id: None,
                api_product: ApiProduct::Native,
                kind: OperationKind::StartSandbox,
                target_type: Some(OperationTargetType::Sandbox),
                target_id: Some(&format!("sbx_drain_wait_{defer_retry_waits}")),
                payload_json: serde_json::json!({}),
                idempotency: None,
                traceparent: None,
            })
            .await?;
        let CreatePublicOperationResult::Created(operation_id) = created else {
            return Err(format!("the start was not admitted: {created:?}").into());
        };
        let mut claim = store
            .claim_operations(ClaimPublicOperations {
                limits: ClaimLimits::any(1),
                claim_stale_after: config.claim_stale_after,
                claimable_kinds: &[OperationKind::StartSandbox],
            })
            .await?;
        let operation = claim.operations.pop().ok_or("the start is claimable")?;
        assert_eq!(operation.id, operation_id);
        let result = controller_error_result_for_tests(
            &operation,
            ControllerError::node_draining("sandbox cannot start yet: under a node drain"),
        );
        drive_deferrable_operation(
            store.clone(),
            claim.claim_token,
            config,
            operation,
            OperationExecutor::Dispatcher,
            std::future::ready(result.into()),
        )
        .await?;
        let operation = store
            .fetch_operation(org_id, operation_id)
            .await?
            .ok_or("the start is still recorded")?;
        let error = operation.terminal_error;
        if defer_retry_waits {
            assert_eq!(operation.state, OperationState::Queued, "{error:?}");
            continue;
        }
        assert_eq!(operation.state, OperationState::Failed);
        assert_eq!(
            operation.terminal_error_code,
            Some(PublicErrorCode::ServiceUnavailable)
        );
        let error = error.ok_or("a failed operation carries its error envelope")?;
        assert_eq!(error["cause"], NODE_DRAINING_V2_CAUSE_FOR_TESTS, "{error}");
        assert_eq!(error["reason"], "retry_attempts_exhausted", "{error}");
        assert_eq!(error["retry_reason"], "executor_requested_retry", "{error}");
    }
    Ok(())
}

/// A create operation for a fresh sandbox of an org, user and `seed` release
/// seeded in `pool`, unpinned to any node.
async fn seed_unpinned_create_operation(pool: &PgPool) -> ClaimedPublicOperation {
    let org_id = OrgId::new();
    let actor_user_id = UserId::new();
    crate::test_support::create_organization(
        pool,
        org_id,
        "Create operation retry test",
        &format!("create-operation-retry-{org_id}"),
    )
    .await
    .expect("organization insert");
    crate::test_support::create_member(
        pool,
        actor_user_id,
        org_id,
        &format!("create-operation-retry-{actor_user_id}@example.com"),
        "unused",
        "Create operation retry test",
    )
    .await
    .expect("user insert");

    // A `seed` template already registered is kept.
    pplx_space_template_store::templates::insert_if_absent(
        pool,
        pplx_space_template_store::templates::NewTemplate {
            id: pplx_space_template_model::TemplateId::new(),
            name: "seed",
            description: None,
            org_id: None,
            visibility: pplx_space_template_model::TemplateVisibility::Generic,
            network_policy: &pplx_space_net_common::NetworkPolicyV1::default(),
            desired_state: pplx_space_template_model::TemplateDesiredState::Present,
        },
    )
    .await
    .expect("template insert");
    let template_release_id =
        crate::test_support::insert_release(pool, "seed", "sha256:create-operation-retry")
            .await
            .expect("template release insert");
    crate::test_support::insert_tag(pool, "seed", template_release_id, "latest")
        .await
        .expect("template release tag insert");

    let sandbox_id = PublicSandboxId::new();
    ClaimedPublicOperation {
        id: OperationId::new(),
        org_id,
        actor_user_id: Some(actor_user_id),
        api_product: ApiProduct::Native,
        kind: OperationKind::CreateSandbox,
        target_type: Some(OperationTargetType::Sandbox),
        target_id: Some(sandbox_id.to_string()),
        payload: CreateSandboxOperationPayload {
            sandbox_id,
            request: public_create_request(),
            node_pool: None,
            federated_create: None,
            pool_claim: None,
            metric_client_id: None,
            requested_by_user_id: None,
        }
        .into_json(),
        attempts: 1,
        claim_generation: 1,
        traceparent: None,
        age_at_first_claim_secs: None,
    }
}

#[tokio::test(flavor = "current_thread")]
async fn create_executor_retries_unpinned_transient_substrate_failure() {
    let db = pg_test_db().await.expect("Postgres fixture");
    let operation = seed_unpinned_create_operation(&db.pool).await;
    let controller = SandboxController::new(crate::controllers::substrate::Substrate::from_direct(
        crate::controllers::substrate::direct::DirectSubstrate::new(db.pool.clone()),
    ));
    let executor = create_executor(&db.pool, controller);

    let result = executor.execute(&operation).await;

    assert_eq!(result.state, OperationState::Queued);
    assert_eq!(result.terminal_error_code, None);
    assert!(result.retry_after.is_some());
}

// Copied in `pplx-space-public-operation-engine`'s `public_sandbox_operations` tests; change both together.
fn public_create_request() -> pplx_space_public_api::CreateSandboxRequest {
    let mut env = BTreeMap::new();
    env.insert("A".to_string(), "B".to_string());

    let mut metadata = BTreeMap::new();
    metadata.insert(
        "owner".to_string(),
        PublicSandboxMetadataValue::String("native".to_string()),
    );
    metadata.insert("attempt".to_string(), PublicSandboxMetadataValue::Number(1));
    metadata.insert("debug".to_string(), PublicSandboxMetadataValue::Bool(true));

    pplx_space_public_api::CreateSandboxRequest {
        template: "seed:latest".parse::<TemplateReference>().unwrap(),
        runtime: Some(RuntimeKind::Firecracker),
        name: Some("native-create".to_string()),
        env,
        metadata,
        resources: Some(PublicSandboxResources {
            vcpu: Some(2),
            memory_mib: Some(1024),
            disk_mib: None,
        }),
        network_policy: Some(pplx_space_net_common::NetworkPolicyV1::allow_all()),
        auto_lifecycle: None,
        idle_timeout: None,
        idle_action: None,
    }
}

// Copied in `pplx-space-public-operation-engine`'s `public_sandbox_operations` tests; change both together.
fn admitted_pool_claim() -> CreateSandboxPoolClaim {
    CreateSandboxPoolClaim {
        claim_id: Uuid::now_v7(),
        pool_slot_id: Uuid::now_v7(),
    }
}

#[tokio::test]
async fn admitted_create_re_execution_after_success_does_not_create_again() -> TestResult {
    let db = pg_test_db().await?;
    let org_id = seed_org(&db.pool).await?;
    let user_id = seed_user(&db.pool, org_id).await?;
    let sandbox_id = seed_sandbox(
        &db.pool,
        SandboxSeed {
            org_id,
            user_id,
            lifecycle: SandboxLifecycle::Started,
            placement: SeedSandboxPlacement::OnNode(NodeId::new()),
        },
    )
    .await?;
    let executor = create_executor(&db.pool, direct_sandbox_controller(&db.pool));
    let mut operation = claimed_create_operation_for(sandbox_id, org_id, user_id);
    let mut payload: CreateSandboxOperationPayload =
        serde_json::from_value(operation.payload.clone())?;
    payload.pool_claim = Some(admitted_pool_claim());
    operation.payload = payload.into_json();

    for _ in 0..2 {
        let result = executor.execute(&operation).await;
        assert_eq!(result.state, OperationState::Succeeded);
    }

    let sandboxes = i64::from(
        pplx_space_sandbox_store::get(&db.pool, sandbox_id)
            .await?
            .is_some(),
    );
    assert_eq!(sandboxes, 1);
    let executions = pplx_space_sandbox_store::debug_reads::executions(&db.pool, sandbox_id)
        .await?
        .len();
    assert_eq!(
        executions, 0,
        "re-execution must not start another execution"
    );
    Ok(())
}

fn claimed_delete_operation(
    sandbox_id: SandboxId,
    org_id: OrgId,
    actor_user_id: Option<UserId>,
    api_product: ApiProduct,
) -> ClaimedPublicOperation {
    let public_sandbox_id = PublicSandboxId::from(sandbox_id);
    ClaimedPublicOperation {
        id: OperationId::new(),
        org_id,
        actor_user_id,
        api_product,
        kind: OperationKind::DeleteSandbox,
        target_type: Some(OperationTargetType::Sandbox),
        target_id: Some(public_sandbox_id.to_string()),
        payload: serde_json::to_value(SandboxLifecycleOperationPayload {
            sandbox_id: public_sandbox_id,
            action: SandboxLifecycleAction::Delete,
            rollback: None,
            wake_activity: None,
        })
        .expect("delete payload serializes"),
        attempts: 1,
        claim_generation: 1,
        traceparent: None,
        age_at_first_claim_secs: None,
    }
}

/// A pause of a sandbox without a resident runtime fails at once as a
/// conflict naming the sandbox's state and the request that brings it back,
/// rather than retrying until its attempts run out.
#[tokio::test]
async fn pause_of_a_sandbox_without_a_runtime_fails_as_a_conflict() -> TestResult {
    let db = pg_test_db().await?;
    let org_id = seed_org(&db.pool).await?;
    let user_id = seed_user(&db.pool, org_id).await?;
    let executor = SandboxLifecycleOperationExecutor::new(
        db.pool.clone(),
        direct_sandbox_controller(&db.pool).lifecycle().clone(),
    );
    for (lifecycle, state, wake) in [
        (SandboxLifecycle::Suspended, "suspended", Some(":wake")),
        (SandboxLifecycle::Stopped, "stopped", Some(":start")),
        (SandboxLifecycle::Failed, "failed", None),
    ] {
        let sandbox_id = seed_sandbox(
            &db.pool,
            SandboxSeed {
                org_id,
                user_id,
                lifecycle,
                placement: SeedSandboxPlacement::Unplaced,
            },
        )
        .await?;
        let public_sandbox_id = PublicSandboxId::from(sandbox_id);
        let operation = ClaimedPublicOperation {
            kind: OperationKind::PauseSandbox,
            payload: serde_json::to_value(SandboxLifecycleOperationPayload {
                sandbox_id: public_sandbox_id,
                action: SandboxLifecycleAction::Pause,
                rollback: None,
                wake_activity: None,
            })?,
            ..claimed_delete_operation(sandbox_id, org_id, Some(user_id), ApiProduct::Native)
        };

        let result = executor.execute(&operation).await;

        assert_eq!(result.state, OperationState::Failed, "{state}");
        assert_eq!(
            result.terminal_error_code,
            Some(PublicErrorCode::Conflict),
            "{state}"
        );
        let error = result
            .terminal_error_json
            .ok_or("a failed operation records its error")?;
        assert_eq!(error["reason"], "sandbox_not_running", "{state}: {error}");
        assert_eq!(error["state"], state, "{error}");
        match wake {
            Some(action) => assert!(
                error["wake"]
                    .as_str()
                    .is_some_and(|wake| wake.ends_with(&format!("{public_sandbox_id}{action}"))),
                "{state}: {error}"
            ),
            None => assert!(error.get("wake").is_none(), "{state}: {error}"),
        }
        assert_eq!(
            fetch_sandbox(&db.pool, sandbox_id)
                .await?
                .map(|sandbox| sandbox.lifecycle),
            Some(lifecycle.as_str().to_string()),
            "{state}: a refused pause leaves the sandbox as it was"
        );
    }

    // A checkpoint returns the sandbox to the state it left, with its runtime,
    // so a pause during one is not refused, though its public state reads as
    // suspending.
    let sandbox_id = seed_left_by_older_writer(
        &db.pool,
        SandboxSeed {
            org_id,
            user_id,
            lifecycle: SandboxLifecycle::Checkpointing,
            placement: SeedSandboxPlacement::Unplaced,
        },
    )
    .await?;
    let operation = ClaimedPublicOperation {
        kind: OperationKind::PauseSandbox,
        payload: serde_json::to_value(SandboxLifecycleOperationPayload {
            sandbox_id: PublicSandboxId::from(sandbox_id),
            action: SandboxLifecycleAction::Pause,
            rollback: None,
            wake_activity: None,
        })?,
        ..claimed_delete_operation(sandbox_id, org_id, Some(user_id), ApiProduct::Native)
    };
    let result = executor.execute(&operation).await;
    // It goes on to dispatch, which waits for this unplaced sandbox's node.
    assert_eq!(result.state, OperationState::Queued, "{result:?}");
    assert_eq!(result.terminal_error_code, None, "{result:?}");
    Ok(())
}

const UPLOAD_CONFLICT_MESSAGE: &str = "sandbox has a suspend-snapshot upload in flight; retry the DELETE after the snapshot finalizes";

/// Mark `snapshot_id`'s upload `ready` through the upload's finalize, failing
/// when no snapshot `snapshot_id` is `creating` or already `ready`.
async fn finalize_snapshot(pool: &PgPool, snapshot_id: SnapshotId) -> TestResult {
    pplx_space_snapshot_store::upload::finalize_attempt(
        pool,
        snapshot_id,
        pplx_space_snapshot_model::SnapshotState::Ready,
        None,
        None,
    )
    .await?
    .ok_or("the upload's snapshot is creating")?;
    Ok(())
}

fn assert_waits_for_the_upload(name: &str, result: &PublicOperationExecutionResult) {
    assert_eq!(result.state, OperationState::Queued, "{name}");
    assert_eq!(
        result.requeue_reason,
        PublicOperationRequeueReason::WorkflowProgress,
        "{name}: the wait spends no attempt"
    );
    assert!(
        result
            .retry_after
            .is_some_and(|retry_after| retry_after >= SNAPSHOT_UPLOAD_RETRY_AFTER_FOR_TESTS),
        "{name}: {:?}",
        result.retry_after
    );
    // The conflict rides along as the error to record if the wait runs out.
    assert_eq!(
        result.terminal_error_code,
        Some(PublicErrorCode::Conflict),
        "{name}"
    );
    assert_eq!(
        result
            .terminal_error_json
            .as_ref()
            .map(|json| &json["message"]),
        Some(&serde_json::json!(UPLOAD_CONFLICT_MESSAGE)),
        "{name}"
    );
}

/// A native delete that arrives while a snapshot upload is in flight requeues
/// as workflow progress without touching the sandbox, then deletes it once the
/// upload finalizes. The dispatcher's retry deferral does not change the wait.
#[tokio::test]
async fn native_delete_waits_behind_an_in_flight_snapshot_upload_then_succeeds() -> TestResult {
    let db = pg_test_db().await?;
    let org_id = seed_org(&db.pool).await?;
    let user_id = seed_user(&db.pool, org_id).await?;
    let sandbox_id = insert_suspended_sandbox(&db.pool, org_id, user_id).await?;
    let snapshot_id = insert_uploading_snapshot(&db.pool, sandbox_id, 0, None).await?;
    let executor = SandboxLifecycleOperationExecutor::new(
        db.pool.clone(),
        direct_sandbox_controller(&db.pool).lifecycle().clone(),
    );
    let operation = claimed_delete_operation(sandbox_id, org_id, Some(user_id), ApiProduct::Native);

    let deferral = pplx_space_substrate::retry_deferral::RetryDeferral::new();
    let deferring = pplx_space_substrate::retry_deferral::scope(
        Some(deferral.clone()),
        executor.execute(&operation),
    )
    .await;
    assert_waits_for_the_upload("under a deferral scope", &deferring);
    assert!(
        !deferral.deferred(),
        "the wait is not handed back as a deferred retry"
    );

    let waiting = executor.execute(&operation).await;
    assert_waits_for_the_upload("without a deferral scope", &waiting);
    let sandbox = fetch_sandbox(&db.pool, sandbox_id)
        .await?
        .expect("the sandbox survives while its upload is in flight");
    assert_eq!(sandbox.lifecycle, "suspended");

    finalize_snapshot(&db.pool, snapshot_id).await?;
    let finished = executor.execute(&operation).await;
    assert_eq!(finished.state, OperationState::Succeeded);
    assert!(fetch_sandbox(&db.pool, sandbox_id).await?.is_none());
    Ok(())
}

/// A native delete waits on an upload whose worker is active, however old its
/// row. It keeps main's terminal conflict wherever it cannot wait: an ECW
/// delete (no actor), an admin delete, an upload whose worker has gone quiet
/// past the wait limit, a delete that has itself waited past it on a run of
/// uploads (each a fresh row), and any other conflict on a native delete.
#[tokio::test]
async fn a_delete_that_cannot_wait_fails_with_its_conflict() -> TestResult {
    let db = pg_test_db().await?;
    let org_id = seed_org(&db.pool).await?;
    let user_id = seed_user(&db.pool, org_id).await?;
    let executor = SandboxLifecycleOperationExecutor::new(
        db.pool.clone(),
        direct_sandbox_controller(&db.pool).lifecycle().clone(),
    );
    /// A blocking upload: how long ago its row was created, and how long ago
    /// its worker last started an attempt, if it has.
    #[derive(Clone, Copy)]
    struct Upload {
        created_secs_ago: u64,
        last_attempt_secs_ago: Option<u64>,
    }
    struct Case {
        name: &'static str,
        actor: Option<UserId>,
        api_product: ApiProduct,
        upload: Option<Upload>,
        /// How long ago the delete was first claimed, if it was.
        waited_secs: Option<u64>,
        fork_active: bool,
        /// The conflict it fails with, or `None` when it waits.
        conflict: Option<&'static str>,
    }
    let past_limit = SNAPSHOT_UPLOAD_WAIT_LIMIT_FOR_TESTS.as_secs() + 60;
    let native = Case {
        name: "native",
        actor: Some(user_id),
        api_product: ApiProduct::Native,
        upload: Some(Upload {
            created_secs_ago: 0,
            last_attempt_secs_ago: None,
        }),
        waited_secs: None,
        fork_active: false,
        conflict: None,
    };
    let upload_conflict = Some(UPLOAD_CONFLICT_MESSAGE);
    let cases = [
        Case {
            name: "native that has waited a while",
            waited_secs: Some(60),
            ..native
        },
        Case {
            name: "upload retrying past the limit with a recent attempt",
            upload: Some(Upload {
                created_secs_ago: past_limit,
                last_attempt_secs_ago: Some(30),
            }),
            ..native
        },
        Case {
            name: "ecw",
            actor: None,
            conflict: upload_conflict,
            ..native
        },
        Case {
            name: "admin",
            api_product: ApiProduct::Admin,
            conflict: upload_conflict,
            ..native
        },
        Case {
            name: "upload never heartbeated, past the limit",
            upload: Some(Upload {
                created_secs_ago: past_limit,
                last_attempt_secs_ago: None,
            }),
            conflict: upload_conflict,
            ..native
        },
        Case {
            name: "upload whose last attempt is past the limit",
            upload: Some(Upload {
                created_secs_ago: past_limit + 600,
                last_attempt_secs_ago: Some(past_limit),
            }),
            conflict: upload_conflict,
            ..native
        },
        Case {
            name: "run of uploads",
            waited_secs: Some(past_limit),
            conflict: upload_conflict,
            ..native
        },
        Case {
            name: "fork in progress",
            upload: None,
            fork_active: true,
            conflict: Some(
                "sandbox has a fork operation in progress; retry the DELETE after the fork completes",
            ),
            ..native
        },
        native,
    ];
    for Case {
        name,
        actor,
        api_product,
        upload,
        waited_secs,
        fork_active,
        conflict,
    } in cases
    {
        let sandbox_id = insert_suspended_sandbox(&db.pool, org_id, user_id).await?;
        if let Some(upload) = upload {
            insert_uploading_snapshot(
                &db.pool,
                sandbox_id,
                upload.created_secs_ago,
                upload.last_attempt_secs_ago,
            )
            .await?;
        }
        if fork_active {
            pplx_space_public_operation_store::operations::insert(
                &db.pool,
                pplx_space_public_operation_store::operations::NewOperation {
                    operation_id: OperationId::new(),
                    org_id,
                    actor_user_id: None,
                    api_product: "native",
                    kind: OperationKind::ForkSandbox,
                    target_type: Some(&OperationTargetType::Sandbox),
                    target_id: Some(&sandbox_id.to_string()),
                    payload_json: serde_json::json!({}),
                    gc_after_days: 7,
                    traceparent: None,
                },
            )
            .await?;
        }
        let operation = claimed_delete_operation(sandbox_id, org_id, actor, api_product);
        if let Some(waited_secs) = waited_secs {
            // The operation's row, recorded and claimed, ...
            pplx_space_public_operation_store::operations::insert(
                &db.pool,
                pplx_space_public_operation_store::operations::NewOperation {
                    operation_id: operation.id,
                    org_id,
                    actor_user_id: None,
                    api_product: "native",
                    kind: OperationKind::DeleteSandbox,
                    target_type: Some(&OperationTargetType::Sandbox),
                    target_id: operation.target_id.as_deref(),
                    payload_json: serde_json::json!({}),
                    gc_after_days: 7,
                    traceparent: None,
                },
            )
            .await?;
            pplx_space_public_operation_store::operations::claim_created(
                &mut *db.pool.acquire().await?,
                operation.id,
                &format!("test-execution-{}", operation.id),
            )
            .await?;
            // ... first `waited_secs` ago: backdated, since only time passing
            // ages a claim.
            pplx_space_public_operation_test_fixtures::aged::operation_first_claimed_secs_ago(
                &db.pool,
                operation.id,
                i64::try_from(waited_secs)?,
            )
            .await?;
        }

        let result = executor.execute(&operation).await;

        match conflict {
            None => assert_waits_for_the_upload(name, &result),
            Some(message) => {
                assert_eq!(result.state, OperationState::Failed, "{name}");
                assert_eq!(
                    result.terminal_error_code,
                    Some(PublicErrorCode::Conflict),
                    "{name}"
                );
                assert_eq!(
                    result
                        .terminal_error_json
                        .as_ref()
                        .map(|json| &json["message"]),
                    Some(&serde_json::json!(message)),
                    "{name}"
                );
            }
        }
        assert!(
            fetch_sandbox(&db.pool, sandbox_id).await?.is_some(),
            "{name}: a refused delete leaves the sandbox"
        );
    }
    Ok(())
}

/// An upload that begins after the pre-flight check is caught by the locked
/// check at finalize, after the runtime was torn down. The delete restores the
/// sandbox's lifecycle, waits like a pre-flight refusal, and finishes once the
/// upload finalizes.
#[tokio::test]
async fn an_upload_caught_at_the_locked_check_requeues_the_delete() -> TestResult {
    let db = pg_test_db().await?;
    let org_id = seed_org(&db.pool).await?;
    let user_id = seed_user(&db.pool, org_id).await?;
    let sandbox_id = insert_suspended_sandbox(&db.pool, org_id, user_id).await?;
    // The upload's snapshot row lands as the delete publishes its intent:
    // after the pre-flight check, before the locked one.
    sqlx::query(sql!(
        "CREATE FUNCTION begin_upload_mid_delete_for_test()
         RETURNS trigger
         LANGUAGE plpgsql
         AS $$
         BEGIN
             IF NOT EXISTS (SELECT 1 FROM snapshots WHERE sandbox_id = NEW.id) THEN
                 INSERT INTO snapshots (sandbox_id, type, state)
                 VALUES (NEW.id, 'full', 'creating');
             END IF;
             RETURN NEW;
         END;
         $$"
    ))
    .execute(&db.pool)
    .await?;
    sqlx::query(sql!(
        "CREATE TRIGGER begin_upload_mid_delete_for_test
         AFTER UPDATE OF lifecycle ON sandboxes
         FOR EACH ROW WHEN (NEW.lifecycle = 'deleting')
         EXECUTE FUNCTION begin_upload_mid_delete_for_test()"
    ))
    .execute(&db.pool)
    .await?;
    let executor = SandboxLifecycleOperationExecutor::new(
        db.pool.clone(),
        direct_sandbox_controller(&db.pool).lifecycle().clone(),
    );
    let operation = claimed_delete_operation(sandbox_id, org_id, Some(user_id), ApiProduct::Native);

    let waiting = executor.execute(&operation).await;
    assert_waits_for_the_upload("caught at the locked check", &waiting);
    let sandbox = fetch_sandbox(&db.pool, sandbox_id)
        .await?
        .expect("the locked check leaves the sandbox row");
    assert_eq!(
        sandbox.lifecycle, "suspended",
        "the prior lifecycle is restored"
    );

    let snapshot_id = pplx_space_snapshot_store::listing::stored_for_sandbox(&db.pool, sandbox_id)
        .await?
        .into_iter()
        .find(|snapshot| snapshot.state == "creating")
        .ok_or("the upload's snapshot is creating")?
        .id;
    finalize_snapshot(&db.pool, snapshot_id).await?;
    let finished = executor.execute(&operation).await;
    assert_eq!(finished.state, OperationState::Succeeded);
    assert!(fetch_sandbox(&db.pool, sandbox_id).await?.is_none());
    Ok(())
}
