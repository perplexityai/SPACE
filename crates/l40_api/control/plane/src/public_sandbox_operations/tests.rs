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

use pplx_space_test_env::TestResult;

#[cfg(feature = "kubernetes")]
mod kubernetes;

fn claimed_create_operation() -> ClaimedPublicOperation {
    ClaimedPublicOperation {
        id: OperationId::new(),
        org_id: OrgId::new(),
        actor_user_id: Some(UserId::new()),
        api_product: ApiProduct::Native,
        kind: OperationKind::CreateSandbox,
        target_type: None,
        target_id: None,
        payload: serde_json::json!({}),
        attempts: 1,
        claim_generation: 1,
        traceparent: None,
        age_at_first_claim_secs: None,
    }
}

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
            tenant: Tenant::Unset,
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
    let executor = CreateSandboxOperationExecutor::new(db.pool.clone(), controller);
    let named = Tenant::Named(pplx_space_tenant::TenantId::try_from(Uuid::now_v7())?);
    for (inherit_template, tenant) in [(false, Tenant::Unset), (true, named)] {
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
            tenant,
        }
        .into_json();

        if selected {
            let unconfigured = CreateSandboxOperationExecutor::new(
                db.pool.clone(),
                executor
                    .controller
                    .clone()
                    .with_egress_profiles(Default::default()),
            );
            let result = Box::pin(unconfigured.execute(&operation)).await;
            assert_eq!(result.state, OperationState::Queued, "{result:?}");
            assert_eq!(result.retry_after, Some(CREATE_RETRY_AFTER));
            assert!(fetch_sandbox(&db.pool, sandbox_id).await?.is_none());
        }
        let result = Box::pin(executor.execute(&operation)).await;
        assert_eq!(result.state, OperationState::Succeeded, "{result:?}");
        assert_eq!(
            pplx_space_sandbox_store::test_support::reads::stored_tenant_id(&db.pool, sandbox_id)
                .await?,
            tenant.stored()
        );
        assert_eq!(
            crate::egress_profiles::load(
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
            let updated_controller = executor.controller.clone().with_egress_profiles(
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
                let error = executor
                    .controller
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
    let executor =
        CreateSandboxOperationExecutor::new(db.pool.clone(), direct_sandbox_controller(&db.pool));
    let operation = claimed_create_operation_for(sandbox_id, org_id, user_id);
    let result = executor.execute(&operation).await;

    assert_eq!(result.state, OperationState::Queued);
    assert_eq!(result.retry_after, Some(CREATE_RETRY_AFTER));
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
            tenant: Tenant::Unset,
        }
        .into_json();

        let result = CreateSandboxOperationExecutor::new(db.pool.clone(), controller.clone())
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
    let executor =
        CreateSandboxOperationExecutor::new(db.pool.clone(), direct_sandbox_controller(&db.pool));
    let operation = claimed_create_operation_for(sandbox_id, org_id, user_id);
    let result = executor.execute(&operation).await;

    assert_eq!(result.state, OperationState::Queued);
    assert_eq!(result.retry_after, Some(CREATE_RETRY_AFTER));

    Ok(())
}

#[tokio::test]
async fn existing_rows_are_classified_exhaustively_through_executor() -> TestResult {
    let db = pg_test_db().await?;
    let org_id = seed_org(&db.pool).await?;
    let user_id = seed_user(&db.pool, org_id).await?;
    let executor =
        CreateSandboxOperationExecutor::new(db.pool.clone(), direct_sandbox_controller(&db.pool));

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
            assert_eq!(result.retry_after, Some(CREATE_RETRY_AFTER));
            assert_eq!(
                result.requeue_reason,
                PublicOperationRequeueReason::TransientFailure,
                "the retry for {lifecycle} must count toward the budget"
            );
        }
    }

    Ok(())
}

#[test]
fn generic_429_is_not_marked_admission_backpressure() {
    // A generic rate-limited controller 429 (no cluster-admission cause)
    // must NOT be treated as backpressure — otherwise the dispatcher would
    // re-queue it forever without ever exhausting the transient-error
    // budget. Backpressure keys off the admission cause, not the status.
    let op = claimed_create_operation();
    let err = ControllerError::rate_limited("slow down")
        .with_retry_after_header(std::time::Duration::from_secs(1));
    let result = controller_error_result(&op, err);
    assert_eq!(
        result.requeue_reason,
        PublicOperationRequeueReason::TransientFailure
    );
}

/// A node drain's refusal, from each place that builds it, defers the retry:
/// it spends no attempt, and carries the drain's error for the driver to
/// record if the deferral window or the age deadline ends the wait.
#[test]
fn a_node_drain_refusal_defers_without_spending_an_attempt() {
    use pplx_space_substrate::SubstrateError;
    let op = claimed_create_operation();
    for (producer, error) in [
        (
            "drain gate",
            ControllerError::node_draining("sandbox cannot wake yet: under a node drain"),
        ),
        (
            "sealed node, substrate",
            ControllerError::from(SubstrateError::NodeSealed {
                message: "sandbox cannot be woken yet: its node is draining".to_owned(),
                orphaned: false,
            }),
        ),
    ] {
        let message = error.to_string();
        let result = controller_error_result(&op, error);
        assert_eq!(result.state, OperationState::Queued, "{producer}");
        assert_eq!(
            result.requeue_reason,
            PublicOperationRequeueReason::RetryDeferred,
            "{producer}"
        );
        assert!(result.requeue_reason.preserves_retry_budget(), "{producer}");
        assert_eq!(
            result.retry_after,
            Some(crate::controllers::NODE_DRAIN_RETRY_AFTER),
            "{producer}"
        );
        assert_eq!(
            result.terminal_error_code,
            Some(PublicErrorCode::ServiceUnavailable),
            "{producer}"
        );
        let terminal = result.terminal_error_json.expect("a carried error");
        assert_eq!(terminal["cause"], NODE_DRAINING_V2_CAUSE, "{producer}");
        assert_eq!(terminal["message"], message, "{producer}");
    }
}

/// A 503 with a `Retry-After` that isn't a drain's still spends the retry
/// budget and carries no error of its own.
#[test]
fn a_non_drain_503_with_retry_after_still_spends_an_attempt() {
    use pplx_space_substrate::SubstrateError;
    let op = claimed_create_operation();
    for (case, error) in [
        (
            "header-only 503",
            ControllerError::service_unavailable("busy")
                .with_retry_after_header(crate::controllers::NODE_DRAIN_RETRY_AFTER),
        ),
        ("lock contention", ControllerError::lock_contention()),
        (
            "unschedulable",
            ControllerError::from(SubstrateError::Unschedulable {
                message: "no node fits".to_owned(),
            }),
        ),
    ] {
        assert_eq!(error.status(), StatusCode::SERVICE_UNAVAILABLE, "{case}");
        assert!(error.retry_after_header().is_some(), "{case}");
        let result = controller_error_result(&op, error);
        assert_eq!(result.state, OperationState::Queued, "{case}");
        assert_eq!(
            result.requeue_reason,
            PublicOperationRequeueReason::TransientFailure,
            "{case}"
        );
        assert!(!result.requeue_reason.preserves_retry_budget(), "{case}");
        assert_eq!(result.terminal_error_code, None, "{case}");
        assert_eq!(result.terminal_error_json, None, "{case}");
    }
}

/// A drain's refusal until the node is undrained (a stop, a kill or a
/// rollback without restart, a call on a stopped sandbox, a wake an
/// orphaned seal refuses, or a sealed node's own refusal of a call past the
/// drain gate) is not deferred: it spends an attempt, and still carries the
/// drain's error for the driver to record when the budget runs out.
#[test]
fn a_refusal_until_the_undrain_spends_an_attempt_with_the_drains_error() {
    use pplx_space_substrate::SubstrateError;
    let op = claimed_create_operation();
    let sealed_status = tonic::Status::failed_precondition(format!(
        "{}: synthetic node",
        pplx_space_rpc_contracts::wake_signals::ACTIVATIONS_SEALED_MARKER
    ));
    for (producer, error) in [
        (
            "orphaned seal, substrate",
            ControllerError::from(SubstrateError::NodeSealed {
                message: "sandbox cannot be woken yet: its node is draining".to_owned(),
                orphaned: true,
            }),
        ),
        (
            "stop gate",
            ControllerError::node_draining_until_undrained(
                "sandbox cannot stop yet: retry once the node is undrained",
            ),
        ),
        (
            "rollback gate",
            crate::controllers::sandbox::lifecycle::drain_refusal(
                crate::controllers::sandbox::lifecycle::SandboxAction::Rollback,
                pplx_space_node_model::NodeDrain::V2 {
                    phase: pplx_space_node_drain::V2DrainPhase::Draining,
                },
                false,
                true,
            ),
        ),
        ("sealed node, worker", ControllerError::from(sealed_status)),
    ] {
        let message = error.to_string();
        let result = controller_error_result(&op, error);
        assert_eq!(result.state, OperationState::Queued, "{producer}");
        assert_eq!(
            result.requeue_reason,
            PublicOperationRequeueReason::TransientFailure,
            "{producer}"
        );
        assert!(
            !result.requeue_reason.preserves_retry_budget(),
            "{producer}"
        );
        assert_eq!(
            result.retry_after,
            Some(crate::controllers::NODE_DRAIN_RETRY_AFTER),
            "{producer}"
        );
        assert_eq!(
            result.terminal_error_code,
            Some(PublicErrorCode::ServiceUnavailable),
            "{producer}"
        );
        let terminal = result.terminal_error_json.expect("a carried error");
        assert_eq!(terminal["cause"], NODE_DRAINING_V2_CAUSE, "{producer}");
        assert_eq!(terminal["message"], message, "{producer}");
    }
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
        let result = controller_error_result(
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
        assert_eq!(error["cause"], NODE_DRAINING_V2_CAUSE, "{error}");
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
            tenant: Tenant::Unset,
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
    let executor = CreateSandboxOperationExecutor::new(db.pool.clone(), controller);

    let result = executor.execute(&operation).await;

    assert_eq!(result.state, OperationState::Queued);
    assert_eq!(result.terminal_error_code, None);
    assert!(result.retry_after.is_some());
}

#[test]
fn cluster_admission_429_is_marked_backpressure() {
    let op = claimed_create_operation();
    let err = ControllerError::rate_limited("cluster admission rate limited")
        .with_retry_after_header(std::time::Duration::from_secs(1))
        .with_retry_after_cause(ControllerRetryAfterCause::ClusterActivationAdmission);
    let result = controller_error_result(&op, err);
    assert_eq!(
        result.requeue_reason,
        PublicOperationRequeueReason::ActivationBackpressure
    );
}

/// Each activation-admission refusal requeues the create the way its kind
/// says: only the shared bucket is backpressure, and the capacity refusals
/// spend the transient-error budget. The hint is the admission's own.
#[test]
fn activation_rejection_kinds_requeue_as_their_kind_says() {
    use pplx_space_substrate::ActivationRejectionKind;
    let op = claimed_create_operation();
    let hint = std::time::Duration::from_secs(4);
    for (kind, reason) in [
        (
            ActivationRejectionKind::RateLimited,
            PublicOperationRequeueReason::ActivationBackpressure,
        ),
        (
            ActivationRejectionKind::EmptyCluster,
            PublicOperationRequeueReason::TransientFailure,
        ),
        (
            ActivationRejectionKind::NoFreeSlot,
            PublicOperationRequeueReason::TransientFailure,
        ),
        (
            ActivationRejectionKind::UnscheduledPodBacklog,
            PublicOperationRequeueReason::TransientFailure,
        ),
        (
            ActivationRejectionKind::LiveCap,
            PublicOperationRequeueReason::TransientFailure,
        ),
    ] {
        match kind {
            ActivationRejectionKind::RateLimited
            | ActivationRejectionKind::EmptyCluster
            | ActivationRejectionKind::NoFreeSlot
            | ActivationRejectionKind::UnscheduledPodBacklog
            | ActivationRejectionKind::LiveCap => {}
        }
        let result = controller_error_result(
            &op,
            kind.controller_error("refused".to_string(), Some(hint)),
        );
        assert_eq!(result.requeue_reason, reason, "{kind:?}");
        assert_eq!(result.retry_after, Some(hint), "{kind:?}");
    }
}

#[test]
fn controller_create_request_uses_public_contract_defaults() {
    let controller = controller_create_request(public_create_request(), None);

    assert_eq!(controller.name.as_deref(), Some("native-create"));
    assert_eq!(controller.runtime.as_deref(), Some("fc"));
    assert_eq!(controller.boot_mode, None);
    // The operation succeeds once the guest answers, or once it has waited
    // the Native create's bound for it.
    assert!(controller.wait_until_ready);
    assert_eq!(
        controller.command_ready_wait,
        Some(NATIVE_CREATE_COMMAND_READY_WAIT)
    );
    assert_eq!(controller.vcpu, Some(2));
    assert_eq!(controller.memory_mib, Some(1024));
    assert_eq!(controller.disk_mib, None);
    assert_eq!(
        controller
            .network_policy
            .as_ref()
            .map(pplx_space_net_common::NetworkPolicyV1::default_action),
        Some(pplx_space_net_common::EgressDefaultAction::Allow)
    );
    assert_eq!(
        controller.metadata.get("owner"),
        Some(&ControllerSandboxMetadataValue::String(
            "native".to_string()
        )),
    );
    assert_eq!(
        controller.metadata.get("attempt"),
        Some(&ControllerSandboxMetadataValue::Number(1)),
    );
    assert_eq!(
        controller.metadata.get("debug"),
        Some(&ControllerSandboxMetadataValue::Bool(true)),
    );
    // The public contract never pins a pool.
    assert_eq!(controller.node_pool, None);
}

#[test]
fn controller_create_request_threads_node_pool() {
    let pool = NodePoolName::parse("isolated-test-pool").unwrap();
    let controller = controller_create_request(public_create_request(), Some(pool.clone()));
    assert_eq!(controller.node_pool, Some(pool));
}

#[test]
fn create_operation_payload_is_wire_compatible_with_old_shape() {
    // Unpinned payloads must serialize byte-identically to a pre-placement
    // producer: no `node_pool` key at all, so old executors accept them.
    let unpinned = CreateSandboxOperationPayload {
        sandbox_id: PublicSandboxId::new(),
        request: public_create_request(),
        node_pool: None,
        federated_create: None,
        pool_claim: None,
        metric_client_id: None,
        requested_by_user_id: None,
        tenant: Tenant::Unset,
    };
    let value = serde_json::to_value(&unpinned).unwrap();
    assert!(
        value.get("node_pool").is_none(),
        "unpinned payload must omit node_pool: {value}"
    );
    assert!(
        value.get("metric_client_id").is_none(),
        "unattributed payload must remain readable by old executors: {value}"
    );

    // Even a null tenant_id is an unknown field to an older executor.
    assert!(value.get("tenant_id").is_none());
    for tenant in [serde_json::Value::Null, serde_json::json!(Uuid::now_v7())] {
        let mut tagged = value.clone();
        tagged["tenant_id"] = tenant;
        assert!(serde_json::from_value::<PreRequesterCreateOperationPayload>(tagged).is_err());
    }
    let roundtrip: CreateSandboxOperationPayload = serde_json::from_value(value).unwrap();
    assert!(roundtrip.tenant.is_unset());
    assert_eq!(roundtrip.node_pool, None);
    assert_eq!(roundtrip.metric_client_id, None);

    // Attributed, it round-trips, and an executor from before the field
    // refuses it, so producers write it only once every executor reads it.
    let attributed = CreateSandboxOperationPayload {
        metric_client_id: Some("test-client".to_owned()),
        ..unpinned
    };
    let attributed_value = serde_json::to_value(&attributed).unwrap();
    assert_eq!(
        attributed_value
            .get("metric_client_id")
            .and_then(|v| v.as_str()),
        Some("test-client")
    );
    let roundtrip: CreateSandboxOperationPayload =
        serde_json::from_value(attributed_value.clone()).unwrap();
    assert_eq!(roundtrip.metric_client_id.as_deref(), Some("test-client"));
    assert!(
        serde_json::from_value::<PreRequesterCreateOperationPayload>(attributed_value).is_err()
    );

    // A pin adds the key (rejected by an old deny_unknown_fields executor —
    // the consumer-first rollout precondition).
    let pinned = CreateSandboxOperationPayload {
        sandbox_id: PublicSandboxId::new(),
        request: public_create_request(),
        node_pool: Some(NodePoolName::parse("isolated-test-pool").unwrap()),
        federated_create: None,
        pool_claim: None,
        metric_client_id: None,
        requested_by_user_id: None,
        tenant: Tenant::Unset,
    };
    let pinned_value = serde_json::to_value(&pinned).unwrap();
    assert_eq!(
        pinned_value.get("node_pool").and_then(|v| v.as_str()),
        Some("isolated-test-pool")
    );
}

/// The create payload as executors from before `requested_by_user_id` parse
/// it.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
#[allow(dead_code)]
struct PreRequesterCreateOperationPayload {
    sandbox_id: PublicSandboxId,
    request: pplx_space_public_api::CreateSandboxRequest,
    #[serde(default)]
    node_pool: Option<NodePoolName>,
    #[serde(default)]
    federated_create: Option<crate::fork_operations::ForkFederatedCreateContext>,
    #[serde(default)]
    pool_claim: Option<CreateSandboxPoolClaim>,
}

#[test]
fn create_payload_without_a_requester_is_wire_compatible_with_old_shape() {
    let payload = |requested_by_user_id| CreateSandboxOperationPayload {
        sandbox_id: PublicSandboxId::new(),
        request: public_create_request(),
        node_pool: None,
        federated_create: None,
        pool_claim: None,
        metric_client_id: None,
        requested_by_user_id,
        tenant: Tenant::Unset,
    };

    // Unrecorded, an older executor parses the payload, and an old payload
    // parses here with no requester.
    let unrecorded = payload(None).into_json();
    assert!(
        unrecorded.get("requested_by_user_id").is_none(),
        "{unrecorded}"
    );
    serde_json::from_value::<PreRequesterCreateOperationPayload>(unrecorded.clone()).unwrap();
    let parsed: CreateSandboxOperationPayload = serde_json::from_value(unrecorded).unwrap();
    assert_eq!(parsed.requested_by_user_id, None);

    // Recorded, it round-trips, and an older executor refuses it: the
    // consumer-first precondition `ADMIN_CREATE_REQUESTED_BY_ENV` guards.
    let admin = UserId::new();
    let recorded = payload(Some(admin)).into_json();
    let parsed: CreateSandboxOperationPayload = serde_json::from_value(recorded.clone()).unwrap();
    assert_eq!(parsed.requested_by_user_id, Some(admin));
    assert!(serde_json::from_value::<PreRequesterCreateOperationPayload>(recorded).is_err());
}

/// The wake payload as executors from before `wake_activity` parse it.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
#[allow(dead_code)]
struct PreActivityLifecycleOperationPayload {
    sandbox_id: PublicSandboxId,
    action: SandboxLifecycleAction,
    #[serde(default)]
    rollback: Option<RollbackSandboxRequest>,
}

#[test]
fn wake_payload_without_an_activity_is_wire_compatible_with_old_shape() {
    let payload = |wake_activity| {
        SandboxLifecycleOperationPayload {
            sandbox_id: PublicSandboxId::new(),
            action: SandboxLifecycleAction::Wake,
            rollback: None,
            wake_activity,
            delete_if_idle: None,
        }
        .into_json()
    };

    // With the record off, an older executor parses the system's wake.
    let unrecorded = payload(None);
    assert_eq!(
        unrecorded.as_object().map(|object| object.len()),
        Some(2),
        "{unrecorded}"
    );
    serde_json::from_value::<PreActivityLifecycleOperationPayload>(unrecorded).unwrap();

    // An older API's wake parses here, recording no activity.
    let old = serde_json::json!({ "sandbox_id": PublicSandboxId::new(), "action": "wake" });
    let parsed: SandboxLifecycleOperationPayload = serde_json::from_value(old).unwrap();
    assert_eq!(parsed.wake_activity, None);

    // A recorded activity is a key an older executor rejects, so it waits
    // for every executor to read it (`IMPLICIT_WAKE_ACTIVITY_ENV`).
    for activity in [ImplicitWakeActivity::Command, ImplicitWakeActivity::Access] {
        let recorded = payload(Some(activity));
        let parsed: SandboxLifecycleOperationPayload =
            serde_json::from_value(recorded.clone()).unwrap();
        assert_eq!(parsed.wake_activity, Some(activity));
        assert!(serde_json::from_value::<PreActivityLifecycleOperationPayload>(recorded).is_err());
    }
}

#[test]
fn controller_update_request_preserves_legacy_queued_guest_config_patch() {
    let wire = serde_json::json!({
        "sandbox_id": PublicSandboxId::new().to_string(),
        "request": {
            "metadata": null,
            "resources": null,
            "network_policy": null,
            "auto_lifecycle": null
        },
        "guest_config": {
            "access": {
                "privilege_elevation": {
                    "mode": "set",
                    "value": "disabled"
                }
            }
        }
    });
    let payload: UpdateSandboxOperationPayload = serde_json::from_value(wire).unwrap();
    let controller = controller_update_request(payload.request, payload.legacy_guest_config);
    assert_eq!(
        controller
            .guest_config
            .and_then(|gc| gc.access)
            .and_then(|a| a.privilege_elevation),
        Some(pplx_space_guest_config::SettingPatch::Set {
            value: pplx_space_guest_config::PrivilegeElevation::Disabled,
            timeout: None,
        })
    );
}

#[test]
fn controller_update_request_uses_public_contract_fields() {
    let controller = controller_update_request(public_update_request(), None);

    assert_eq!(controller.vcpu, Some(4));
    assert_eq!(controller.memory_mib, Some(2048));
    assert_eq!(controller.pids_max, None);
    match controller.network_policy.as_ref() {
        Some(ControllerSandboxNetworkPolicyPatch::Set { policy }) => {
            assert_eq!(
                policy.default_action(),
                pplx_space_net_common::EgressDefaultAction::Deny
            );
        }
        Some(ControllerSandboxNetworkPolicyPatch::InheritTemplateDefault) | None => {
            panic!("expected network policy set patch")
        }
    }
    assert_eq!(
        controller
            .metadata
            .as_ref()
            .and_then(|metadata| metadata.get("owner")),
        Some(&ControllerSandboxMetadataValue::String(
            "updated".to_string()
        )),
    );
}

#[test]
fn lifecycle_projection_hides_internal_started_label() {
    assert_eq!(
        public_lifecycle_state("started").unwrap(),
        SandboxLifecycleState::Running,
    );
    assert_eq!(
        public_lifecycle_state("checkpointing").unwrap(),
        SandboxLifecycleState::Suspending,
    );
    assert_eq!(
        public_lifecycle_state("creating").unwrap(),
        SandboxLifecycleState::Creating,
    );
    public_lifecycle_state("renamed").unwrap_err();
}

#[test]
fn completed_lifecycle_target_state_accepts_idempotent_targets() {
    assert_eq!(
        completed_lifecycle_target_state(
            SandboxLifecycleAction::Start,
            SandboxLifecycleState::Running
        ),
        Some(SandboxLifecycleState::Running),
    );
    assert_eq!(
        completed_lifecycle_target_state(
            SandboxLifecycleAction::Wake,
            SandboxLifecycleState::Running
        ),
        Some(SandboxLifecycleState::Running),
    );
    assert_eq!(
        completed_lifecycle_target_state(
            SandboxLifecycleAction::Resume,
            SandboxLifecycleState::Running
        ),
        Some(SandboxLifecycleState::Running),
    );
    assert_eq!(
        completed_lifecycle_target_state(
            SandboxLifecycleAction::Restore,
            SandboxLifecycleState::Running
        ),
        Some(SandboxLifecycleState::Running),
    );
    assert_eq!(
        completed_lifecycle_target_state(
            SandboxLifecycleAction::Pause,
            SandboxLifecycleState::Paused
        ),
        Some(SandboxLifecycleState::Paused),
    );
    assert_eq!(
        completed_lifecycle_target_state(
            SandboxLifecycleAction::Suspend,
            SandboxLifecycleState::Suspended
        ),
        Some(SandboxLifecycleState::Suspended),
    );
    assert_eq!(
        completed_lifecycle_target_state(
            SandboxLifecycleAction::Stop,
            SandboxLifecycleState::Stopped
        ),
        Some(SandboxLifecycleState::Stopped),
    );
    assert_eq!(
        completed_lifecycle_target_state(
            SandboxLifecycleAction::Kill,
            SandboxLifecycleState::Stopped
        ),
        Some(SandboxLifecycleState::Stopped),
    );
}

#[test]
fn firecracker_snapshot_restore_incompatibility_is_terminal() {
    let operation = claimed_create_operation();
    let error = ControllerError::internal(
        "node-api start error: code: 'Internal error', message: \
         \"load snapshot failed: Firecracker API PUT /snapshot/load: 400 Bad Request - \
         {\\\"fault_message\\\":\\\"Load snapshot error: Failed to restore from snapshot: \
         Failed to build microVM from snapshot: Failed to restore vCPUs: \
         Failed to run action on vcpu: Failed to set KVM vcpu xcrs: \
         Invalid argument (os error 22)\\\"}\"",
    );

    let result = controller_error_result(&operation, error);

    assert_eq!(result.state, OperationState::Failed);
    assert_eq!(
        result.terminal_error_code,
        Some(PublicErrorCode::FailedPrecondition)
    );
    assert_eq!(result.retry_after, None);
}

#[test]
fn create_precondition_is_terminal_with_controller_evidence() {
    let operation = claimed_create_operation();
    let evidence = "federated service grant is required";
    let error = ControllerError::from(pplx_space_substrate::SubstrateError::FailedPrecondition {
        message: evidence.to_string(),
    });

    let result = controller_error_result(&operation, error);

    assert_eq!(result.state, OperationState::Failed);
    assert_eq!(
        result.terminal_error_code,
        Some(PublicErrorCode::FailedPrecondition)
    );
    assert_eq!(result.retry_after, None);
    assert_eq!(
        result
            .terminal_error_json
            .as_ref()
            .and_then(|error| error.get("message"))
            .and_then(serde_json::Value::as_str),
        Some(evidence)
    );
}

/// A template release miss fails the create with a template-specific code and
/// a reason per cause; any other not-found keeps the generic dependency answer.
#[test]
fn create_from_a_template_with_no_release_fails_with_its_own_reason() {
    use pplx_space_substrate::controller_error::TemplateReleaseMiss;
    let operation = claimed_create_operation();
    let message = "no release found for template 'synthetic' runtime 'fc' tag 'latest'";
    for (error, code, progress, reason) in [
        (
            ControllerError::not_found(message)
                .with_template_release_miss(TemplateReleaseMiss::NoRelease),
            PublicErrorCode::FailedPrecondition,
            "template has no published release",
            Some(TEMPLATE_HAS_NO_RELEASE_REASON),
        ),
        (
            ControllerError::not_found(message)
                .with_template_release_miss(TemplateReleaseMiss::NoMatchingRelease),
            PublicErrorCode::FailedPrecondition,
            "no template release matches the requested tag or digest and runtime",
            Some(TEMPLATE_RELEASE_NOT_FOUND_REASON),
        ),
        (
            ControllerError::not_found(message),
            PublicErrorCode::NotFound,
            "sandbox create dependency was not found",
            None,
        ),
    ] {
        let result = controller_error_result(&operation, error);

        assert_eq!(result.state, OperationState::Failed);
        assert_eq!(result.terminal_error_code, Some(code));
        assert_eq!(result.progress_message, progress);
        let terminal = result.terminal_error_json.expect("terminal error");
        assert_eq!(terminal["message"], message);
        assert_eq!(terminal.get("reason").and_then(|r| r.as_str()), reason);
    }
}

#[test]
fn completed_lifecycle_target_state_rejects_active_transitions() {
    assert_eq!(
        completed_lifecycle_target_state(
            SandboxLifecycleAction::Start,
            SandboxLifecycleState::Stopped
        ),
        None,
    );
    assert_eq!(
        completed_lifecycle_target_state(
            SandboxLifecycleAction::Pause,
            SandboxLifecycleState::Running
        ),
        None,
    );
    assert_eq!(
        completed_lifecycle_target_state(
            SandboxLifecycleAction::Stop,
            SandboxLifecycleState::Suspended
        ),
        None,
    );
}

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
        guest_config: None,
        auto_lifecycle: None,
        idle_timeout: None,
        idle_action: None,
    }
}

fn public_update_request() -> PublicUpdateSandboxRequest {
    let mut metadata = BTreeMap::new();
    metadata.insert(
        "owner".to_string(),
        PublicSandboxMetadataValue::String("updated".to_string()),
    );

    PublicUpdateSandboxRequest {
        metadata: Some(metadata),
        resources: Some(PublicSandboxResources {
            vcpu: Some(4),
            memory_mib: Some(2048),
            disk_mib: None,
        }),
        network_policy: Some(PublicSandboxNetworkPolicyPatch::Set {
            policy: pplx_space_net_common::NetworkPolicyV1::deny_all(),
        }),
        auto_lifecycle: None,
    }
}

fn admitted_pool_claim() -> CreateSandboxPoolClaim {
    CreateSandboxPoolClaim {
        claim_id: Uuid::now_v7(),
        pool_slot_id: Uuid::now_v7(),
    }
}

#[test]
fn create_operation_payload_pool_claim_is_optional_on_the_wire() {
    // Without a claim the payload is byte-identical to today's: no key.
    let cold = CreateSandboxOperationPayload {
        sandbox_id: PublicSandboxId::new(),
        request: public_create_request(),
        node_pool: None,
        federated_create: None,
        pool_claim: None,
        metric_client_id: None,
        requested_by_user_id: None,
        tenant: Tenant::Unset,
    };
    let value = serde_json::to_value(&cold).unwrap();
    assert!(
        value.get("pool_claim").is_none(),
        "a payload without a claim must omit pool_claim: {value}"
    );

    // Payloads written before the field existed still parse, as cold creates.
    let mut old = value.clone();
    old.as_object_mut().unwrap().remove("pool_claim");
    let parsed: CreateSandboxOperationPayload = serde_json::from_value(old).unwrap();
    assert_eq!(parsed.pool_claim, None);

    // A claim round-trips exactly.
    let claim = admitted_pool_claim();
    let admitted = CreateSandboxOperationPayload {
        pool_claim: Some(claim),
        ..cold
    };
    let admitted_value = serde_json::to_value(&admitted).unwrap();
    assert_eq!(
        admitted_value["pool_claim"],
        serde_json::json!({
            "claim_id": claim.claim_id,
            "pool_slot_id": claim.pool_slot_id,
        })
    );
    let parsed: CreateSandboxOperationPayload = serde_json::from_value(admitted_value).unwrap();
    assert_eq!(parsed.pool_claim, Some(claim));

    // The claim object itself is closed, like the payload.
    let mut extended = serde_json::to_value(&admitted).unwrap();
    extended["pool_claim"]["unexpected"] = serde_json::json!(true);
    serde_json::from_value::<CreateSandboxOperationPayload>(extended).unwrap_err();
}

#[test]
fn pool_slot_release_wait_is_workflow_progress() {
    let op = claimed_create_operation();
    let err = ControllerError::service_unavailable("slot still held")
        .with_retry_after_header(std::time::Duration::from_secs(15))
        .with_retry_after_cause(ControllerRetryAfterCause::PoolSlotRelease);
    let result = controller_error_result(&op, err);
    assert_eq!(result.state, OperationState::Queued);
    assert_eq!(
        result.requeue_reason,
        PublicOperationRequeueReason::WorkflowProgress,
        "waiting for the pool to release a slot must not spend the retry budget"
    );
    assert_eq!(result.retry_after, Some(std::time::Duration::from_secs(15)));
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
    let executor =
        CreateSandboxOperationExecutor::new(db.pool.clone(), direct_sandbox_controller(&db.pool));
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
            delete_if_idle: None,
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
        direct_sandbox_controller(&db.pool),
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
                delete_if_idle: None,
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
            delete_if_idle: None,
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
            .is_some_and(|retry_after| retry_after >= SNAPSHOT_UPLOAD_RETRY_AFTER),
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
        direct_sandbox_controller(&db.pool),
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
        direct_sandbox_controller(&db.pool),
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
    let past_limit = SNAPSHOT_UPLOAD_WAIT_LIMIT.as_secs() + 60;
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
        direct_sandbox_controller(&db.pool),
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

#[tokio::test]
async fn already_completed_external_lifecycle_actions_stamp_only_stop_and_activation_timestamps()
-> TestResult {
    let db = pg_test_db().await?;
    let org_id = seed_org(&db.pool).await?;
    let user_id = seed_user(&db.pool, org_id).await?;
    let executor = SandboxLifecycleOperationExecutor::new(
        db.pool.clone(),
        direct_sandbox_controller(&db.pool),
    );

    let make_op = |sandbox_id: SandboxId,
                   api_product: ApiProduct,
                   action: SandboxLifecycleAction|
     -> TestResult<ClaimedPublicOperation> {
        Ok(ClaimedPublicOperation {
            kind: action.operation_kind(),
            payload: serde_json::to_value(SandboxLifecycleOperationPayload {
                sandbox_id: PublicSandboxId::from(sandbox_id),
                action,
                rollback: None,
                wake_activity: None,
                delete_if_idle: None,
            })?,
            ..claimed_delete_operation(sandbox_id, org_id, Some(user_id), api_product)
        })
    };

    // Repeated public and admin stop/kill on an already-stopped sandbox stamp
    // and monotonically advance last_external_stopped_at without setting
    // last_external_activated_at.
    let stopped_id = seed_sandbox(
        &db.pool,
        SandboxSeed {
            org_id,
            user_id,
            lifecycle: SandboxLifecycle::Stopped,
            placement: SeedSandboxPlacement::Unplaced,
        },
    )
    .await?;
    let initial = pplx_space_sandbox_store::get(&db.pool, stopped_id)
        .await?
        .expect("stopped sandbox exists");
    assert_eq!(initial.last_external_stopped_at, None);
    assert_eq!(initial.last_external_activated_at, None);

    let first_stop = executor
        .execute(&make_op(
            stopped_id,
            ApiProduct::Native,
            SandboxLifecycleAction::Stop,
        )?)
        .await;
    assert_eq!(
        first_stop.state,
        OperationState::Succeeded,
        "{first_stop:?}"
    );
    let after_first = pplx_space_sandbox_store::get(&db.pool, stopped_id)
        .await?
        .expect("stopped sandbox exists");
    let t1 = after_first
        .last_external_stopped_at
        .expect("already_completed native stop stamps last_external_stopped_at");
    assert_eq!(after_first.last_external_activated_at, None);

    tokio::time::sleep(Duration::from_millis(5)).await;
    let second_stop = executor
        .execute(&make_op(
            stopped_id,
            ApiProduct::Admin,
            SandboxLifecycleAction::Kill,
        )?)
        .await;
    assert_eq!(
        second_stop.state,
        OperationState::Succeeded,
        "{second_stop:?}"
    );
    let after_second = pplx_space_sandbox_store::get(&db.pool, stopped_id)
        .await?
        .expect("stopped sandbox exists");
    let t2 = after_second
        .last_external_stopped_at
        .expect("already_completed admin kill stamps last_external_stopped_at");
    assert!(
        t2 >= t1,
        "repeated stop must not move backward: {t1} -> {t2}"
    );
    assert_eq!(after_second.last_external_activated_at, None);

    // Already-running start/wake/restore stamp last_external_activated_at,
    // while already-running resume leaves both timestamps NULL.
    for (api_product, action, expects_activated) in [
        (ApiProduct::Native, SandboxLifecycleAction::Start, true),
        (ApiProduct::Admin, SandboxLifecycleAction::Wake, true),
        (ApiProduct::Native, SandboxLifecycleAction::Restore, true),
        (ApiProduct::Native, SandboxLifecycleAction::Resume, false),
    ] {
        let running_id = seed_sandbox(
            &db.pool,
            SandboxSeed {
                org_id,
                user_id,
                lifecycle: SandboxLifecycle::Started,
                placement: SeedSandboxPlacement::Unplaced,
            },
        )
        .await?;
        let res = executor
            .execute(&make_op(running_id, api_product, action)?)
            .await;
        assert_eq!(res.state, OperationState::Succeeded, "{action:?}: {res:?}");
        let row = pplx_space_sandbox_store::get(&db.pool, running_id)
            .await?
            .expect("running sandbox exists");
        assert_eq!(
            row.last_external_activated_at.is_some(),
            expects_activated,
            "{action:?} activated timestamp mismatch"
        );
        assert_eq!(
            row.last_external_stopped_at, None,
            "{action:?} must not set last_external_stopped_at"
        );
    }

    // Already-paused pause and already-suspended suspend leave both NULL.
    for (lifecycle, action) in [
        (SandboxLifecycle::Paused, SandboxLifecycleAction::Pause),
        (SandboxLifecycle::Suspended, SandboxLifecycleAction::Suspend),
    ] {
        let id = seed_sandbox(
            &db.pool,
            SandboxSeed {
                org_id,
                user_id,
                lifecycle,
                placement: SeedSandboxPlacement::Unplaced,
            },
        )
        .await?;
        let res = executor
            .execute(&make_op(id, ApiProduct::Native, action)?)
            .await;
        assert_eq!(res.state, OperationState::Succeeded, "{action:?}: {res:?}");
        let row = pplx_space_sandbox_store::get(&db.pool, id)
            .await?
            .expect("sandbox exists");
        assert_eq!(row.last_external_stopped_at, None);
        assert_eq!(row.last_external_activated_at, None);
    }
    Ok(())
}

#[tokio::test]
async fn external_lifecycle_executor_stamps_stop_and_activation_while_internal_controller_leaves_them_null()
-> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pg_test_db().await?;
    let org_id = seed_org(&db.pool).await?;
    let user_id = seed_user(&db.pool, org_id).await?;
    let node_id = NodeId::new();
    let worker = pplx_space_node_api_sim::SimWorkerHarness::builder(node_id.to_string())
        .with_internal_api()
        .start()
        .await?;
    use pplx_space_node_registration_store::direct::registry;
    registry::register_node(
        &db.pool,
        node_id,
        &registry::RegistryNodeWrite {
            address: Some("127.0.0.1"),
            role: pplx_space_node_model::NodeRole::Worker,
            managed_by: pplx_space_node_model::SubstrateKind::Space,
            state: Some("ready"),
            stamp_heartbeat: false,
        },
    )
    .await?;
    pplx_space_direct_store::nodes::register(
        &db.pool,
        node_id,
        &pplx_space_direct_store::nodes::NodeDirectWrite {
            name: None,
            node_api_endpoint: worker.endpoint(),
            metadata: &serde_json::json!({}),
        },
    )
    .await?;

    let controller = direct_sandbox_controller(&db.pool);
    let executor = SandboxLifecycleOperationExecutor::new(db.pool.clone(), controller.clone());

    let seed_direct_resident =
        |sandbox_id: SandboxId, lifecycle: SandboxLifecycle, sim_status: &str| {
            let pool = db.pool.clone();
            let state = worker.state().clone();
            let sim_status = sim_status.to_string();
            async move {
                sqlx::query(sql!(
                    "INSERT INTO sandboxes
                    (id, user_id, org_id, managed_by, lifecycle, placement,
                     active_node_id, template_id, network_policy_generation)
                 VALUES ($1, $2, $3, $4, $5, 'on_node', $6, 'tmpl-ext-ts', 1)"
                ))
                .bind(sandbox_id)
                .bind(user_id)
                .bind(org_id)
                .bind(pplx_space_node_model::SubstrateKind::Space)
                .bind(lifecycle.as_str())
                .bind(node_id)
                .execute(&pool)
                .await?;
                let mut rec = pplx_space_node_api_sim::SandboxRecord::new_creating(
                    sandbox_id.to_string(),
                    format!("sbx-{sandbox_id}"),
                    "firecracker".to_string(),
                    "tmpl-ext-ts".to_string(),
                    None,
                    false,
                );
                rec.status = sim_status;
                state.insert_new(rec).await?;
                Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
            }
        };

    let make_op = |sandbox_id: SandboxId,
                   api_product: ApiProduct,
                   action: SandboxLifecycleAction,
                   rollback: Option<RollbackSandboxRequest>|
     -> TestResult<ClaimedPublicOperation> {
        Ok(ClaimedPublicOperation {
            kind: action.operation_kind(),
            payload: serde_json::to_value(SandboxLifecycleOperationPayload {
                sandbox_id: PublicSandboxId::from(sandbox_id),
                action,
                rollback,
                wake_activity: None,
                delete_if_idle: None,
            })?,
            ..claimed_delete_operation(sandbox_id, org_id, Some(user_id), api_product)
        })
    };

    // 1. Internal controller stop & start (used by drain / campaign / internal
    // paths) must leave both external timestamps NULL.
    let internal_id = SandboxId::new();
    seed_direct_resident(
        internal_id,
        SandboxLifecycle::Started,
        pplx_space_node_api_sim::state::status::RUNNING,
    )
    .await?;
    let internal_db = Db::from(db.pool.clone());
    controller
        .action(
            &internal_db,
            internal_id,
            None,
            SandboxApiMetricIdentity::native("stop"),
            SandboxAction::Stop,
            None,
            pplx_space_substrate::ActivationClient::Inherit,
        )
        .await?;
    controller
        .action(
            &internal_db,
            internal_id,
            None,
            SandboxApiMetricIdentity::native("start"),
            SandboxAction::Start,
            None,
            pplx_space_substrate::ActivationClient::Inherit,
        )
        .await?;
    let internal_row = pplx_space_sandbox_store::get(&db.pool, internal_id)
        .await?
        .expect("internal sandbox exists");
    assert_eq!(internal_row.last_external_stopped_at, None);
    assert_eq!(internal_row.last_external_activated_at, None);

    // 2. Public Stop -> stamps last_external_stopped_at; Admin Start -> stamps
    // last_external_activated_at; Public Suspend -> leaves both unchanged.
    let lifecycle_id = SandboxId::new();
    seed_direct_resident(
        lifecycle_id,
        SandboxLifecycle::Started,
        pplx_space_node_api_sim::state::status::RUNNING,
    )
    .await?;
    let stop_res = executor
        .execute(&make_op(
            lifecycle_id,
            ApiProduct::Native,
            SandboxLifecycleAction::Stop,
            None,
        )?)
        .await;
    assert_eq!(stop_res.state, OperationState::Succeeded, "{stop_res:?}");
    let after_stop = pplx_space_sandbox_store::get(&db.pool, lifecycle_id)
        .await?
        .expect("sandbox exists");
    let stopped_ts = after_stop
        .last_external_stopped_at
        .expect("public stop stamps last_external_stopped_at");
    assert_eq!(after_stop.last_external_activated_at, None);

    let start_res = executor
        .execute(&make_op(
            lifecycle_id,
            ApiProduct::Admin,
            SandboxLifecycleAction::Start,
            None,
        )?)
        .await;
    assert_eq!(start_res.state, OperationState::Succeeded, "{start_res:?}");
    let after_start = pplx_space_sandbox_store::get(&db.pool, lifecycle_id)
        .await?
        .expect("sandbox exists");
    let activated_ts = after_start
        .last_external_activated_at
        .expect("admin start stamps last_external_activated_at");
    assert_eq!(after_start.last_external_stopped_at, Some(stopped_ts));

    let suspend_res = executor
        .execute(&make_op(
            lifecycle_id,
            ApiProduct::Native,
            SandboxLifecycleAction::Suspend,
            None,
        )?)
        .await;
    assert_eq!(
        suspend_res.state,
        OperationState::Succeeded,
        "{suspend_res:?}"
    );
    let after_suspend = pplx_space_sandbox_store::get(&db.pool, lifecycle_id)
        .await?
        .expect("sandbox exists");
    assert_eq!(after_suspend.last_external_stopped_at, Some(stopped_ts));
    assert_eq!(after_suspend.last_external_activated_at, Some(activated_ts));

    // 3. Public Kill advances last_external_stopped_at; Admin Wake advances
    // last_external_activated_at.
    tokio::time::sleep(Duration::from_millis(5)).await;
    let wake_res = executor
        .execute(&make_op(
            lifecycle_id,
            ApiProduct::Admin,
            SandboxLifecycleAction::Wake,
            None,
        )?)
        .await;
    assert_eq!(wake_res.state, OperationState::Succeeded, "{wake_res:?}");
    let after_wake = pplx_space_sandbox_store::get(&db.pool, lifecycle_id)
        .await?
        .expect("sandbox exists");
    let woken_ts = after_wake
        .last_external_activated_at
        .expect("admin wake stamps last_external_activated_at");
    assert!(woken_ts >= activated_ts);
    assert_eq!(after_wake.last_external_stopped_at, Some(stopped_ts));

    tokio::time::sleep(Duration::from_millis(5)).await;
    let kill_res = executor
        .execute(&make_op(
            lifecycle_id,
            ApiProduct::Native,
            SandboxLifecycleAction::Kill,
            None,
        )?)
        .await;
    assert_eq!(kill_res.state, OperationState::Succeeded, "{kill_res:?}");
    let after_kill = pplx_space_sandbox_store::get(&db.pool, lifecycle_id)
        .await?
        .expect("sandbox exists");
    let killed_ts = after_kill
        .last_external_stopped_at
        .expect("public kill stamps last_external_stopped_at");
    assert!(killed_ts >= stopped_ts);
    assert_eq!(after_kill.last_external_activated_at, Some(woken_ts));

    // 4. Rollback classification + Postgres write for auto_restart=false
    // (stopped) vs auto_restart=true (activated).
    for auto_restart in [false, true] {
        let rb_id = SandboxId::new();
        seed_direct_resident(
            rb_id,
            SandboxLifecycle::Stopped,
            pplx_space_node_api_sim::state::status::STOPPED,
        )
        .await?;
        let ts_kind = external_lifecycle_timestamp_for_action(
            SandboxLifecycleAction::Rollback,
            Some(auto_restart),
        );
        assert_eq!(
            ts_kind,
            Some(if auto_restart {
                ExternalLifecycleTimestamp::Activated
            } else {
                ExternalLifecycleTimestamp::Stopped
            })
        );
        record_external_lifecycle_timestamp(&Db::from(db.pool.clone()), rb_id, ts_kind).await?;
        let row = pplx_space_sandbox_store::get(&db.pool, rb_id)
            .await?
            .expect("rollback sandbox exists");
        if auto_restart {
            assert!(row.last_external_activated_at.is_some());
            assert_eq!(row.last_external_stopped_at, None);
        } else {
            assert!(row.last_external_stopped_at.is_some());
            assert_eq!(row.last_external_activated_at, None);
        }
    }

    // 5. Rollback replay-safety guards:
    //    - auto_restart=true stamps last_external_activated_at BEFORE
    //      controller.rollback runs (visible even when SimWorker returns
    //      Unimplemented), and a DB failure during that pre-dispatch write
    //      aborts before controller.rollback is reached.
    //    - auto_restart=false post-rollback stop recording never returns an
    //      error on a transient DB failure so an acknowledged rollback is
    //      never requeued/replayed.
    let rb_pre_id = SandboxId::new();
    seed_direct_resident(
        rb_pre_id,
        SandboxLifecycle::Started,
        pplx_space_node_api_sim::state::status::RUNNING,
    )
    .await?;
    let rb_op = make_op(
        rb_pre_id,
        ApiProduct::Native,
        SandboxLifecycleAction::Rollback,
        Some(RollbackSandboxRequest {
            snapshot_name: "snap-1".to_string(),
            auto_restart: true,
        }),
    )?;
    let rb_res = executor.execute(&rb_op).await;
    assert!(
        rb_res
            .progress_message
            .contains("not implemented by simulated node-api"),
        "expected rollback to reach SimWorker: {rb_res:?}"
    );
    let after_rb_pre = pplx_space_sandbox_store::get(&db.pool, rb_pre_id)
        .await?
        .expect("rollback sandbox exists");
    assert!(
        after_rb_pre.last_external_activated_at.is_some(),
        "auto_restart rollback must stamp last_external_activated_at before controller dispatch"
    );

    sqlx::raw_sql(
        r#"
        CREATE OR REPLACE FUNCTION fail_external_lifecycle_ts_update() RETURNS trigger AS $$
        BEGIN
            IF NEW.last_external_stopped_at IS DISTINCT FROM OLD.last_external_stopped_at
                OR NEW.last_external_activated_at IS DISTINCT FROM OLD.last_external_activated_at
            THEN
                RAISE EXCEPTION 'injected timestamp write failure';
            END IF;
            RETURN NEW;
        END;
        $$ LANGUAGE plpgsql;
        CREATE TRIGGER trg_fail_external_lifecycle_ts
        BEFORE UPDATE ON sandboxes
        FOR EACH ROW EXECUTE FUNCTION fail_external_lifecycle_ts_update();
        "#,
    )
    .execute(&db.pool)
    .await?;

    let rb_fail_id = SandboxId::new();
    seed_direct_resident(
        rb_fail_id,
        SandboxLifecycle::Started,
        pplx_space_node_api_sim::state::status::RUNNING,
    )
    .await?;
    let rb_fail_op = make_op(
        rb_fail_id,
        ApiProduct::Native,
        SandboxLifecycleAction::Rollback,
        Some(RollbackSandboxRequest {
            snapshot_name: "snap-2".to_string(),
            auto_restart: true,
        }),
    )?;
    let rb_fail_res = executor.execute(&rb_fail_op).await;
    assert_eq!(
        rb_fail_res.state,
        OperationState::Queued,
        "pre-dispatch DB error must retry before controller.rollback runs: {rb_fail_res:?}"
    );
    assert!(
        !rb_fail_res
            .progress_message
            .contains("not implemented by simulated node-api"),
        "pre-dispatch DB error must abort before reaching SimWorker::rollback_sandbox: {rb_fail_res:?}"
    );
    // Post-rollback stop stamp swallows the injected DB failure without
    // returning an error (preventing requeue/replay after rollback succeeded).
    record_post_rollback_stop_timestamp(&Db::from(db.pool.clone()), rb_fail_id).await;
    let after_post_rb_fail = pplx_space_sandbox_store::get(&db.pool, rb_fail_id)
        .await?
        .expect("rollback sandbox exists");
    assert_eq!(after_post_rb_fail.last_external_stopped_at, None);

    sqlx::raw_sql("DROP TRIGGER trg_fail_external_lifecycle_ts ON sandboxes;")
        .execute(&db.pool)
        .await?;
    Ok(())
}

#[derive(Clone, Copy)]
enum AfterTheAck {
    /// Every read of a whole sandbox fails: it reads the owner too.
    SandboxReads,
    /// Every write of the sandbox's route fails.
    Route,
    /// The row reads fine and says the sandbox is stopped.
    RowStopped,
    /// The row reads fine and says the sandbox is started.
    RowStarted,
    /// The row is gone.
    RowGone,
    /// The row is kept and marks the sandbox deleted.
    RowTombstoned,
}

impl AfterTheAck {
    fn statements(self) -> Vec<&'static str> {
        match self {
            Self::SandboxReads => {
                vec![sql!("ALTER TABLE users RENAME TO users_unreadable")]
            }
            Self::RowStopped => vec![sql!("UPDATE sandboxes SET lifecycle = 'stopped'")],
            Self::RowStarted => vec![sql!("UPDATE sandboxes SET lifecycle = 'started'")],
            Self::RowGone => vec![sql!("DELETE FROM sandboxes")],
            Self::RowTombstoned => vec![sql!("UPDATE sandboxes SET lifecycle = 'deleted'")],
            Self::Route => vec![
                sql!(
                    "CREATE FUNCTION refuse_route() RETURNS trigger LANGUAGE plpgsql
                     AS $$ BEGIN RAISE EXCEPTION 'route write refused'; END $$"
                ),
                sql!(
                    "CREATE TRIGGER refuse_route BEFORE INSERT OR UPDATE
                     ON sandbox_direct_route_identities
                     FOR EACH ROW EXECUTE FUNCTION refuse_route()"
                ),
            ],
        }
    }
}

/// A rollback the node has acknowledged is done. If the sandbox cannot be read
/// back, a failed operation would have it rolled back a second time. A route that
/// cannot be written is different: nothing else repairs it, so the rollback is
/// not done and is asked for again. A row that can be read says the state, even
/// when it is not the one asked for; a row that is gone or a tombstone says deleted. Only when
/// the read fails is the state the one asked for.
#[rstest::rstest]
#[case::left_stopped(false, AfterTheAck::SandboxReads, Some("stopped"))]
#[case::restarted(true, AfterTheAck::SandboxReads, Some("running"))]
#[case::route_not_written(true, AfterTheAck::Route, None)]
#[case::row_stopped_meanwhile(true, AfterTheAck::RowStopped, Some("stopped"))]
#[case::row_started_meanwhile(false, AfterTheAck::RowStarted, Some("running"))]
#[case::row_gone_meanwhile(false, AfterTheAck::RowGone, Some("deleted"))]
#[case::row_gone_while_restarting(true, AfterTheAck::RowGone, None)]
#[case::row_tombstoned_meanwhile(false, AfterTheAck::RowTombstoned, Some("deleted"))]
#[tokio::test]
async fn an_acknowledged_rollback_succeeds_with_the_rows_state_or_else_the_asked_one(
    #[case] auto_restart: bool,
    #[case] broken: AfterTheAck,
    #[case] state: Option<&str>,
) -> TestResult {
    use pplx_space_node_api_sim::scripted_worker::{
        ScriptedReply, ScriptedWorkerConfig, start_scripted_worker,
    };
    use pplx_space_sbx_mgr_client::proto::RollbackResponse;

    if !pplx_space_test_env::enter_test_process(&[
        (
            "SPACE_INTERNAL_RPC_INSECURE_DEV",
            Some(std::ffi::OsStr::new("true")),
        ),
        (
            "SPACE_INTERNAL_TOKEN",
            Some(std::ffi::OsStr::new("synthetic-rollback-token")),
        ),
    ]) {
        return Ok(());
    }
    let db = pg_test_db().await?;
    let org_id = seed_org(&db.pool).await?;
    let user_id = seed_user(&db.pool, org_id).await?;
    let sandbox_id = SandboxId::new();
    let node = NodeId::new();
    let route = |generation: u64| pplx_space_sbx_mgr_client::proto::SpaceApiRouteIdentity {
        sandbox_id: None,
        route_generation: Some(generation),
        current_node_id: Some(node.to_string()),
        substrate_kind: pplx_space_sbx_mgr_client::proto::SandboxSubstrateKind::Direct as i32,
        execution_generation: Some(generation as i64),
        activation_attempt_id: Some(uuid::Uuid::now_v7().to_string()),
        pod_uid: None,
    };

    let mut config = ScriptedWorkerConfig::new([(
        "WorkerApi/RollbackSandbox",
        ScriptedReply::message(&RollbackResponse {
            sandbox_id: sandbox_id.to_string(),
            rolled_back_to: "before".to_owned(),
            route_identity: matches!(broken, AfterTheAck::Route).then(|| route(10)),
        }),
    )]);
    let pool = db.pool.clone();
    let broke = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    config.observers.insert(
        "WorkerApi/RollbackSandbox",
        std::sync::Arc::new(move || {
            let pool = pool.clone();
            let broke = broke.clone();
            Box::pin(async move {
                if broke.swap(true, std::sync::atomic::Ordering::SeqCst) {
                    return;
                }
                for statement in broken.statements() {
                    sqlx::query(statement)
                        .execute(&pool)
                        .await
                        .expect("the database breaks");
                }
            })
        }),
    );
    let worker = start_scripted_worker(config)
        .await
        .map_err(|error| error.to_string())?;

    pplx_space_node_registration_store::direct::registry::register_node(
        &db.pool,
        node,
        &pplx_space_node_registration_store::direct::registry::RegistryNodeWrite {
            address: Some("127.0.0.1"),
            role: pplx_space_node_model::NodeRole::Worker,
            managed_by: pplx_space_node_model::NodeManagedBy::Space,
            state: Some("registered"),
            stamp_heartbeat: false,
        },
    )
    .await?;
    pplx_space_direct_store::nodes::register(
        &db.pool,
        node,
        &pplx_space_direct_store::nodes::NodeDirectWrite {
            name: None,
            node_api_endpoint: &format!("http://127.0.0.1:{}", worker.port),
            metadata: &serde_json::json!({}),
        },
    )
    .await?;
    crate::test_support::seed_sandbox(
        &db.pool,
        crate::test_support::SandboxSeed {
            managed_by: pplx_space_node_model::SubstrateKind::Space,
            placement: crate::test_support::SeedPlacement::OnNode(Some(node)),
            ..crate::test_support::SandboxSeed::new(
                sandbox_id,
                user_id,
                org_id,
                SandboxLifecycle::Started,
            )
        },
    )
    .await?;
    if matches!(broken, AfterTheAck::Route) {
        // A restart reserves its route from the one the sandbox has now.
        sqlx::query(sql!(
            "INSERT INTO sandbox_direct_route_identities (
                 sandbox_id, route_generation, current_node_id, substrate_kind,
                 execution_generation, activation_attempt_id, updated_at
             )
             VALUES ($1, 1, $2, 'space', 1, $3, NOW())"
        ))
        .bind(sandbox_id.as_uuid())
        .bind(node.as_uuid())
        .bind(uuid::Uuid::now_v7())
        .execute(&db.pool)
        .await?;
    }
    let executor = SandboxLifecycleOperationExecutor::new(
        db.pool.clone(),
        direct_sandbox_controller(&db.pool),
    );
    let operation = ClaimedPublicOperation {
        kind: OperationKind::RollbackSandbox,
        payload: serde_json::to_value(SandboxLifecycleOperationPayload {
            sandbox_id: PublicSandboxId::from(sandbox_id),
            action: SandboxLifecycleAction::Rollback,
            rollback: Some(RollbackSandboxRequest {
                snapshot_name: "before".to_owned(),
                auto_restart,
            }),
            wake_activity: None,
            delete_if_idle: None,
        })?,
        ..claimed_delete_operation(sandbox_id, org_id, Some(user_id), ApiProduct::Native)
    };

    let result = executor.execute(&operation).await;

    assert_eq!(worker.received("WorkerApi/RollbackSandbox").len(), 1);
    let Some(state) = state else {
        assert_eq!(result.state, OperationState::Queued, "{result:?}");
        if matches!(broken, AfterTheAck::RowGone) {
            // The route write finds no row. Asked again, there is no sandbox.
            assert_eq!(result.retry_after, Some(std::time::Duration::from_secs(5)));
            assert!(
                result
                    .progress_message
                    .contains("not assigned to an active worker node"),
                "{result:?}"
            );
            let again = executor.execute(&operation).await;
            assert_eq!(again.state, OperationState::Failed, "{again:?}");
            assert_eq!(again.progress_message, "sandbox not found", "{again:?}");
            assert_eq!(worker.received("WorkerApi/RollbackSandbox").len(), 1);
            return Ok(());
        }
        // Once the route can be written again, asking again ends it.
        sqlx::query(sql!(
            "DROP TRIGGER refuse_route ON sandbox_direct_route_identities"
        ))
        .execute(&db.pool)
        .await?;
        let again = executor.execute(&operation).await;
        assert_eq!(again.state, OperationState::Succeeded, "{again:?}");
        assert_eq!(worker.received("WorkerApi/RollbackSandbox").len(), 2);
        return Ok(());
    };
    assert_eq!(result.state, OperationState::Succeeded, "{result:?}");
    let body = result
        .result_json
        .ok_or("a succeeded operation records its result")?;
    assert_eq!(body["state"], state, "{body}");
    Ok(())
}
