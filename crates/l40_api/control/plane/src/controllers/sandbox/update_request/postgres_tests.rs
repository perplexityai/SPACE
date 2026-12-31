//! End-to-end coverage for the PATCH update path: an `UpdateSandboxRequest`
//! through `SandboxController::update`, into the sandbox store's
//! `update_desired_state`, and back out through the api's read path.
//!
//! Scope note: this file exercises only the `metadata` branch. The resources
//! branch calls `control_runtime_client` and drives the guest before it
//! persists, so it needs a live runtime or a substrate mock — its column
//! behaviour is covered at the store verb instead, and its vCPU allocation
//! across a cold restart in the `kubernetes` submodule, against a simulated
//! worker. The `auto_lifecycle` and `network_policy` branches are not
//! exercised here or in the `kubernetes` submodule.

use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_store::{SandboxMetadata, SandboxMetadataValue};
use sqlx::PgPool;

use super::*;
use crate::controllers::sandbox::updates::postgres_tests::{
    direct_sandbox_controller, insert_actor, update_path_create,
};
use crate::models::User;
use pplx_space_db_test_fixtures::pg_test_db;
use pplx_space_test_env::TestResult;

/// Insert the update path's Kubernetes sandbox as a warm-pool adoption does,
/// `paused` and `on_node` with `node` (if any) as its active and target node,
/// and resume it to `started`.
async fn seed_started(
    pool: &PgPool,
    actor: &User,
    node: Option<pplx_space_accounts::NodeId>,
    resources: (i32, i32),
) -> TestResult<SandboxId> {
    let id = SandboxId::new();
    sandbox_store::insert_pooled(
        &mut *pool.acquire().await?,
        &update_path_create(
            id,
            actor,
            "k8s",
            resources,
            &AutoLifecyclePolicy::disabled(),
        ),
        node,
    )
    .await?;
    if !sandbox_store::action_stamp::stamp_action_lifecycle(
        pool,
        id,
        sandbox_store::action_stamp::ActionStamp::Resume,
    )
    .await?
    {
        return Err("the paused row takes the resume stamp".into());
    }
    Ok(id)
}

/// Seed a `started` Kubernetes sandbox whose pod was torn down, so it is
/// unplaced, and return it as the controller sees it.
async fn seed_sandbox(pool: &PgPool, actor: &User) -> TestResult<Sandbox> {
    let id = seed_started(pool, actor, None, (2, 512)).await?;
    if !sandbox_store::pod_tracking::unplace_after_pod_teardown(&mut *pool.acquire().await?, id)
        .await?
    {
        return Err("the started row is unplaced after its pod teardown".into());
    }
    Ok(fetch_sandbox(pool, id)
        .await?
        .expect("seeded sandbox must be readable"))
}

fn metadata_request(metadata: Option<SandboxMetadata>) -> UpdateSandboxRequest {
    UpdateSandboxRequest {
        metadata,
        vcpu: None,
        memory_mib: None,
        pids_max: None,
        auto_lifecycle: None,
        network_policy: None,
        guest_config: None,
    }
}

#[cfg(feature = "kubernetes")]
mod kubernetes;

/// The whole path: request in, row written, and the value visible through
/// the api's own read. Every metadata value variant is exercised, because
/// the document is an untagged enum and this is the layer where a number or
/// boolean would silently become a string.
#[tokio::test(flavor = "current_thread")]
async fn update_persists_metadata_and_reads_it_back() -> TestResult {
    let db = pg_test_db().await?;
    let actor = insert_actor(&db.pool).await?;
    let sandbox = seed_sandbox(&db.pool, &actor).await?;
    let controller = direct_sandbox_controller(&db.pool);

    let metadata: SandboxMetadata = [
        (
            "team".to_string(),
            SandboxMetadataValue::String("core".to_string()),
        ),
        ("retries".to_string(), SandboxMetadataValue::Number(3)),
        ("pinned".to_string(), SandboxMetadataValue::Bool(true)),
    ]
    .into_iter()
    .collect();

    let generation = controller
        .update(
            &Db::from(db.pool.clone()),
            &sandbox,
            sandbox.id,
            metadata_request(Some(metadata.clone())),
            None,
        )
        .await?;
    assert!(
        generation.is_none(),
        "a metadata-only patch must not touch the network policy generation"
    );

    let reread = fetch_sandbox(&db.pool, sandbox.id)
        .await?
        .expect("sandbox still present");
    assert_eq!(reread.metadata, metadata);
    // The patch names metadata only; the seeded resources must not move.
    assert_eq!(reread.vcpu, Some(2));
    assert_eq!(reread.memory_mib, Some(512));
    Ok(())
}

/// An empty request writes nothing at all — no branch of `update` runs.
#[tokio::test(flavor = "current_thread")]
async fn update_with_no_fields_leaves_the_row_alone() -> TestResult {
    let db = pg_test_db().await?;
    let actor = insert_actor(&db.pool).await?;
    let sandbox = seed_sandbox(&db.pool, &actor).await?;
    let controller = direct_sandbox_controller(&db.pool);

    let before = fetch_sandbox(&db.pool, sandbox.id).await?.expect("present");
    controller
        .update(
            &Db::from(db.pool.clone()),
            &sandbox,
            sandbox.id,
            metadata_request(None),
            None,
        )
        .await?;

    let after = fetch_sandbox(&db.pool, sandbox.id).await?.expect("present");
    assert_eq!(after.metadata, before.metadata);
    assert_eq!(after.vcpu, before.vcpu);
    assert_eq!(after.memory_mib, before.memory_mib);
    assert_eq!(
        after.updated_at, before.updated_at,
        "a request with no fields must not stamp updated_at"
    );
    Ok(())
}

/// The `updated_at` behaviour change, asserted at the layer callers see.
/// The replaced inline SQL wrote `updated_at = NOW()`, which made
/// `sandboxes_set_updated_at` return early and stamp the row even when the
/// document was identical. Leaving the column to the trigger means an
/// idempotent PATCH no longer moves it, while a real edit still does.
#[tokio::test(flavor = "current_thread")]
async fn update_metadata_bumps_updated_at_only_on_a_real_change() -> TestResult {
    let db = pg_test_db().await?;
    let actor = insert_actor(&db.pool).await?;
    let sandbox = seed_sandbox(&db.pool, &actor).await?;
    let controller = direct_sandbox_controller(&db.pool);

    let metadata: SandboxMetadata = [(
        "team".to_string(),
        SandboxMetadataValue::String("core".to_string()),
    )]
    .into_iter()
    .collect();

    controller
        .update(
            &Db::from(db.pool.clone()),
            &sandbox,
            sandbox.id,
            metadata_request(Some(metadata.clone())),
            None,
        )
        .await?;
    let first = fetch_sandbox(&db.pool, sandbox.id).await?.expect("present");

    // Same document again.
    controller
        .update(
            &Db::from(db.pool.clone()),
            &sandbox,
            sandbox.id,
            metadata_request(Some(metadata)),
            None,
        )
        .await?;
    let repeated = fetch_sandbox(&db.pool, sandbox.id).await?.expect("present");
    assert_eq!(
        repeated.updated_at, first.updated_at,
        "an idempotent PATCH must not bump updated_at"
    );

    // A genuine edit.
    let changed: SandboxMetadata = [(
        "team".to_string(),
        SandboxMetadataValue::String("platform".to_string()),
    )]
    .into_iter()
    .collect();
    controller
        .update(
            &Db::from(db.pool.clone()),
            &sandbox,
            sandbox.id,
            metadata_request(Some(changed)),
            None,
        )
        .await?;
    let edited = fetch_sandbox(&db.pool, sandbox.id).await?.expect("present");
    assert!(
        edited.updated_at > first.updated_at,
        "a real change must bump updated_at"
    );
    Ok(())
}

/// Metadata replaces wholesale rather than merging, and an empty document is
/// a value a caller can actually write.
#[tokio::test(flavor = "current_thread")]
async fn update_metadata_replaces_the_whole_document() -> TestResult {
    let db = pg_test_db().await?;
    let actor = insert_actor(&db.pool).await?;
    let sandbox = seed_sandbox(&db.pool, &actor).await?;
    let controller = direct_sandbox_controller(&db.pool);

    let seeded: SandboxMetadata = [
        (
            "team".to_string(),
            SandboxMetadataValue::String("core".to_string()),
        ),
        (
            "env".to_string(),
            SandboxMetadataValue::String("prod".to_string()),
        ),
    ]
    .into_iter()
    .collect();
    controller
        .update(
            &Db::from(db.pool.clone()),
            &sandbox,
            sandbox.id,
            metadata_request(Some(seeded)),
            None,
        )
        .await?;

    let replacement: SandboxMetadata = [(
        "team".to_string(),
        SandboxMetadataValue::String("platform".to_string()),
    )]
    .into_iter()
    .collect();
    controller
        .update(
            &Db::from(db.pool.clone()),
            &sandbox,
            sandbox.id,
            metadata_request(Some(replacement.clone())),
            None,
        )
        .await?;
    let after = fetch_sandbox(&db.pool, sandbox.id).await?.expect("present");
    assert_eq!(
        after.metadata, replacement,
        "the patch replaces the document; `env` must be gone, not merged"
    );

    controller
        .update(
            &Db::from(db.pool.clone()),
            &sandbox,
            sandbox.id,
            metadata_request(Some(SandboxMetadata::new())),
            None,
        )
        .await?;
    let cleared = fetch_sandbox(&db.pool, sandbox.id).await?.expect("present");
    assert!(cleared.metadata.is_empty());
    Ok(())
}

/// A forward rule is refused before any field of the update is written.
#[tokio::test(flavor = "current_thread")]
async fn update_rejects_egress_forward_rules_before_any_write() -> TestResult {
    let db = pg_test_db().await?;
    let actor = insert_actor(&db.pool).await?;
    let sandbox = seed_sandbox(&db.pool, &actor).await?;
    let controller = direct_sandbox_controller(&db.pool);
    let metadata: SandboxMetadata = [(
        "team".to_string(),
        SandboxMetadataValue::String("core".to_string()),
    )]
    .into_iter()
    .collect();

    let error = controller
        .update(
            &Db::from(db.pool.clone()),
            &sandbox,
            sandbox.id,
            UpdateSandboxRequest {
                network_policy: Some(SandboxNetworkPolicyPatch::Set {
                    policy: crate::test_support::policy_with_egress_forward_rule(),
                }),
                ..metadata_request(Some(metadata))
            },
            None,
        )
        .await
        .unwrap_err();

    assert_eq!(error.status(), axum::http::StatusCode::BAD_REQUEST);
    assert_eq!(
        error.to_string(),
        crate::controllers::EGRESS_FORWARD_RULES_NOT_SUPPORTED
    );
    let stored = fetch_sandbox(&db.pool, sandbox.id)
        .await?
        .expect("seeded sandbox must be readable");
    assert_eq!(stored.metadata, sandbox.metadata);
    assert_eq!(stored.network_policy, sandbox.network_policy);
    assert_eq!(
        stored.network_policy_generation,
        sandbox.network_policy_generation
    );
    Ok(())
}

/// A create can store an SSH grant before the guest reports that it supports
/// no settings. That grant must not stop the owner from turning sudo off.
#[tokio::test(flavor = "current_thread")]
async fn an_unsupported_stored_grant_does_not_block_another_revocation() -> TestResult {
    use pplx_space_guest_config::{
        ApplyState, EscalationTimeout, GuestAccessConfigPatch, GuestConfigPatch,
        ObservedGuestCapabilities, PrivilegeElevation, SettingPatch, SshAccessPolicy,
    };
    use pplx_space_sandbox_store::guest_config;

    let db = pg_test_db().await?;
    let pool = &db.pool;
    let actor = insert_actor(pool).await?;
    let node_id = pplx_space_accounts::NodeId::new();
    pplx_space_db_test_fixtures::insert_ready_worker_node(pool, node_id).await?;
    let sandbox_id = seed_started(pool, &actor, Some(node_id), (2, 512)).await?;
    let controller = direct_sandbox_controller(pool);
    let handle = Db::from(pool.clone());
    let ssh = GuestConfigPatch {
        confinement: None,
        access: Some(GuestAccessConfigPatch {
            privilege_elevation: None,
            ssh: Some(SettingPatch::Set {
                value: SshAccessPolicy::enabled(false),
                timeout: Some(EscalationTimeout::None),
            }),
        }),
    };

    controller
        .set_guest_config(&handle, sandbox_id, ssh.clone())
        .await?;
    let generation = guest_config::get(pool, sandbox_id)
        .await?
        .expect("present")
        .generation;
    let nothing_supported = ObservedGuestCapabilities {
        supported_settings: Vec::new(),
        ..ObservedGuestCapabilities::default_hardware_vm_linux()
    };
    let refused = guest_config::record_apply_states(
        pool,
        node_id,
        &[guest_config::GuestConfigApplyReport {
            sandbox_id,
            attempted_generation: generation,
            applied_generation: generation,
            apply_state: ApplyState::NotApplicable,
            error: None,
            service_generation: None,
            guest_capabilities: Some(&nothing_supported),
        }],
    )
    .await?;
    assert!(refused.is_empty(), "the node's report is recorded");

    controller
        .set_guest_config(
            &handle,
            sandbox_id,
            GuestConfigPatch {
                confinement: None,
                access: Some(GuestAccessConfigPatch {
                    privilege_elevation: Some(SettingPatch::Set {
                        value: PrivilegeElevation::Disabled,
                        timeout: None,
                    }),
                    ssh: None,
                }),
            },
        )
        .await?;
    let stored = guest_config::get(pool, sandbox_id)
        .await?
        .expect("present")
        .sandbox_override
        .expect("override");
    assert_eq!(
        stored.privilege_elevation(),
        Some(PrivilegeElevation::Disabled)
    );
    assert!(
        controller
            .set_guest_config(&handle, sandbox_id, ssh)
            .await
            .is_err(),
        "enabling an unsupported setting is still refused"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn update_and_profile_compose_reject_two_label_wildcard_when_flag_is_off() -> TestResult {
    if !pplx_space_test_env::enter_test_process(&[(
        crate::controllers::TWO_LABEL_WILDCARD_DOMAIN_ENABLED_ENV,
        None,
    )]) {
        return Ok(());
    }
    let db = pg_test_db().await?;
    let actor = insert_actor(&db.pool).await?;
    let sandbox = seed_sandbox(&db.pool, &actor).await?;
    sqlx::query("UPDATE sandboxes SET managed_by = 'space' WHERE id = $1")
        .bind(sandbox.id.as_uuid())
        .execute(&db.pool)
        .await?;
    let controller = direct_sandbox_controller(&db.pool);
    let handle = Db::from(db.pool.clone());
    let metadata: SandboxMetadata = [(
        "team".to_string(),
        SandboxMetadataValue::String("core".to_string()),
    )]
    .into_iter()
    .collect();

    // Direct `update` with `*.*.` policy refuses before writing metadata or policy.
    let error = controller
        .update(
            &handle,
            &sandbox,
            sandbox.id,
            UpdateSandboxRequest {
                network_policy: Some(SandboxNetworkPolicyPatch::Set {
                    policy: crate::test_support::policy_with_two_label_wildcard_domain(),
                }),
                ..metadata_request(Some(metadata))
            },
            None,
        )
        .await
        .unwrap_err();
    assert_eq!(error.status(), axum::http::StatusCode::BAD_REQUEST);
    assert_eq!(
        error.to_string(),
        crate::controllers::TWO_LABEL_WILDCARD_DOMAIN_NOT_ENABLED
    );

    // Profile-composed `apply_network_policy` (used by `set_network_policy` and
    // `refresh_network_source`) also refuses `*.*.` when the flag is off.
    let profiles = crate::egress_profiles::EgressProfiles::from_config(
        r#"{"relay":{"allow":[{"wildcard_domain":"*.*.relay.example.test","ports":"443"}]}}"#,
    )?;
    let error = controller
        .apply_network_policy(
            &handle,
            &sandbox,
            SandboxNetworkPolicyPatch::Set {
                policy: pplx_space_net_common::NetworkPolicyV1::deny_all(),
            },
            None,
            &profiles,
        )
        .await
        .unwrap_err();
    assert_eq!(error.status(), axum::http::StatusCode::BAD_REQUEST);
    assert_eq!(
        error.to_string(),
        crate::controllers::TWO_LABEL_WILDCARD_DOMAIN_NOT_ENABLED
    );

    let stored = fetch_sandbox(&db.pool, sandbox.id)
        .await?
        .expect("seeded sandbox must be readable");
    assert_eq!(stored.metadata, sandbox.metadata);
    assert_eq!(stored.network_policy, sandbox.network_policy);
    assert_eq!(
        stored.network_policy_generation,
        sandbox.network_policy_generation
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn update_and_profile_compose_accept_two_label_wildcard_when_flag_is_on() -> TestResult {
    if !pplx_space_test_env::enter_test_process(&[(
        crate::controllers::TWO_LABEL_WILDCARD_DOMAIN_ENABLED_ENV,
        Some(std::ffi::OsStr::new("true")),
    )]) {
        return Ok(());
    }
    let db = pg_test_db().await?;
    let actor = insert_actor(&db.pool).await?;
    let sandbox = seed_sandbox(&db.pool, &actor).await?;
    sqlx::query("UPDATE sandboxes SET managed_by = 'space' WHERE id = $1")
        .bind(sandbox.id.as_uuid())
        .execute(&db.pool)
        .await?;
    let controller = direct_sandbox_controller(&db.pool);
    let handle = Db::from(db.pool.clone());

    let policy = crate::test_support::policy_with_two_label_wildcard_domain();
    controller
        .update(
            &handle,
            &sandbox,
            sandbox.id,
            UpdateSandboxRequest {
                network_policy: Some(SandboxNetworkPolicyPatch::Set {
                    policy: policy.clone(),
                }),
                ..metadata_request(None)
            },
            None,
        )
        .await?;
    let stored = fetch_sandbox(&db.pool, sandbox.id)
        .await?
        .expect("updated sandbox must be readable");
    assert!(
        stored
            .network_policy
            .as_ref()
            .expect("policy persisted")
            .has_two_label_wildcard_domains()
    );

    let profiles = crate::egress_profiles::EgressProfiles::from_config(
        r#"{"relay":{"allow":[{"wildcard_domain":"*.*.relay.example.test","ports":"443"}]}}"#,
    )?;
    let generation = controller
        .apply_network_policy(
            &handle,
            &stored,
            SandboxNetworkPolicyPatch::Set {
                policy: pplx_space_net_common::NetworkPolicyV1::deny_all(),
            },
            None,
            &profiles,
        )
        .await?;
    assert!(
        generation > u64::try_from(stored.network_policy_generation).unwrap(),
        "expected policy generation to advance"
    );
    let recomposed = fetch_sandbox(&db.pool, sandbox.id)
        .await?
        .expect("recomposed sandbox must be readable");
    assert!(
        recomposed
            .network_policy
            .as_ref()
            .expect("recomposed policy persisted")
            .has_two_label_wildcard_domains()
    );
    Ok(())
}
