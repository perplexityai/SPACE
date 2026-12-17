use pplx_space_sandbox_model::SandboxId;
use sqlx::PgPool;

use super::*;
use pplx_space_db_test_fixtures::pg_test_db;
use pplx_space_sandbox_store::StoredSandboxLifecycle;

use pplx_space_test_env::TestResult;

/// Seed an unplaced Kubernetes sandbox in `lifecycle`, as the store's writers
/// leave one: a create inserts it `creating` (and its finalize can report
/// `created`), `delete::mark_deleting` writes `deleting`, and the post-action stamp that ends in `started`, `paused`,
/// `stopped` or `suspended` writes that. A `restoring` row is a suspended
/// one whose user restore claimed it and then released its lease
/// (`restore_lease::claim_user_restore`, `release_user_restore_lease`), so
/// no live lease owns it. Any other lifecycle is a sweep over the stored
/// vocabulary, written over the inserted row.
///
/// On a Kubernetes row the suspend stamp stands in for the Kubernetes
/// suspend's claim and finalize, which need a running execution; it sets
/// only the lifecycle, so the row keeps the node columns it had before the
/// stamp, where the finalize would clear `active_node_id`.
async fn insert_sandbox(pool: &PgPool, sandbox_id: SandboxId, lifecycle: &str) -> TestResult {
    use pplx_space_sandbox_store::action_stamp::{ActionStamp, stamp_action_lifecycle};
    let network_policy = serde_json::to_value(pplx_space_net_common::NetworkPolicyV1::default())?;
    pplx_space_sandbox_store::create::insert_unplaced(
        pool,
        &pplx_space_sandbox_store::SandboxCreate {
            id: sandbox_id,
            name: None,
            user_id: pplx_space_accounts::UserId::from_uuid(
                pplx_space_db_test_fixtures::SEED_USER_ID,
            ),
            org_id: pplx_space_accounts::OrgId::from_uuid(pplx_space_db_test_fixtures::SEED_ORG_ID),
            managed_by: "k8s",
            template: "seed",
            content_hash: "hash-seed",
            vcpu: None,
            memory_mib: None,
            disk_mib: None,
            disk_io_limits: pplx_space_execution_spec::DiskIoLimits::default(),
            env: &std::collections::BTreeMap::new(),
            metadata: &pplx_space_sandbox_store::SandboxMetadata::new(),
            auto_lifecycle: &pplx_space_auto_lifecycle::AutoLifecyclePolicy::disabled(),
            network_policy_override_json: Some(&network_policy),
            egress_profiles: &[],
            activating_client_id: None,
            tenant_id: Default::default(),
        },
        false,
        None,
        0,
    )
    .await?;
    let stamp = match lifecycle {
        "started" => Some(ActionStamp::Resume),
        "paused" => Some(ActionStamp::Pause),
        "stopped" => Some(ActionStamp::Stop),
        "suspended" | "restoring" => Some(ActionStamp::Suspend),
        _ => None,
    };
    if let Some(stamp) = stamp
        && !stamp_action_lifecycle(pool, sandbox_id, stamp).await?
    {
        return Err(format!("the creating row {sandbox_id} takes {stamp:?}").into());
    }
    if lifecycle == "restoring" {
        use pplx_space_sandbox_store::restore_lease::{
            claim_user_restore, release_user_restore_lease,
        };
        let token = uuid::Uuid::now_v7();
        claim_user_restore(pool, sandbox_id, 60, token, 60, None)
            .await?
            .ok_or("the suspended row takes the user restore claim")?;
        release_user_restore_lease(pool, sandbox_id, token).await?;
    } else if lifecycle == "deleting" {
        pplx_space_sandbox_store::delete::mark_deleting(&mut *pool.acquire().await?, sandbox_id)
            .await?;
    } else if lifecycle == "created" {
        if !pplx_space_sandbox_store::create::finalize_created(
            pool, sandbox_id, "created", "unplaced", None, true, None,
        )
        .await?
        {
            return Err(format!("the creating row {sandbox_id} finalizes as created").into());
        }
    } else if stamp.is_none() && lifecycle != "creating" {
        pplx_space_sandbox_test_fixtures::matrix::stored_lifecycle(pool, sandbox_id, lifecycle)
            .await?;
    }
    if lifecycle_and_placement(pool, sandbox_id)
        .await?
        .map(|(stored, _)| stored)
        .as_deref()
        != Some(lifecycle)
    {
        return Err(format!("sandbox {sandbox_id} was not seeded {lifecycle:?}").into());
    }
    Ok(())
}

/// Seed a Kubernetes sandbox `restoring` with no restore lease token, as a
/// drain evacuation's restore claim leaves it: adopted onto a node under a
/// forced v1 drain, its suspend claimed and committed by the evacuation
/// (`drain::claim_evacuation_suspend`, `commit_evacuation_suspend`), then its
/// restore claimed (`restore_lease::claim_evacuation_restore`, which writes
/// neither a lease token nor an expiry).
async fn insert_evacuation_restoring(pool: &PgPool, sandbox_id: SandboxId) -> TestResult {
    use pplx_space_node_registration_store::drain_write::{
        DrainColumnsUpdate, update_drain_columns,
    };
    use pplx_space_node_registration_store::{K8sNodeRegistration, register_k8s_node};
    let node_id = pplx_space_accounts::NodeId::new();
    let (name, uid) = (format!("node-{node_id}"), format!("uid-{node_id}"));
    if !register_k8s_node(
        &mut *pool.acquire().await?,
        K8sNodeRegistration {
            node_id,
            name: &name,
            uid: &uid,
            role: pplx_space_node_model::NodeRole::Worker,
            address: Some("10.0.0.1"),
            state: "ready",
            manage_state: false,
            instance_id: None,
        },
        |_| {},
    )
    .await?
    {
        return Err(format!("node {node_id} registers").into());
    }
    let network_policy = serde_json::to_value(pplx_space_net_common::NetworkPolicyV1::default())?;
    pplx_space_sandbox_store::insert_pooled(
        &mut *pool.acquire().await?,
        &pplx_space_sandbox_store::SandboxCreate {
            id: sandbox_id,
            name: None,
            user_id: pplx_space_accounts::UserId::from_uuid(
                pplx_space_db_test_fixtures::SEED_USER_ID,
            ),
            org_id: pplx_space_accounts::OrgId::from_uuid(pplx_space_db_test_fixtures::SEED_ORG_ID),
            managed_by: "k8s",
            template: "seed",
            content_hash: "hash-seed",
            vcpu: None,
            memory_mib: None,
            disk_mib: None,
            disk_io_limits: pplx_space_execution_spec::DiskIoLimits::default(),
            env: &std::collections::BTreeMap::new(),
            metadata: &pplx_space_sandbox_store::SandboxMetadata::new(),
            auto_lifecycle: &pplx_space_auto_lifecycle::AutoLifecyclePolicy::disabled(),
            network_policy_override_json: Some(&network_policy),
            egress_profiles: &[],
            activating_client_id: None,
            tenant_id: Default::default(),
        },
        Some(node_id),
    )
    .await?;
    if !update_drain_columns(
        pool,
        node_id,
        DrainColumnsUpdate {
            phase: Some("draining"),
            set_started_at: true,
            clear_started_at: false,
            terminate_decrement_capacity: None,
            drain_mode: Some(pplx_space_node_model::NodeDrainMode::Forced),
        },
    )
    .await?
    {
        return Err(format!("node {node_id} takes the forced drain").into());
    }
    if !pplx_space_sandbox_store::drain::claim_evacuation_suspend(
        pool,
        sandbox_id,
        node_id,
        SandboxLifecycle::Paused,
    )
    .await?
    {
        return Err(format!("the evacuation claims {sandbox_id}'s suspend").into());
    }
    pplx_space_sandbox_store::drain::commit_evacuation_suspend(pool, sandbox_id).await?;
    pplx_space_sandbox_store::restore_lease::claim_evacuation_restore(
        pool,
        sandbox_id,
        60,
        60,
        Some(SandboxLifecycle::Paused),
    )
    .await?
    .ok_or("the evacuation claims the suspended row's restore")?;
    Ok(())
}

async fn lifecycle_and_placement(
    pool: &PgPool,
    sandbox_id: SandboxId,
) -> TestResult<Option<(String, String)>> {
    Ok(pplx_space_sandbox_store::get(pool, sandbox_id)
        .await?
        .map(|record| (record.lifecycle, record.placement)))
}

/// Every stored lifecycle against the fence each substrate's capabilities
/// select. A completion writes `started` / `on_node`; a stale completion behind
/// a newer suspend claim defers to it, and every other refusal is a lost CAS.
/// Refusals leave both `lifecycle` and `placement` untouched.
#[tokio::test(flavor = "current_thread")]
async fn wake_completion_cas_outcome_for_every_prior_lifecycle() -> TestResult {
    use crate::controllers::substrate::{
        Substrate, SubstrateCapabilities, direct::DirectSubstrate,
    };
    use WakeLifecycleCompletion::{Completed, Lost, SupersededBySuspend};

    let db = pg_test_db().await?;
    let pool = &db.pool;

    // The Wake and Restore arms pick the fence from the running substrate's
    // capabilities; the table below runs those constants. Direct's side of
    // the Wake arm's choice is pinned by the controller-level
    // `wake_completion_outcome_maps_to_the_wake_response`; the Kubernetes
    // side, like the Restore arm, is observable only in the race.
    assert_eq!(
        Substrate::from_direct(DirectSubstrate::new(pool.clone())).capabilities(),
        SubstrateCapabilities::DIRECT
    );
    #[cfg(feature = "kubernetes")]
    assert_eq!(
        Substrate::from_kubernetes(
            crate::controllers::substrate::kubernetes::test_fixtures::substrate_with_store(
                pool.clone()
            ),
        )
        .capabilities(),
        SubstrateCapabilities::KUBERNETES
    );

    let mut cases: Vec<(String, &str, PublishedSuspendFence, WakeLifecycleCompletion)> = Vec::new();
    // A row still `suspended` at completion: Kubernetes, whose restore leaves
    // `restoring -> started` to this CAS, fences it as a finalized suspend;
    // Direct's worker-local wake keeps `suspended` as the baseline it advances
    // from.
    let substrates = [
        ("direct", SubstrateCapabilities::DIRECT, Completed),
        (
            "kubernetes",
            SubstrateCapabilities::KUBERNETES,
            SupersededBySuspend,
        ),
    ];
    for (substrate, capabilities, suspended_outcome) in substrates {
        let fence = PublishedSuspendFence::for_capabilities(capabilities);
        for stored in StoredSandboxLifecycle::all() {
            let expected = match stored {
                StoredSandboxLifecycle::Live(
                    SandboxLifecycle::Created
                    | SandboxLifecycle::Creating
                    | SandboxLifecycle::Starting
                    | SandboxLifecycle::Started
                    | SandboxLifecycle::Restoring
                    | SandboxLifecycle::Pausing
                    | SandboxLifecycle::Paused
                    | SandboxLifecycle::Resuming
                    | SandboxLifecycle::Checkpointing,
                ) => Completed,
                StoredSandboxLifecycle::Live(SandboxLifecycle::Suspending) => SupersededBySuspend,
                StoredSandboxLifecycle::Live(SandboxLifecycle::Suspended) => suspended_outcome,
                StoredSandboxLifecycle::Live(
                    SandboxLifecycle::Stopping
                    | SandboxLifecycle::Stopped
                    | SandboxLifecycle::Deleting
                    | SandboxLifecycle::Quarantined
                    | SandboxLifecycle::Failed,
                )
                // The stored value that is not a `SandboxLifecycle` variant.
                | StoredSandboxLifecycle::Deleted => Lost,
            };
            cases.push((stored.as_str().to_owned(), substrate, fence, expected));
        }
        // The guard compares a trimmed, lower-cased lifecycle.
        cases.push((" Failed ".to_owned(), substrate, fence, Lost));
        cases.push((
            "SUSPENDING".to_owned(),
            substrate,
            fence,
            SupersededBySuspend,
        ));
    }

    for (lifecycle, substrate, fence, expected) in cases {
        let sandbox_id = SandboxId::new();
        insert_sandbox(pool, sandbox_id, &lifecycle).await?;

        let outcome = complete_wake_lifecycle(&Db::from(pool.clone()), sandbox_id, fence).await?;

        assert_eq!(
            outcome, expected,
            "prior lifecycle {lifecycle:?}, {substrate} substrate ({fence:?})"
        );
        let expected_row = if expected == Completed {
            ("started".to_owned(), "on_node".to_owned())
        } else {
            (lifecycle.clone(), "unplaced".to_owned())
        };
        assert_eq!(
            lifecycle_and_placement(pool, sandbox_id).await?,
            Some(expected_row),
            "prior lifecycle {lifecycle:?}, {substrate} substrate ({fence:?})"
        );
    }

    // A `restoring` row with no restore lease token, as a drain evacuation's
    // restore claim leaves it, completes too: the CAS checks no lease.
    for (substrate, capabilities, _) in substrates {
        let fence = PublishedSuspendFence::for_capabilities(capabilities);
        let sandbox_id = SandboxId::new();
        insert_evacuation_restoring(pool, sandbox_id).await?;
        assert_eq!(
            complete_wake_lifecycle(&Db::from(pool.clone()), sandbox_id, fence).await?,
            Completed,
            "an evacuation's lease-less restoring row, {substrate} substrate"
        );
        assert_eq!(
            lifecycle_and_placement(pool, sandbox_id).await?,
            Some(("started".to_owned(), "on_node".to_owned())),
            "an evacuation's lease-less restoring row, {substrate} substrate"
        );
    }

    // A row deleted while the wake was in flight is a lost CAS, not a
    // completion.
    for (substrate, capabilities, _) in substrates {
        let fence = PublishedSuspendFence::for_capabilities(capabilities);
        assert_eq!(
            complete_wake_lifecycle(&Db::from(pool.clone()), SandboxId::new(), fence).await?,
            Lost,
            "{substrate} substrate"
        );
    }
    Ok(())
}

/// On Kubernetes the cancelled-wake redrive asks the substrate to hydrate a
/// `restoring` row whose execution the database still reports unroutable (no
/// pod IP yet): when the apiserver serves the execution's live, matching pod,
/// the hydration makes the row routable and the redrive completes it to
/// `started`. When the pod is gone, the row stays `restoring` for the sweeper;
/// the completion CAS's own routability predicate also holds that case.
#[cfg(feature = "kubernetes")]
#[tokio::test(flavor = "current_thread")]
async fn wake_completion_redrive_on_kubernetes_hydrates_before_completing() -> TestResult {
    use axum::http::StatusCode;

    use crate::controllers::sandbox::wake_completion::wake_completion_redrive;
    use crate::controllers::substrate::Substrate;
    use crate::controllers::substrate::kubernetes::test_fixtures::sandbox_pod;
    use crate::controllers::substrate::kubernetes::test_fixtures::substrate_with_store_and_client;
    use crate::controllers::substrate::kubernetes::test_fixtures::{
        kube_status, pod_reply, scripted_kube_client,
    };
    use crate::metrics::sandbox::api::WakeCompletionAction;
    use pplx_space_sandbox_store::k8s_executions::transition::compare_and_set_active_state;
    use pplx_space_sandbox_test_fixtures::insert_running_k8s_execution;

    let db = pg_test_db().await?;
    let pool = &db.pool;

    for (pod_is_live, expected) in [(true, "started"), (false, "restoring")] {
        let sandbox_id = SandboxId::new();
        let pod_name = format!("space-sbx-{sandbox_id}-g1");
        insert_sandbox(pool, sandbox_id, "restoring").await?;
        insert_running_k8s_execution(pool, sandbox_id, 1, &pod_name, "", None, true).await?;
        if compare_and_set_active_state(pool, sandbox_id, 1, "creating", "running")
            .await?
            .is_none()
        {
            return Err("the seeded execution is not running".into());
        }
        let live_pod = sandbox_pod(
            &pod_name,
            "redrive-uid",
            sandbox_id,
            1,
            "Running",
            Some("192.0.2.9"),
        );
        let (client, _log) = scripted_kube_client(move |_request| {
            if pod_is_live {
                pod_reply(&live_pod)
            } else {
                kube_status(StatusCode::NOT_FOUND, "NotFound")
            }
        });
        let substrate =
            Substrate::from_kubernetes(substrate_with_store_and_client(pool.clone(), client));

        // A zero budget makes exactly one attempt: read, routability check,
        // fenced CAS.
        wake_completion_redrive(
            Db::from(pool.clone()),
            substrate,
            sandbox_id,
            WakeCompletionAction::Wake,
            std::time::Duration::ZERO,
        )
        .await;

        let lifecycle = lifecycle_and_placement(pool, sandbox_id)
            .await?
            .map(|(lifecycle, _)| lifecycle);
        assert_eq!(
            lifecycle.as_deref(),
            Some(expected),
            "pod is live: {pod_is_live}"
        );
    }
    Ok(())
}
