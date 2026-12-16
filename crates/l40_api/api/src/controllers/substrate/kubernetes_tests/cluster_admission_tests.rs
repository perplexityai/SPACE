//! Tests that drive the Redis-backed cluster admission or client live cap.

// This file is loaded through `#[path]`, so a bare `mod` would resolve beside
// it rather than under `cluster_admission/`.
#[path = "cluster_admission/shed_restore_tests.rs"]
mod shed_restore;
#[path = "cluster_admission/slot_headroom_tests.rs"]
mod slot_headroom;
#[path = "cluster_admission/substrate_scope_tests.rs"]
mod substrate_scope;
#[path = "cluster_admission/unscheduled_backlog_tests.rs"]
mod unscheduled_backlog;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::http::StatusCode;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use sqlx::PgPool;
use tokio::sync::Semaphore;

use crate::controllers::sandbox::lifecycle::SandboxAction;
use crate::controllers::sandbox::{SandboxController, fetch_sandbox};
use crate::controllers::substrate::kubernetes::KubernetesSubstrate;
use crate::controllers::substrate::kubernetes::test_fixtures::{
    BoxError, active_execution_row, blocking_failed_pod_create_kubernetes_client,
    claim_test_user_restore, inert_kubernetes_client, mock_kubernetes_client,
    node_with_network_slots, restore_for_user, sandbox_pod_on_node,
    seed_leased_restore_with_completer, stamp_test_lifecycle, substrate_with_store_and_client,
    task_tracker, test_sandbox_with_lifecycle, wake_with_activity,
};
use crate::controllers::substrate::{
    ActivationOptions, ExecutionActivityKind, Substrate, SubstrateAdapter,
};
use crate::metrics::sandbox::api::SandboxApiMetricIdentity;
use crate::test_support::kubernetes::insert_ready_full_snapshot_relative_to_lifecycle;
use pplx_space_sandbox_test_fixtures::insert_unplaced_k8s_sandbox;
use uuid::Uuid;

/// An enabled admission gate over an empty cluster (no eligible start
/// nodes) deterministically rejects every activation charge — no Redis
/// bucket needed.
fn rejecting_admission(pool: &PgPool) -> crate::cluster_admission::ClusterSandboxAdmission {
    crate::cluster_admission::ClusterSandboxAdmission::with_config(
        // Direct is only a placeholder capacity source: it reports zero eligible nodes,
        // as a synced, empty Kubernetes node cache would.
        crate::controllers::substrate::Substrate::from_direct(
            crate::controllers::substrate::direct::DirectSubstrate::new(pool.clone()),
        ),
        crate::cluster_admission::ClusterSandboxAdmissionConfig {
            refill_rps: 1.0,
            burst: 1.0,
            ..crate::test_support::enabled_config()
        },
        pplx_space_feature_flags::FeatureFlagClient::disabled(),
    )
}

#[tokio::test(flavor = "current_thread")]
async fn stale_start_snapshot_cannot_bypass_admission_after_lifecycle_refresh()
-> Result<(), BoxError> {
    // Arrange.
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let pool = db.pool.clone();
    let sandbox_id = SandboxId::new();
    insert_unplaced_k8s_sandbox(&pool, sandbox_id, "suspended").await?;
    let stale_sandbox = fetch_sandbox(&pool, sandbox_id)
        .await?
        .expect("inserted sandbox must be visible");
    // A restore claimed the row and a stop landed over it.
    claim_test_user_restore(&pool, sandbox_id, 120).await?;
    stamp_test_lifecycle(
        &pool,
        sandbox_id,
        pplx_space_sandbox_store::action_stamp::ActionStamp::Stop,
    )
    .await?;
    let captured_pod_creates = Arc::new(Mutex::new(Vec::new()));
    let substrate = Substrate::from_kubernetes(substrate_with_store_and_client(
        pool.clone(),
        mock_kubernetes_client(Arc::clone(&captured_pod_creates)),
    ));
    let controller =
        SandboxController::with_cluster_admission(substrate, rejecting_admission(&pool));

    // Act.
    let error = controller
        .action(
            &pplx_space_postgres_pool::Db::from(pool.clone()),
            sandbox_id,
            Some(&stale_sandbox),
            SandboxApiMetricIdentity::native("start"),
            SandboxAction::Start,
            None,
            crate::controllers::substrate::ActivationClient::Native,
        )
        .await
        .expect_err("the refreshed cold start must pay admission");

    // Assert.
    assert_eq!(error.status(), StatusCode::TOO_MANY_REQUESTS);
    assert!(
        captured_pod_creates
            .lock()
            .expect("capture mutex poisoned")
            .is_empty(),
        "rejected admission must stop the stale start before pod creation",
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn start_restore_takeover_charges_admission() -> Result<(), BoxError> {
    // Arrange.
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let pool = db.pool.clone();
    let sandbox_id = SandboxId::new();
    insert_unplaced_k8s_sandbox(&pool, sandbox_id, "restoring").await?;
    let sandbox = fetch_sandbox(&pool, sandbox_id)
        .await?
        .expect("inserted sandbox must be visible");
    let captured_pod_creates = Arc::new(Mutex::new(Vec::new()));
    let substrate = Substrate::from_kubernetes(substrate_with_store_and_client(
        pool.clone(),
        mock_kubernetes_client(Arc::clone(&captured_pod_creates)),
    ));
    let controller =
        SandboxController::with_cluster_admission(substrate, rejecting_admission(&pool));

    // Act.
    let error = controller
        .action(
            &pplx_space_postgres_pool::Db::from(pool.clone()),
            sandbox_id,
            Some(&sandbox),
            SandboxApiMetricIdentity::native("start"),
            SandboxAction::Start,
            None,
            crate::controllers::substrate::ActivationClient::Native,
        )
        .await
        .expect_err("a restore takeover must pay admission");

    // Assert.
    assert_eq!(error.status(), StatusCode::TOO_MANY_REQUESTS);
    assert!(
        captured_pod_creates
            .lock()
            .expect("capture mutex poisoned")
            .is_empty(),
        "rejected admission must stop the takeover before pod creation",
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn joining_follower_never_charges_admission() -> Result<(), BoxError> {
    // Arrange: a leased restore whose owner completes out-of-band, plus
    // an admission gate that rejects every charge. A follower that joins
    // must never consult the gate, so the join still succeeds.
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let pool = db.pool.clone();
    let sandbox_id = SandboxId::new();
    insert_unplaced_k8s_sandbox(&pool, sandbox_id, SandboxLifecycle::Suspended.as_str()).await?;
    let completer =
        seed_leased_restore_with_completer(&pool, sandbox_id, SandboxLifecycle::Restoring).await?;
    let sandbox = fetch_sandbox(&pool, sandbox_id)
        .await?
        .expect("inserted sandbox must be visible");
    let admission = rejecting_admission(&pool);
    assert!(
        admission
            .admit_activation(crate::cluster_admission::ClusterActivationClass::Restore)
            .await
            .is_err(),
        "the gate must reject direct charges for this test to mean anything"
    );
    let request_count = Arc::new(AtomicUsize::new(0));
    let request_started = Arc::new(Semaphore::new(0));
    let release_request = Arc::new(Semaphore::new(0));
    let substrate = Substrate::from_kubernetes(substrate_with_store_and_client(
        pool.clone(),
        blocking_failed_pod_create_kubernetes_client(
            Arc::clone(&request_count),
            Arc::clone(&request_started),
            Arc::clone(&release_request),
        ),
    ));
    let controller = SandboxController::with_cluster_admission(substrate, admission);

    // Act.
    let response = controller
        .action(
            &pplx_space_postgres_pool::Db::from(pool.clone()),
            sandbox_id,
            Some(&sandbox),
            SandboxApiMetricIdentity::ecw("connect"),
            SandboxAction::Wake,
            None,
            crate::controllers::substrate::ActivationClient::Native,
        )
        .await?;
    completer.await??;

    // Assert.
    assert_eq!(response["ok"], true);
    let active_generation = active_execution_row(&pool, sandbox_id).await?.generation;
    assert_eq!(active_generation, 2);
    assert_eq!(request_count.load(Ordering::SeqCst), 0);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn lease_takeover_charges_admission_and_releases_claim_on_rejection() -> Result<(), BoxError>
{
    // Arrange: a restoring row whose lease lapses with no owner outcome,
    // and a rejecting admission gate. The takeover wins the re-claim,
    // must pay the deferred charge, and must hand the lease back when
    // the charge is rejected.
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let pool = db.pool.clone();
    let sandbox_id = SandboxId::new();
    insert_unplaced_k8s_sandbox(&pool, sandbox_id, "suspended").await?;
    claim_test_user_restore(&pool, sandbox_id, 1).await?;
    // Time only: the owner's lease runs out 300 ms from now.
    pplx_space_sandbox_test_fixtures::aged::restore_lease_nearly_lapsed(&pool, sandbox_id).await?;
    let sandbox = fetch_sandbox(&pool, sandbox_id)
        .await?
        .expect("inserted sandbox must be visible");
    let request_count = Arc::new(AtomicUsize::new(0));
    let request_started = Arc::new(Semaphore::new(0));
    let release_request = Arc::new(Semaphore::new(0));
    let substrate = Substrate::from_kubernetes(substrate_with_store_and_client(
        pool.clone(),
        blocking_failed_pod_create_kubernetes_client(
            Arc::clone(&request_count),
            Arc::clone(&request_started),
            Arc::clone(&release_request),
        ),
    ));
    let controller =
        SandboxController::with_cluster_admission(substrate, rejecting_admission(&pool));

    // Act.
    let err = controller
        .action(
            &pplx_space_postgres_pool::Db::from(pool.clone()),
            sandbox_id,
            Some(&sandbox),
            SandboxApiMetricIdentity::ecw("connect"),
            SandboxAction::Wake,
            None,
            crate::controllers::substrate::ActivationClient::Native,
        )
        .await
        .expect_err("a rejected takeover charge must fail the wake");

    // Assert.
    assert_eq!(err.status(), StatusCode::TOO_MANY_REQUESTS);
    let ownership =
        pplx_space_sandbox_store::restore_lease::restore_ownership_snapshot(&pool, sandbox_id, 0)
            .await?
            .ok_or("sandbox row must exist")?;
    let (lifecycle, lease_live) = (ownership.lifecycle, ownership.lease_remaining_secs > 0.0);
    assert_eq!(
        lifecycle, "restoring",
        "a redrive rejection keeps the row restoring"
    );
    assert!(
        !lease_live,
        "the rejected takeover must release the lease it won"
    );
    assert_eq!(
        request_count.load(Ordering::SeqCst),
        0,
        "a rejected charge must never reach pod creation"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn rejected_fresh_restore_claim_reverts_to_suspended() -> Result<(), BoxError> {
    // Arrange: a suspended row with no lease; the restore wins a fresh
    // claim, the deferred charge is rejected, and the claim must roll
    // back so the sandbox stays cleanly restorable.
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let pool = db.pool.clone();
    let sandbox_id = SandboxId::new();
    insert_unplaced_k8s_sandbox(&pool, sandbox_id, "suspended").await?;
    let sandbox = fetch_sandbox(&pool, sandbox_id)
        .await?
        .expect("inserted sandbox must be visible");
    let request_count = Arc::new(AtomicUsize::new(0));
    let request_started = Arc::new(Semaphore::new(0));
    let release_request = Arc::new(Semaphore::new(0));
    let substrate = Substrate::from_kubernetes(substrate_with_store_and_client(
        pool.clone(),
        blocking_failed_pod_create_kubernetes_client(
            Arc::clone(&request_count),
            Arc::clone(&request_started),
            Arc::clone(&release_request),
        ),
    ));
    let controller =
        SandboxController::with_cluster_admission(substrate, rejecting_admission(&pool));

    // Act.
    let err = controller
        .action(
            &pplx_space_postgres_pool::Db::from(pool.clone()),
            sandbox_id,
            Some(&sandbox),
            SandboxApiMetricIdentity::ecw("connect"),
            SandboxAction::Restore,
            None,
            crate::controllers::substrate::ActivationClient::Native,
        )
        .await
        .expect_err("a rejected fresh-claim charge must fail the restore");

    // Assert.
    assert_eq!(err.status(), StatusCode::TOO_MANY_REQUESTS);
    let ownership =
        pplx_space_sandbox_store::restore_lease::restore_ownership_snapshot(&pool, sandbox_id, 0)
            .await?
            .ok_or("sandbox row must exist")?;
    let (lifecycle, lease_live) = (ownership.lifecycle, ownership.lease_remaining_secs > 0.0);
    assert_eq!(
        lifecycle, "suspended",
        "a rejected fresh claim reverts to suspended"
    );
    assert!(
        !lease_live,
        "the rejected claim must not leave a lease behind"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn rejected_admission_blocks_pod_recreation_for_started_sandbox_with_lost_pod()
-> Result<(), BoxError> {
    // A `started` sandbox whose pod is gone drives `runtime_client`'s
    // recovery branch (`ensure_pod_exists`), which recreates the pod — a
    // real cluster activation that `implicit_activation_class` classifies as
    // a no-op reconnect. When the shared limiter rejects, the charge must
    // fire BEFORE `ensure_pod_exists` so no replacement pod is created.
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let pool = db.pool.clone();
    let sandbox_id = SandboxId::new();
    // No sandbox_k8s_executions row → `resolve_pod_ip` misses → recovery.
    insert_unplaced_k8s_sandbox(&pool, sandbox_id, "started").await?;

    let captured_pod_creates = Arc::new(Mutex::new(Vec::new()));
    let substrate = substrate_with_store_and_client(
        pool.clone(),
        mock_kubernetes_client(Arc::clone(&captured_pod_creates)),
    );

    let admission = std::sync::Arc::new(
        crate::cluster_admission::ClusterSandboxAdmission::with_config(
            // Direct is only a placeholder capacity source: its empty nodes inventory reports
            // zero eligible nodes, as a synced, empty Kubernetes node cache would, so admission
            // rejects with EmptyCluster (no Redis needed).
            Substrate::from_direct(crate::controllers::substrate::direct::DirectSubstrate::new(
                pool.clone(),
            )),
            crate::test_support::enabled_config(),
            pplx_space_feature_flags::FeatureFlagClient::disabled(),
        ),
    );

    let result = substrate
        .runtime_client(
            sandbox_id,
            crate::controllers::substrate::RecoveryCharge::enforce_for_tests(Some(&admission)),
        )
        .await;
    let execution_state = active_execution_row(&pool, sandbox_id).await?.state;

    assert!(
        result.is_err(),
        "rejected admission must fail the recovery instead of recreating the pod",
    );
    assert!(
        captured_pod_creates
            .lock()
            .expect("capture mutex poisoned")
            .is_empty(),
        "no replacement pod may be created when admission rejects the activation",
    );
    assert_eq!(
        execution_state, "recovery_failed",
        "admission rejection must release the recovery claim for a later retry",
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn no_activity_spaced_path_charges_recovery_for_lost_pod() -> Result<(), BoxError> {
    // Public-path regression: the no-activity spaced client path
    // (`spaced_wait_ready`, and `reconnect_node_api`'s
    // no-activity reconnect) recovers a lost pod through the plain
    // `runtime_client`. All of them route through this exact
    // `connect_spaced_runtime_client(…, None)` call, so a rejecting
    // limiter must block the recreate — the callee-level test above can't
    // catch a public call site that forgets to enforce.
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let pool = db.pool.clone();
    let sandbox_id = SandboxId::new();
    insert_unplaced_k8s_sandbox(&pool, sandbox_id, "started").await?;

    let captured_pod_creates = Arc::new(Mutex::new(Vec::new()));
    let substrate = Substrate::from_kubernetes(substrate_with_store_and_client(
        pool.clone(),
        mock_kubernetes_client(Arc::clone(&captured_pod_creates)),
    ));
    let admission = std::sync::Arc::new(
        crate::cluster_admission::ClusterSandboxAdmission::with_config(
            // Direct is only a placeholder capacity source: it reports zero eligible nodes,
            // as a synced, empty Kubernetes node cache would.
            Substrate::from_direct(crate::controllers::substrate::direct::DirectSubstrate::new(
                pool.clone(),
            )),
            crate::test_support::enabled_config(),
            pplx_space_feature_flags::FeatureFlagClient::disabled(),
        ),
    );

    let mut sandbox = test_sandbox_with_lifecycle("started");
    sandbox.id = sandbox_id;

    let result = crate::controllers::sandbox::spaced::connect_spaced_runtime_client(
        &substrate,
        Some(&admission),
        true,
        &pplx_space_postgres_pool::Db::from(pool.clone()),
        &sandbox,
        SandboxApiMetricIdentity::ecw("spaced"),
        None, // no-activity branch → plain runtime_client recovery
    )
    .await;

    assert!(
        result.is_err(),
        "no-activity spaced recovery must be shed by the limiter",
    );
    assert!(
        captured_pod_creates
            .lock()
            .expect("capture mutex poisoned")
            .is_empty(),
        "no pod may be recreated when the no-activity spaced path is admission-rejected",
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn control_runtime_client_propagates_admission_rejection_without_recreating_pod()
-> Result<(), BoxError> {
    // The control-plane path's fallback arm must not swallow the recovery
    // admission rejection: for a `started` k8s sandbox with a lost pod, the
    // first runtime_client charges and is rejected (429). If that 429 fell
    // into the dormant-wake fallback, `charge_control_wake_activation` is a
    // no-op for `started` and `wake_execution` would recreate the pod
    // anyway — re-opening the exact bypass this PR closes.
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let pool = db.pool.clone();
    let sandbox_id = SandboxId::new();
    insert_unplaced_k8s_sandbox(&pool, sandbox_id, "started").await?;

    let captured_pod_creates = Arc::new(Mutex::new(Vec::new()));
    let substrate = Substrate::from_kubernetes(substrate_with_store_and_client(
        pool.clone(),
        mock_kubernetes_client(Arc::clone(&captured_pod_creates)),
    ));
    let admission = crate::cluster_admission::ClusterSandboxAdmission::with_config(
        // Direct is only a placeholder capacity source: it reports zero eligible nodes,
        // as a synced, empty Kubernetes node cache would.
        Substrate::from_direct(crate::controllers::substrate::direct::DirectSubstrate::new(
            pool.clone(),
        )),
        crate::test_support::enabled_config(),
        pplx_space_feature_flags::FeatureFlagClient::disabled(),
    );
    let controller = crate::controllers::sandbox::SandboxController::with_cluster_admission(
        substrate, admission,
    );

    let mut sandbox = test_sandbox_with_lifecycle("started");
    sandbox.id = sandbox_id;
    sandbox.managed_by = "k8s".to_string();

    let result = controller
        .control_runtime_client(
            &pplx_space_postgres_pool::Db::from(pool.clone()),
            &sandbox,
            crate::controllers::sandbox::lifecycle::SandboxAction::Update,
        )
        .await;

    assert!(
        result.is_err(),
        "control path must surface the admission rejection, not fall back to wake",
    );
    assert_eq!(
        result.err().map(|err| err.status()),
        Some(axum::http::StatusCode::TOO_MANY_REQUESTS),
        "the rejection must propagate as a 429, not be swallowed by the wake fallback",
    );
    assert!(
        captured_pod_creates
            .lock()
            .expect("capture mutex poisoned")
            .is_empty(),
        "no pod may be recreated when the control-path recovery is admission-rejected",
    );
    Ok(())
}

/// Admits every charge and decides only the live cap, through a real cap.
struct LiveCapOnly(crate::client_live_cap::ClientLiveCap);

fn live_cap_rejection(
    refusal: crate::client_live_cap::LiveCapRefusal,
) -> crate::controllers::substrate::ActivationAdmissionRejection {
    crate::controllers::substrate::ActivationAdmissionRejection::new(
        refusal.message,
        Some(refusal.retry_after),
        crate::controllers::substrate::ActivationRejectionKind::LiveCap,
    )
}

impl crate::controllers::substrate::ActivationAdmission for LiveCapOnly {
    fn admit(
        &self,
        _class: crate::controllers::substrate::ActivationAdmissionClass,
    ) -> crate::controllers::substrate::ActivationAdmissionFuture<'_> {
        Box::pin(async { Ok(()) })
    }

    fn reserve_live(
        &self,
        client: pplx_space_accounts::ClientId,
        sandbox: SandboxId,
    ) -> crate::controllers::substrate::LiveCapFuture<'_> {
        Box::pin(async move {
            self.0
                .reserve(&client, sandbox)
                .await
                .map_err(live_cap_rejection)
        })
    }

    fn precheck_live(
        &self,
        client: pplx_space_accounts::ClientId,
        sandbox: SandboxId,
    ) -> crate::controllers::substrate::ActivationAdmissionFuture<'_> {
        Box::pin(async move {
            self.0
                .precheck(&client, sandbox)
                .await
                .map_err(live_cap_rejection)
        })
    }

    fn live_cap_configured(&self) -> bool {
        true
    }
}

/// The member TTL the disconnected-reservation tests give their cap.
/// Redis's clock decides expiry, so they wait out real time.
///
/// The renewer ticks every third of a TTL from when it starts, after the
/// reservation lands, while the member's expiry already runs in Redis.
/// The member lapses only if no renewal reaches Redis within a full TTL
/// of the previous write, and the renewer's startup, scheduling and Redis
/// latency all come out of that TTL.
///
/// The tests check two TTLs after the cancel. A renewal refuses a member
/// that has already lapsed, so a member renewed only once expires less
/// than two TTLs after its reservation, before the check: only repeated
/// renewal keeps it counted that long.
const DISCONNECTED_RESERVATION_TTL: Duration = Duration::from_millis(600);

/// A restore's live-cap reservation moves into its detached leader, so a
/// caller that disconnects while the pod is still being created doesn't
/// stop its renewal: past the member's TTL the restore still counts.
#[tokio::test(flavor = "current_thread")]
async fn a_disconnected_restore_keeps_its_live_cap_reservation() -> Result<(), BoxError> {
    let Some((_node, redis_url)) = pplx_space_db_test_fixtures::try_redis_url().await? else {
        return Ok(());
    };
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let pool = db.pool.clone();
    let sandbox_id = SandboxId::new();
    insert_unplaced_k8s_sandbox(&pool, sandbox_id, "suspended").await?;
    insert_ready_full_snapshot_relative_to_lifecycle(
        &pool,
        sandbox_id,
        "s3://space-test/suspend-snapshots/disconnected-reservation?region=us-east-1",
        0,
        Uuid::now_v7(),
    )
    .await?;
    let request_started = Arc::new(Semaphore::new(0));
    let release_request = Arc::new(Semaphore::new(0));
    let substrate = substrate_with_store_and_client(
        pool.clone(),
        blocking_failed_pod_create_kubernetes_client(
            Arc::new(AtomicUsize::new(0)),
            Arc::clone(&request_started),
            Arc::clone(&release_request),
        ),
    );
    let leader_tasks = task_tracker(&substrate);
    let ttl = DISCONNECTED_RESERVATION_TTL;
    let cap = crate::client_live_cap::ClientLiveCap::for_tests(
        Substrate::from_kubernetes(KubernetesSubstrate::with_seeded_caches(
            pool.clone(),
            inert_kubernetes_client(),
            1,
            Vec::new(),
        )),
        &redis_url,
        "alpha",
        std::num::NonZeroU64::new(1).expect("nonzero"),
        ttl,
    );
    let admission = Arc::new(LiveCapOnly(cap.clone()));
    let alpha = pplx_space_accounts::ClientId::parse("alpha")?;
    let charge = crate::controllers::substrate::RecoveryCharge::enforce(
        Some(&admission),
        crate::controllers::substrate::CapPolicy::ReserveAtClaim,
        crate::controllers::substrate::ActivationAttribution::resolve(
            crate::controllers::substrate::ActivationClient::Client(alpha.clone()),
            None,
        ),
    );

    let handler = tokio::spawn(async move {
        restore_for_user(
            &substrate,
            SandboxApiMetricIdentity::ecw("resume"),
            sandbox_id,
            ActivationOptions {
                blocking: true,
                ready_timeout: Duration::from_secs(5),
            },
            charge,
            SandboxLifecycle::Started,
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(5), request_started.acquire())
        .await
        .expect("the restore must reach its pod create")?
        .forget();
    handler.abort();
    assert!(
        handler
            .await
            .expect_err("handler must be cancelled")
            .is_cancelled()
    );
    tokio::time::sleep(ttl * 2).await;
    cap.precheck(&alpha, SandboxId::new())
        .await
        .expect_err("the detached restore still holds its slot past the TTL");

    release_request.add_permits(1);
    tokio::time::timeout(Duration::from_secs(5), async {
        while !leader_tasks.is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("detached restore leader must finish");
    Ok(())
}

/// A reservation a request took at entry rides in its charge, so a wake
/// that goes on in a detached task after the request disconnects (the
/// implicit wake's leader, or a coalesced run) keeps it renewed: past the
/// member's TTL the wake still counts.
#[rstest::rstest]
#[case::implicit_wake(Some(ExecutionActivityKind::Access))]
#[case::coalesced_wake(None)]
#[tokio::test(flavor = "current_thread")]
async fn a_disconnected_wake_keeps_the_reservation_its_request_took(
    #[case] activity: Option<ExecutionActivityKind>,
) -> Result<(), BoxError> {
    let Some((_node, redis_url)) = pplx_space_db_test_fixtures::try_redis_url().await? else {
        return Ok(());
    };
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let pool = db.pool.clone();
    let sandbox_id = SandboxId::new();
    insert_unplaced_k8s_sandbox(&pool, sandbox_id, "suspended").await?;
    insert_ready_full_snapshot_relative_to_lifecycle(
        &pool,
        sandbox_id,
        "s3://space-test/suspend-snapshots/disconnected-wake-reservation?region=us-east-1",
        0,
        Uuid::now_v7(),
    )
    .await?;
    let sandbox = fetch_sandbox(&pool, sandbox_id)
        .await?
        .expect("inserted sandbox must be visible");
    let request_started = Arc::new(Semaphore::new(0));
    let release_request = Arc::new(Semaphore::new(0));
    let substrate = substrate_with_store_and_client(
        pool.clone(),
        blocking_failed_pod_create_kubernetes_client(
            Arc::new(AtomicUsize::new(0)),
            Arc::clone(&request_started),
            Arc::clone(&release_request),
        ),
    );
    let leader_tasks = task_tracker(&substrate);
    let ttl = DISCONNECTED_RESERVATION_TTL;
    let cap = crate::client_live_cap::ClientLiveCap::for_tests(
        Substrate::from_kubernetes(KubernetesSubstrate::with_seeded_caches(
            pool.clone(),
            inert_kubernetes_client(),
            1,
            Vec::new(),
        )),
        &redis_url,
        "alpha",
        std::num::NonZeroU64::new(1).expect("nonzero"),
        ttl,
    );
    let admission = Arc::new(LiveCapOnly(cap.clone()));
    let alpha = pplx_space_accounts::ClientId::parse("alpha")?;
    // As an entry site does: reserve, mark that the substrate call comes
    // next, and hand the reservation to the charge.
    let mut entry = cap
        .reserve(&alpha, sandbox_id)
        .await?
        .expect("admitted under the cap");
    entry.pod_may_exist();
    let live = crate::client_live_cap::LiveHandoff::new(Some(entry));
    let charge = crate::controllers::substrate::RecoveryCharge::enforce(
        Some(&admission),
        crate::controllers::substrate::CapPolicy::Reserved,
        crate::controllers::substrate::ActivationAttribution::resolve(
            crate::controllers::substrate::ActivationClient::Client(alpha.clone()),
            None,
        ),
    )
    .with_live(&live);

    let handler = tokio::spawn(async move {
        // The request's own handle goes with it when it's cancelled.
        let _live = live;
        wake_with_activity(
            &substrate,
            &sandbox,
            Duration::from_secs(5),
            SandboxApiMetricIdentity::ecw("connect"),
            charge,
            activity,
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(5), request_started.acquire())
        .await
        .expect("the wake must reach its pod create")?
        .forget();
    handler.abort();
    assert!(
        handler
            .await
            .expect_err("handler must be cancelled")
            .is_cancelled()
    );
    tokio::time::sleep(ttl * 2).await;
    cap.precheck(&alpha, SandboxId::new())
        .await
        .expect_err("the detached wake still holds its slot past the TTL");

    release_request.add_permits(1);
    tokio::time::timeout(Duration::from_secs(5), async {
        while !leader_tasks.is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the detached wake must finish");
    Ok(())
}
