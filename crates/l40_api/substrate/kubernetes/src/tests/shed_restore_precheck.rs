//! The pre-claim shed check refuses only a restore that would take its row
//! fresh from `suspended`. A request it would shed that finds a restore in
//! flight or already done still joins that restore, and only a refusal the
//! request returns is metered. A client at its live cap gets that refusal
//! first, as the claim would have given it.

use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_substrate::{
    ActivationAdmission, ActivationAdmissionClass, ActivationAdmissionFuture,
    ActivationAdmissionRejection, ActivationAttribution, ActivationRejectionKind, CapPolicy,
    LiveCapFuture, PrecheckBucketState, RecoveryCharge, RestoreExecutionOutcome, SubstrateError,
    fetch_sandbox,
};

use super::*;
use crate::metrics::sandbox::api::SandboxApiMetricIdentity;

/// A cluster limiter that is shedding: its pre-check and its charge both
/// refuse as `RateLimited`. Counts the charges and records the metered
/// pre-check refusals it sees. With `at_live_cap`, a live cap is configured
/// and its pre-check refuses.
#[derive(Default)]
struct Shedding {
    at_live_cap: bool,
    charges: AtomicUsize,
    metered_refusals: Mutex<Vec<Option<PrecheckBucketState>>>,
}

/// What the shedding pre-check reports it read.
const SHED_STATE: PrecheckBucketState = PrecheckBucketState {
    eligible_nodes: Some(3),
    tokens: 0.25,
};

impl Shedding {
    fn metered_refusals(&self) -> Vec<Option<PrecheckBucketState>> {
        self.metered_refusals
            .lock()
            .expect("refusal mutex poisoned")
            .clone()
    }
}

fn shed() -> ActivationAdmissionRejection {
    ActivationAdmissionRejection::new(
        "shedding".to_string(),
        Some(Duration::from_secs(1)),
        ActivationRejectionKind::RateLimited,
    )
}

impl ActivationAdmission for Shedding {
    fn admit(&self, _class: ActivationAdmissionClass) -> ActivationAdmissionFuture<'_> {
        self.charges.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Err(shed()) })
    }

    fn reserve_live(
        &self,
        _client: pplx_space_accounts::ClientId,
        _sandbox: SandboxId,
    ) -> LiveCapFuture<'_> {
        Box::pin(async { Ok(None) })
    }

    fn precheck_live(
        &self,
        _client: pplx_space_accounts::ClientId,
        _sandbox: SandboxId,
    ) -> ActivationAdmissionFuture<'_> {
        let at_live_cap = self.at_live_cap;
        Box::pin(async move {
            if at_live_cap {
                return Err(ActivationAdmissionRejection::new(
                    "client live sandbox cap reached".to_string(),
                    Some(Duration::from_secs(5)),
                    ActivationRejectionKind::LiveCap,
                ));
            }
            Ok(())
        })
    }

    fn live_cap_configured(&self) -> bool {
        self.at_live_cap
    }

    fn precheck(&self, _class: ActivationAdmissionClass) -> ActivationAdmissionFuture<'_> {
        Box::pin(async { Err(shed().with_precheck_state(SHED_STATE)) })
    }

    fn record_precheck_refusal(
        &self,
        _class: ActivationAdmissionClass,
        state: Option<PrecheckBucketState>,
    ) {
        self.metered_refusals
            .lock()
            .expect("refusal mutex poisoned")
            .push(state);
    }
}

async fn subject(
    pool: &sqlx::PgPool,
) -> Result<(KubernetesSubstrate, Arc<Shedding>, Arc<AtomicUsize>), BoxError> {
    let request_count = Arc::new(AtomicUsize::new(0));
    let substrate = substrate_with_store_and_client(
        pool.clone(),
        blocking_failed_pod_create_kubernetes_client(
            Arc::clone(&request_count),
            Arc::new(tokio::sync::Semaphore::new(0)),
            Arc::new(tokio::sync::Semaphore::new(0)),
        ),
    )
    .with_recovery_join_backoff(Duration::from_millis(10), Duration::from_millis(50));
    Ok((substrate, Arc::new(Shedding::default()), request_count))
}

fn user_restore<'a>(
    substrate: &'a KubernetesSubstrate,
    sandbox_id: SandboxId,
    admission: &Arc<Shedding>,
) -> impl Future<Output = Result<RestoreExecutionOutcome, SubstrateError>> + 'a {
    user_restore_charged(
        substrate,
        sandbox_id,
        RecoveryCharge::enforce_for_tests(Some(admission)),
    )
}

fn user_restore_charged(
    substrate: &KubernetesSubstrate,
    sandbox_id: SandboxId,
    charge: RecoveryCharge,
) -> impl Future<Output = Result<RestoreExecutionOutcome, SubstrateError>> + '_ {
    substrate.restore_execution_inner(
        SandboxApiMetricIdentity::ecw("connect"),
        sandbox_id,
        pplx_space_substrate::ActivationOptions {
            blocking: true,
            ready_timeout: Duration::from_secs(5),
        },
        RestoreIntent::user(charge, WakeTarget::Explicit(SandboxLifecycle::Started)),
    )
}

/// Drive `request` until it waits on the restore `sandbox_id`'s owner holds,
/// complete that restore, and return the request's result.
async fn complete_once_joined<T>(
    substrate: &KubernetesSubstrate,
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    restore_lease_token: uuid::Uuid,
    request: impl Future<Output = T>,
) -> Result<T, BoxError> {
    let mut request = Box::pin(request);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while substrate.restore_waiters.waiter_in_flight(sandbox_id) != Some(true) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the request never waited on the restore in flight"
        );
        if let Ok(early) = tokio::time::timeout(Duration::from_millis(5), &mut request).await {
            // Returned before it joined: the caller's assertions see why.
            return Ok(early);
        }
    }
    complete_test_restore(pool, sandbox_id, restore_lease_token).await?;
    Ok(tokio::time::timeout(Duration::from_secs(5), request).await?)
}

/// A shed restore of a suspended row is refused before its claim, so the
/// charge never runs. Metered once, with what the pre-check read, unless the
/// client is at its live cap: the claim would have refused that first, as a
/// live-cap refusal the cluster limiter doesn't meter.
#[rstest::rstest]
#[case::shed_by_the_cluster(false)]
#[case::at_the_live_cap_first(true)]
#[tokio::test(flavor = "current_thread")]
async fn a_shed_restore_of_a_suspended_sandbox_is_refused_before_its_claim(
    #[case] at_live_cap: bool,
) -> Result<(), BoxError> {
    // Arrange: the claim reserves the live cap for the recorded client.
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, SandboxLifecycle::Suspended.as_str()).await?;
    let mut tx = db.pool.begin().await?;
    let recorded = pplx_space_sandbox_store::attribute_runtime::set_activating_client(
        &mut *tx,
        sandbox_id,
        Some(&pplx_space_accounts::ClientId::parse("capped-client")?),
    )
    .await?;
    tx.commit().await?;
    assert!(recorded, "the activating client was not recorded");
    let (substrate, _, request_count) = subject(&db.pool).await?;
    let admission = Arc::new(Shedding {
        at_live_cap,
        ..Shedding::default()
    });
    let charge = RecoveryCharge::enforce(
        Some(&admission),
        CapPolicy::ReserveAtClaim,
        ActivationAttribution::inherit_unresolved(),
    );

    // Act.
    let err = user_restore_charged(&substrate, sandbox_id, charge)
        .await
        .expect_err("a shed restore of a suspended row must be refused");

    // Assert.
    let (kind, metered) = if at_live_cap {
        (ActivationRejectionKind::LiveCap, vec![])
    } else {
        (ActivationRejectionKind::RateLimited, vec![Some(SHED_STATE)])
    };
    assert!(
        matches!(
            &err,
            SubstrateError::AdmissionRejected { kind: got, live_cap, .. }
                if *got == kind && *live_cap == at_live_cap
        ),
        "{err:?}"
    );
    assert_eq!(admission.metered_refusals(), metered);
    assert_eq!(admission.charges.load(Ordering::SeqCst), 0);
    assert_eq!(
        sandbox_lifecycle(&db.pool, sandbox_id).await?,
        SandboxLifecycle::Suspended.as_str()
    );
    assert_eq!(request_count.load(Ordering::SeqCst), 0);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_shed_restore_or_wake_still_joins_a_restore_in_flight() -> Result<(), BoxError> {
    for wake in [false, true] {
        // Arrange: another request holds the restore lease. The wake's
        // snapshot predates that claim, so it still reads `suspended` and
        // runs the pre-check, as a request racing the owner's claim would.
        let db = pplx_space_db_test_fixtures::pg_test_db().await?;
        let sandbox_id = SandboxId::new();
        insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, SandboxLifecycle::Suspended.as_str())
            .await?;
        let stale = fetch_sandbox(&db.pool, sandbox_id)
            .await?
            .expect("inserted sandbox must be visible");
        let token = claim_test_user_restore(&db.pool, sandbox_id, 120).await?;
        let (substrate, admission, request_count) = subject(&db.pool).await?;

        // Act: the owner completes only once the request waits on it.
        let joined = if wake {
            complete_once_joined(
                &substrate,
                &db.pool,
                sandbox_id,
                token,
                substrate.wake_execution_with_metric_identity(
                    &stale,
                    Duration::from_secs(5),
                    SandboxApiMetricIdentity::ecw("connect"),
                    RecoveryCharge::enforce_for_tests(Some(&admission)),
                ),
            )
            .await?
            .map(|binding| binding.completion)
        } else {
            complete_once_joined(
                &substrate,
                &db.pool,
                sandbox_id,
                token,
                user_restore(&substrate, sandbox_id, &admission),
            )
            .await?
            .map(|outcome| outcome.completion)
        };

        // Assert: joined, with no refusal metered and no charge.
        assert_eq!(joined?, ActivationCompletion::Joined, "wake={wake}");
        assert_eq!(admission.metered_refusals(), vec![]);
        assert_eq!(admission.charges.load(Ordering::SeqCst), 0);
        assert_eq!(request_count.load(Ordering::SeqCst), 0);
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_shed_restore_still_joins_a_restore_already_done() -> Result<(), BoxError> {
    // Arrange: another request restored the sandbox to completion.
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, SandboxLifecycle::Suspended.as_str()).await?;
    let token = claim_test_user_restore(&db.pool, sandbox_id, 120).await?;
    complete_test_restore(&db.pool, sandbox_id, token).await?;
    let (substrate, admission, request_count) = subject(&db.pool).await?;

    // Act.
    let outcome = user_restore(&substrate, sandbox_id, &admission).await?;

    // Assert.
    assert_eq!(outcome.completion, ActivationCompletion::Joined);
    assert_eq!(admission.metered_refusals(), vec![]);
    assert_eq!(admission.charges.load(Ordering::SeqCst), 0);
    assert_eq!(request_count.load(Ordering::SeqCst), 0);
    Ok(())
}
