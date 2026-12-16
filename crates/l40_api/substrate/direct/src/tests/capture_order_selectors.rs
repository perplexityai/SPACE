//! Capture-order restore selection, unordered refusal routing, clock-ahead
//! claim refusal, and undispatched-lease release on Direct.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use pplx_space_accounts::{ClientId, NodeId};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sbx_mgr_client::restore_source_unordered_status;
use pplx_space_sql_locator::sql;
use pplx_space_substrate::client_live_cap::LiveReservation;
use pplx_space_substrate::{
    ActivationAdmission, ActivationAdmissionClass, ActivationAdmissionRejection,
    ActivationAttribution, ActivationOptions, ActivationRejectionKind, CapPolicy, RecoveryCharge,
};
use pplx_space_test_env::TestResult;
use tonic::Status;
use uuid::Uuid;

use super::*;

#[test]
fn unordered_restore_status_is_terminal_on_remote_and_deferred_only_on_source_node() {
    let unordered = restore_source_unordered_status("captures can't be ordered");
    assert!(!should_try_next_restore_candidate(&unordered));
    assert!(matches!(
        restore_status_error(&unordered),
        SubstrateError::RestoreContextUnavailable { .. }
    ));

    assert!(source_node_refusal(
        &DirectRestoreCandidateKind::SourceNode,
        &unordered
    ));
    assert!(source_node_refusal(
        &DirectRestoreCandidateKind::SourceNode,
        &Status::not_found("no ready capture in window")
    ));
    assert!(!source_node_refusal(
        &DirectRestoreCandidateKind::RemoteSnapshot,
        &unordered
    ));
    assert!(!source_node_refusal(
        &DirectRestoreCandidateKind::RemoteSnapshot,
        &Status::not_found("missing")
    ));

    assert!(terminal_source_refusal(Some(unordered.clone()), false).is_some());
    assert!(terminal_source_refusal(Some(unordered), true).is_none());
    assert!(terminal_source_refusal(None, false).is_none());
}

async fn insert_unordered_history(
    pool: &PgPool,
    sandbox_id: SandboxId,
    source_node_id: NodeId,
) -> TestResult {
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET placement_changed_at = NOW() - INTERVAL '20 minutes'
          WHERE id = $1"
    ))
    .bind(sandbox_id.as_uuid())
    .execute(pool)
    .await?;
    // Capture with generation 1 at -10m, plus an ungenerated capture at -5m
    // (registered after the generated one, so no later execution orders it).
    for (generation, mins, key) in [(Some(1i64), 10i32, "gen1"), (None, 5i32, "ungen")] {
        let snapshot_id = insert_full_snapshot(
            pool,
            sandbox_id,
            source_node_id,
            FullSnapshot::ready(
                "9.0.0",
                &format!("s3://bucket/{sandbox_id}/{key}?region=us-east-1"),
            ),
        )
        .await?;
        sqlx::query(sql!(
            "UPDATE snapshots
                SET timestamp = NOW() - make_interval(mins => $2::INT),
                    local_artifact_id = $3,
                    artifact_kind = 'full',
                    artifact_origin = 'suspend',
                    generation = $4
              WHERE id = $1"
        ))
        .bind(snapshot_id)
        .bind(mins)
        .bind(Uuid::now_v7())
        .bind(generation)
        .execute(pool)
        .await?;
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn unordered_selection_branches_on_source_node_eligibility_and_registration() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };

    // Case 1: Ordered history where higher generation has an older timestamp
    // -> remote selection follows capture generation, not wall-clock timestamp.
    let ordered_sb = SandboxId::new();
    let ordered_src = NodeId::new();
    let ordered_alt = NodeId::new();
    insert_ready_worker(&fixture.pool, ordered_src, "127.0.0.1:1001", "9.0.0").await?;
    insert_ready_worker(&fixture.pool, ordered_alt, "127.0.0.1:1011", "9.0.0").await?;
    insert_observed_sandbox(&fixture.pool, ordered_sb, ordered_src).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET placement_changed_at = NOW() - INTERVAL '20 minutes'
          WHERE id = $1"
    ))
    .bind(ordered_sb.as_uuid())
    .execute(&fixture.pool)
    .await?;
    let gen2_uri = format!("s3://bucket/{ordered_sb}/gen2?region=us-east-1");
    for (generation, mins, uri) in [
        (
            1i64,
            2i32,
            format!("s3://bucket/{ordered_sb}/gen1?region=us-east-1"),
        ),
        (2i64, 10i32, gen2_uri.clone()),
    ] {
        let snap_id = insert_full_snapshot(
            &fixture.pool,
            ordered_sb,
            ordered_src,
            FullSnapshot::ready("9.0.0", &uri),
        )
        .await?;
        sqlx::query(sql!(
            "UPDATE snapshots
                SET timestamp = NOW() - make_interval(mins => $2::INT),
                    local_artifact_id = $3,
                    artifact_kind = 'full',
                    artifact_origin = 'suspend',
                    generation = $4
              WHERE id = $1"
        ))
        .bind(snap_id)
        .bind(mins)
        .bind(Uuid::now_v7())
        .bind(generation)
        .execute(&fixture.pool)
        .await?;
    }
    let (candidates, remote_selected) = fixture
        .substrate
        .direct_restore_candidate_selection(ordered_sb, false)
        .await?;
    assert!(remote_selected);
    let remote = candidates
        .iter()
        .find(|c| c.kind == DirectRestoreCandidateKind::RemoteSnapshot)
        .expect("remote candidate selected");
    assert_eq!(remote.node.id, ordered_alt);
    assert_eq!(remote.storage_uri.as_deref(), Some(gen2_uri.as_str()));

    // Case 2: Source node is still registered but not ready/eligible ->
    // transient 503 (`Unavailable`).
    let unready_sb = SandboxId::new();
    let unready_node = NodeId::new();
    insert_ready_worker(&fixture.pool, unready_node, "127.0.0.1:1002", "9.0.0").await?;
    sqlx::query(sql!("UPDATE nodes SET state = 'draining' WHERE id = $1"))
        .bind(unready_node)
        .execute(&fixture.pool)
        .await?;
    insert_observed_sandbox(&fixture.pool, unready_sb, unready_node).await?;
    insert_unordered_history(&fixture.pool, unready_sb, unready_node).await?;
    let err = fixture
        .substrate
        .direct_restore_candidate_selection(unready_sb, false)
        .await
        .expect_err("registered but ineligible source node must return Unavailable");
    assert!(
        matches!(err, SubstrateError::Unavailable { .. }),
        "expected Unavailable, got {err:?}"
    );

    // Case 3: Source node is deregistered (`deleted` tombstone) -> terminal
    // 412 (`RestoreContextUnavailable`).
    let gone_sb = SandboxId::new();
    let gone_node = NodeId::new();
    insert_ready_worker(&fixture.pool, gone_node, "127.0.0.1:1003", "9.0.0").await?;
    insert_observed_sandbox(&fixture.pool, gone_sb, gone_node).await?;
    insert_unordered_history(&fixture.pool, gone_sb, gone_node).await?;
    sqlx::query(sql!("UPDATE nodes SET state = 'deleted' WHERE id = $1"))
        .bind(gone_node)
        .execute(&fixture.pool)
        .await?;
    let err = fixture
        .substrate
        .direct_restore_candidate_selection(gone_sb, false)
        .await
        .expect_err("deregistered source node must return RestoreContextUnavailable");
    assert!(
        matches!(err, SubstrateError::RestoreContextUnavailable { .. }),
        "expected RestoreContextUnavailable, got {err:?}"
    );

    Ok(())
}

struct CountingAdmission {
    charges: AtomicUsize,
    refuse: bool,
}

impl ActivationAdmission for CountingAdmission {
    fn admit(
        &self,
        _class: ActivationAdmissionClass,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<(), ActivationAdmissionRejection>> + Send>,
    > {
        self.charges.fetch_add(1, Ordering::SeqCst);
        let refuse = self.refuse;
        Box::pin(async move {
            if refuse {
                Err(ActivationAdmissionRejection::new(
                    "admission refused in test".to_string(),
                    Some(Duration::from_secs(1)),
                    ActivationRejectionKind::RateLimited,
                ))
            } else {
                Ok(())
            }
        })
    }

    fn reserve_live(
        &self,
        _client_id: ClientId,
        _sandbox_id: SandboxId,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<Option<LiveReservation>, ActivationAdmissionRejection>,
                > + Send,
        >,
    > {
        Box::pin(async { Ok(None) })
    }

    fn precheck_live(
        &self,
        _client_id: ClientId,
        _sandbox_id: SandboxId,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<(), ActivationAdmissionRejection>> + Send>,
    > {
        Box::pin(async { Ok(()) })
    }

    fn live_cap_configured(&self) -> bool {
        false
    }
}

#[tokio::test(flavor = "current_thread")]
async fn direct_restore_clock_ahead_spends_no_admission_and_admission_refusal_releases_lease()
-> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };

    // 1. Capture stamped ahead of database clock -> `LockContention` (503) and
    //    zero admission charges.
    let clock_sb = SandboxId::new();
    let node_id = NodeId::new();
    insert_ready_worker(&fixture.pool, node_id, "127.0.0.1:1004", "9.0.0").await?;
    insert_observed_sandbox(&fixture.pool, clock_sb, node_id).await?;
    let future_snap = insert_full_snapshot(
        &fixture.pool,
        clock_sb,
        node_id,
        FullSnapshot::ready("9.0.0", "s3://bucket/future?region=us-east-1"),
    )
    .await?;
    sqlx::query(sql!(
        "UPDATE snapshots
            SET timestamp = NOW() + INTERVAL '5 minutes',
                local_artifact_id = $2,
                artifact_kind = 'full',
                artifact_origin = 'suspend',
                generation = 1
          WHERE id = $1"
    ))
    .bind(future_snap)
    .bind(Uuid::now_v7())
    .execute(&fixture.pool)
    .await?;

    let admission = Arc::new(CountingAdmission {
        charges: AtomicUsize::new(0),
        refuse: false,
    });
    let charge = RecoveryCharge::enforce(
        Some(&admission),
        CapPolicy::Check,
        ActivationAttribution::inherit_unresolved(),
    );
    let err = fixture
        .substrate
        .restore_execution_with_candidates(
            clock_sb,
            ActivationOptions {
                blocking: true,
                ready_timeout: Duration::from_secs(5),
            },
            &charge,
        )
        .await
        .err()
        .expect("capture ahead of DB clock must refuse claim");
    assert!(
        matches!(err, SubstrateError::LockContention { .. }),
        "expected LockContention, got {err:?}"
    );
    assert_eq!(admission.charges.load(Ordering::SeqCst), 0);
    assert_eq!(
        stored_sandbox(&fixture.pool, clock_sb).await?.lifecycle,
        "suspended"
    );

    // 2. When admission refuses after the claim, the undispatched lease is
    //    released immediately so the sandbox returns to `suspended` with no
    //    held lease token.
    let refused_sb = SandboxId::new();
    insert_observed_sandbox(&fixture.pool, refused_sb, node_id).await?;
    insert_full_snapshot(
        &fixture.pool,
        refused_sb,
        node_id,
        FullSnapshot::ready("9.0.0", "s3://bucket/refused?region=us-east-1"),
    )
    .await?;
    let refusing = Arc::new(CountingAdmission {
        charges: AtomicUsize::new(0),
        refuse: true,
    });
    let charge = RecoveryCharge::enforce(
        Some(&refusing),
        CapPolicy::Check,
        ActivationAttribution::inherit_unresolved(),
    );
    let err = fixture
        .substrate
        .restore_execution_with_candidates(
            refused_sb,
            ActivationOptions {
                blocking: true,
                ready_timeout: Duration::from_secs(5),
            },
            &charge,
        )
        .await
        .err()
        .expect("admission refusal must fail restore");
    assert!(
        err.to_string().contains("admission refused in test"),
        "expected admission refusal, got {err:?}"
    );
    assert_eq!(refusing.charges.load(Ordering::SeqCst), 1);
    let after = stored_sandbox(&fixture.pool, refused_sb).await?;
    assert_eq!(after.lifecycle, "suspended");
    assert_eq!(after.restore_lease_token, None);

    Ok(())
}
