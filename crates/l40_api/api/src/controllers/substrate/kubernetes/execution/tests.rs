use super::super::pod_ops::WakeDispatchStatus;
use super::*;

/// A follower whose every join ends `Claimable` must keep backing off
/// across laps rather than restarting at the initial delay per join.
#[tokio::test(start_paused = true)]
async fn user_restore_poll_backoff_carries_across_claimable_laps() {
    let mut backoff = RecoveryJoinBackoff::new(RecoveryJoinBackoffPolicy::default());

    let mut lap_delays = Vec::new();
    for _ in 0..3 {
        let lap_started = Instant::now();
        tokio::time::sleep(backoff.next_delay()).await;
        lap_delays.push(lap_started.elapsed());
    }

    assert_eq!(
        lap_delays,
        vec![
            Duration::from_millis(100),
            Duration::from_millis(200),
            Duration::from_millis(400),
        ],
        "the poll delay must carry and grow across Claimable laps, not \
         restart at the initial delay on every rejoin",
    );
}

/// A wake that lost a lock race must not revert the row to `suspended`.
///
/// The statements that raise it on this path run after `wake_sandbox` already
/// returned success, so the pod and VM are live. `suspended` is swept by
/// neither the orphaned-sandbox reconciler nor the transient-lifecycle
/// sweeper, so reverting orphans a running VM — and since the caller gets a
/// retryable 503, it is simultaneously invited to start a second restore
/// against the same sandbox.
///
/// The predicate is an exclusion list, so this asserts membership rather than
/// a status: a variant absent from it reverts, which is how `LockContention`
/// came to revert when it was added. The `Conflict` half is the contrast that
/// makes the assertion mean something — without it, a predicate that returned
/// `false` for everything would pass.
///
/// Every case passes `NotDispatched` deliberately. `MayHaveLanded` makes
/// `operation_release_is_safe` false, which short-circuits the whole predicate
/// to `false` before the error is examined at all — so asserting the
/// contention case under `MayHaveLanded` would pass without the exclusion-list
/// arm existing. `NotDispatched` is the one value that lets the dispatch gate
/// through and leaves this arm as the only thing preventing the revert.
#[test]
fn a_contended_wake_does_not_revert_the_row_to_suspended() {
    assert!(
        !wake_failure_should_revert_to_suspended(
            Some(&SubstrateError::LockContention {
                message: "lost race after the wake landed".to_string(),
            }),
            WakeDispatchStatus::NotDispatched,
        ),
        "reverting here orphans a live VM and invites a duplicate restore"
    );

    // A genuinely clean failure still reverts: the restore did not take, so
    // `suspended` is the accurate durable state. This is also what proves the
    // dispatch gate above is open, not doing the work for us.
    assert!(
        wake_failure_should_revert_to_suspended(
            Some(&SubstrateError::Conflict {
                message: "wake failed before live work landed".to_string(),
            }),
            WakeDispatchStatus::NotDispatched,
        ),
        "the exclusion list must not have swallowed the clean-failure case"
    );

    // And a fresh-from-suspended claim inherits the same answer, so the
    // restore path cannot revert what the wake path preserved.
    assert!(
        !restore_failure_should_revert_to_suspended(
            Some(RestoreClaim::FreshFromSuspended {
                restore_lease_token: Some(uuid::Uuid::now_v7()),
            }),
            Some(&SubstrateError::LockContention {
                message: "lost race after the wake landed".to_string(),
            }),
            WakeDispatchStatus::NotDispatched,
        ),
        "the restore wrapper delegates to the wake predicate; if this diverges \
         one path reverts a live VM the other preserved"
    );

    // `RestoreContextUnavailable` is sandbox-manager's pre-stage
    // unordered-source refusal: the refused send booted no VM. When it was
    // the only send, a fresh claim reverts and retires its pod instead of
    // blocking `restore_pin` behind an active execution. An earlier send of
    // the same Wake may still be landing, and keeps the claim for it.
    for (dispatch, reverts) in [
        (WakeDispatchStatus::NotDispatched, true),
        (WakeDispatchStatus::RefusedBeforeStaging, true),
        (WakeDispatchStatus::MayHaveLanded, false),
    ] {
        assert_eq!(
            restore_failure_should_revert_to_suspended(
                Some(RestoreClaim::FreshFromSuspended {
                    restore_lease_token: Some(uuid::Uuid::now_v7()),
                }),
                Some(&SubstrateError::RestoreContextUnavailable {
                    message: "sandbox captures can't be ordered".to_string(),
                }),
                dispatch,
            ),
            reverts,
            "an unordered-source refusal with dispatch {dispatch:?}"
        );
    }
}

#[tokio::test]
async fn pre_wake_restore_annotation_get_503_keeps_restoring_and_releases_lease()
-> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    use std::sync::atomic::AtomicUsize;

    use axum::http::{Method, StatusCode};
    use pplx_space_sql_locator::sql;

    use crate::controllers::substrate::RecoveryCharge;
    use crate::controllers::substrate::kubernetes::sandbox_pod_view::SandboxPodKey;
    use crate::controllers::substrate::kubernetes::scripted_test_doubles::{
        kube_status, pod_reply, scripted_kube_client,
    };
    use crate::controllers::substrate::kubernetes::test_substrate::{
        TEST_SANDBOX_NAMESPACE, substrate_with_pod_cache_feed,
    };
    use crate::controllers::substrate::kubernetes::tests::insert_test_sandbox_row;
    use crate::metrics::sandbox::api::SandboxApiMetricIdentity;

    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    insert_test_sandbox_row(&db.pool, sandbox_id, "suspended").await?;

    let pod_uid = Uuid::now_v7().to_string();
    let pod_uid_for_api = pod_uid.clone();
    let storage_uri = "s3://space-test/snap?region=us-east-1";
    let pod_gets = Arc::new(AtomicUsize::new(0));
    let pod_gets_for_api = Arc::clone(&pod_gets);
    let pods_prefix = format!("/api/v1/namespaces/{TEST_SANDBOX_NAMESPACE}/pods/");
    let (client, _log) = scripted_kube_client(move |req| {
        if req.method == Method::GET && req.path.starts_with(&pods_prefix) {
            if pod_gets_for_api.fetch_add(1, Ordering::SeqCst) == 0 {
                kube_status(StatusCode::SERVICE_UNAVAILABLE, "ServiceUnavailable")
            } else {
                let pod: k8s_openapi::api::core::v1::Pod =
                    serde_json::from_value(serde_json::json!({
                        "apiVersion": "v1",
                        "kind": "Pod",
                        "metadata": {
                            "name": req.path.rsplit('/').next().unwrap_or("pod"),
                            "namespace": TEST_SANDBOX_NAMESPACE,
                            "uid": pod_uid_for_api,
                            "annotations": {
                                SandboxPodKey::SuspendRestoreStorageUri.as_str(): storage_uri,
                            },
                        },
                        "status": {
                            "phase": "Running",
                            "podIP": "10.244.0.10",
                        },
                    }))
                    .expect("valid pod fixture");
                pod_reply(&pod)
            }
        } else {
            kube_status(StatusCode::FORBIDDEN, "Forbidden")
        }
    });
    let (substrate, _feed) =
        substrate_with_pod_cache_feed(db.pool.clone(), client, 9090, Vec::new(), true);

    let initial_claim = substrate
        .store
        .begin_restore_lifecycle(sandbox_id, false)
        .await?;
    let initial_token = initial_claim
        .restore_lease_token()
        .expect("fresh restore claim carries a lease token");
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET restore_lease_expires_at = NOW() - INTERVAL '1 second'
          WHERE id = $1"
    ))
    .bind(sandbox_id)
    .execute(&db.pool)
    .await?;
    let exec = substrate
        .store
        .ensure_active_execution_row(sandbox_id)
        .await?;
    substrate
        .store
        .persist_pod_metadata(
            sandbox_id,
            exec.generation,
            Some(&pod_uid),
            Some("10.244.0.10"),
            None,
        )
        .await?;
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET updated_at = NOW() - INTERVAL '301 seconds'
          WHERE sandbox_id = $1 AND generation = $2"
    ))
    .bind(sandbox_id)
    .bind(exec.generation)
    .execute(&db.pool)
    .await?;
    let sandbox = substrate.store.require_sandbox(sandbox_id).await?;

    let err = substrate
        .wake_execution_with_metric_identity(
            &sandbox,
            Duration::from_secs(5),
            SandboxApiMetricIdentity::ecw("connect"),
            RecoveryCharge::exempt_for_tests(),
        )
        .await
        .expect_err("503 restore-annotation GET fails before Wake");
    assert!(
        matches!(&err, SubstrateError::Unavailable { message } if has_kube_api_error_marker(message)),
        "expected Kubernetes-API Unavailable, got {err:?}"
    );
    assert_eq!(pod_gets.load(Ordering::SeqCst), 1);

    let after_503 = substrate.store.require_sandbox(sandbox_id).await?;
    assert_eq!(after_503.lifecycle, "restoring");
    let mut tx = db.pool.begin().await?;
    let failed_redrive_token =
        pplx_space_sandbox_store::restore_lease::lock_restore_lease_token(&mut *tx, sandbox_id)
            .await?
            .ok_or("no sandbox row")?;
    tx.commit().await?;
    assert_ne!(failed_redrive_token, Some(initial_token));

    // Once the scripted pod GET recovers, the next attempt immediately claims a
    // fresh redrive lease rather than joining the exited attempt's 60s TTL.
    let next_claim = substrate
        .store
        .begin_restore_lifecycle(sandbox_id, false)
        .await?;
    let next_token = match next_claim {
        RestoreClaim::RedroveRestoring {
            restore_lease_token: Some(token),
        } => token,
        other => panic!("expected RedroveRestoring with lease token, got {other:?}"),
    };
    assert_ne!(Some(next_token), failed_redrive_token);
    let recovered_plan = substrate
        .suspend_restore_plan(&after_503, RestoreSnapshotChoice::SourceNodeOrFresh)
        .await?;
    assert_eq!(recovered_plan.storage_uri.as_deref(), Some(storage_uri));
    assert_eq!(pod_gets.load(Ordering::SeqCst), 2);
    Ok(())
}
