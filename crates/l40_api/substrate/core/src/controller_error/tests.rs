use axum::{
    http::{StatusCode, header},
    response::IntoResponse,
};

use super::*;

/// `db_contention_error` is what the lock-acquiring guards across pplx-space-api
/// share, so its two dispositions are asserted once here rather than at each
/// guard. A guard that regresses to `internal_error` is caught by its own
/// end-to-end test instead.
#[tokio::test(flavor = "current_thread")]
async fn db_contention_error_separates_a_lost_lock_race_from_a_real_failure()
-> pplx_space_test_env::TestResult {
    let Some(db) = pplx_space_db_test_fixtures::try_pg_test_db().await? else {
        return Ok(());
    };

    for sqlstate in ["55P03", "40001", "40P01"] {
        let error = db_contention_error(
            "failed to lock something",
            &pplx_space_postgres_pool::DbError::from(
                pplx_space_db_test_fixtures::raise_sqlstate(&db.pool, sqlstate).await,
            ),
        );
        assert_eq!(
            error.status(),
            StatusCode::SERVICE_UNAVAILABLE,
            "{sqlstate} must be retryable"
        );
        // No database detail in the client-facing message; the log carries it.
        assert!(
            !error.to_string().contains(sqlstate),
            "{sqlstate} leaked into the response: {error}"
        );
        // Paced, and header-only. Without the hint a caller retries at RTT
        // against the row that is already contended.
        //
        // The absent *converging* marker is not observable in production
        // today — the reader of `retry_after()` returns on
        // `is_lock_contention()` first — so this pins the semantic choice
        // against a future regression rather than a current behavior: were the
        // marker set and that guard removed, contention would fold into the
        // SDK's `sandbox_timeout`, incorrectly classifying contention as a
        // timeout.
        assert_eq!(
            error.retry_after_header(),
            Some(crate::LOCK_CONTENTION_RETRY_AFTER),
            "{sqlstate} must pace the retry"
        );
        assert_eq!(
            error.retry_after(),
            None,
            "{sqlstate} left nothing converging"
        );
        assert_eq!(
            error
                .clone()
                .into_response()
                .headers()
                .get(header::RETRY_AFTER)
                .expect("a retryable 503 renders the hint"),
            "1"
        );
    }

    // A unique violation is a real conflict, not a lost race: retrying repeats
    // it, so it keeps the 500 and the context string.
    let error = db_contention_error(
        "failed to lock something",
        &pplx_space_postgres_pool::DbError::from(
            pplx_space_db_test_fixtures::raise_sqlstate(&db.pool, "23505").await,
        ),
    );
    assert_eq!(error.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert!(error.to_string().contains("failed to lock something"));
    assert_eq!(error.retry_after_header(), None);
    Ok(())
}

/// A statement timeout is a lost race only where the caller says the statement
/// does nothing but wait for a lock: `db_lock_wait_error` answers it with the
/// retryable contention 503, while `db_contention_error` keeps the 500.
#[tokio::test(flavor = "current_thread")]
async fn db_lock_wait_error_answers_a_statement_timeout_as_contention()
-> pplx_space_test_env::TestResult {
    let Some(db) = pplx_space_db_test_fixtures::try_pg_test_db().await? else {
        return Ok(());
    };
    let canceled = pplx_space_postgres_pool::DbError::from(
        pplx_space_db_test_fixtures::raise_sqlstate(&db.pool, "57014").await,
    );

    let lock_wait = db_lock_wait_error("failed to lock something", &canceled);
    assert!(lock_wait.is_lock_contention());
    assert_eq!(lock_wait.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        lock_wait.retry_after_header(),
        Some(crate::LOCK_CONTENTION_RETRY_AFTER)
    );
    assert!(!lock_wait.to_string().contains("57014"), "{lock_wait}");

    let slow = db_contention_error("failed to read something", &canceled);
    assert!(!slow.is_lock_contention());
    assert_eq!(slow.status(), StatusCode::INTERNAL_SERVER_ERROR);

    // The rest of the classification is `db_contention_error`'s.
    for (sqlstate, contention) in [("55P03", true), ("23505", false)] {
        let error = db_lock_wait_error(
            "failed to lock something",
            &pplx_space_postgres_pool::DbError::from(
                pplx_space_db_test_fixtures::raise_sqlstate(&db.pool, sqlstate).await,
            ),
        );
        assert_eq!(error.is_lock_contention(), contention, "{sqlstate}");
    }
    Ok(())
}

/// The tag the surfaces branch on is set here, and only for contention.
///
/// This is the producer half only — it asserts nothing about any surface. The
/// consumer half is
/// pplx-space-api's
/// `routes::public::tests::every_public_translator_keeps_contention_attributed_to_this_service`,
/// which drives the six translators. Both are needed: a translator can branch
/// correctly on a tag that never gets set, and the tag can be set correctly for
/// a translator that ignores it.
///
/// Why the tag exists at all: every translator branches on the status code, and
/// a contention 503 is indistinguishable from a fleet 503 that way — so before
/// `ControllerErrorKind::LockContention`, the sandboxes route reported a
/// Postgres lock race as `CapacityUnavailable`/`Cluster` ("the fleet is out of
/// capacity") and the ports/files/processes/sessions routes reported it as
/// `Node`/`BackendStatus`, blaming a node. Both put the wrong `origin` on the
/// response metrics and told the caller the wrong thing to do about it.
#[tokio::test(flavor = "current_thread")]
async fn db_contention_error_tags_only_contention_with_the_kind_surfaces_branch_on()
-> pplx_space_test_env::TestResult {
    let Some(db) = pplx_space_db_test_fixtures::try_pg_test_db().await? else {
        return Ok(());
    };
    let contended = db_contention_error(
        "failed to lock something",
        &pplx_space_postgres_pool::DbError::from(
            pplx_space_db_test_fixtures::raise_sqlstate(&db.pool, "55P03").await,
        ),
    );
    assert!(contended.is_lock_contention());
    assert_eq!(contended.status(), StatusCode::SERVICE_UNAVAILABLE);

    // A fleet 503 must not be mistaken for contention in the other direction.
    let fleet = ControllerError::service_unavailable("no capacity");
    assert!(!fleet.is_lock_contention());

    // Anything that is not contention keeps its own kind.
    let internal = db_contention_error(
        "failed to lock something",
        &pplx_space_postgres_pool::DbError::from(
            pplx_space_db_test_fixtures::raise_sqlstate(&db.pool, "23505").await,
        ),
    );
    assert!(!internal.is_lock_contention());
    assert_eq!(internal.status(), StatusCode::INTERNAL_SERVER_ERROR);
    Ok(())
}

/// The handoff refusal node-api passes on for a streamed write survives the
/// conversion, so the Native write routes can resend the held body; any other
/// `UNAVAILABLE` may have run and is not marked.
#[test]
fn a_restart_handoff_refusal_stays_marked_for_a_resend() {
    use pplx_space_native_files::FileCallFailure as _;

    let refused = ControllerError::from(
        pplx_space_sbx_mgr_client::restart_retry_on_successor_status(
            "sandbox-manager state changes are draining; retry on successor (SpacedWrite)",
        ),
    );
    assert_eq!(refused.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(refused.is_refused_for_successor());

    let unmarked = ControllerError::from(tonic::Status::unavailable("connection reset"));
    assert!(!unmarked.is_refused_for_successor());
}

/// A relay's report that it lost its connection toward the guest survives the
/// conversion, with its retry hint, so the Native routes answer it as a
/// transport failure; an unmarked `UNAVAILABLE` is not one.
#[test]
fn a_connection_a_relay_lost_stays_marked_as_a_transport_failure() {
    use pplx_space_native_files::FileCallFailure as _;

    let lost = ControllerError::from(
        pplx_space_common_grpc::RelayTransportLost.into_status("connection lost"),
    );
    assert_eq!(lost.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(lost.is_transport_lost());
    assert_eq!(
        pplx_space_native_files::FileCallFailure::retry_after(&lost),
        Some(std::time::Duration::from_secs(1))
    );

    let unmarked = ControllerError::from(tonic::Status::unavailable("connection lost"));
    assert!(!unmarked.is_transport_lost());
}

#[test]
fn gpu_capacity_unavailable_maps_to_503_with_capacity_retry_after() {
    let err = ControllerError::from(crate::SubstrateError::GpuCapacityUnavailable {
        message: "GPU capacity unavailable".to_string(),
    });
    assert_eq!(err.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(
        err.retry_after_header().is_some(),
        "GPU capacity refusal must carry a Retry-After header"
    );
    assert!(
        err.retry_after().is_none(),
        "GPU capacity refusal is header-only, not a converging-operation timeout"
    );
}
