//! `GET` and `PUT /runtime-environments/restore-upgrade`: the flag reads as
//! paused until enabled, enabling needs `If-Match`, pausing doesn't, every
//! accepted write bumps the generation and is audited, and refused writes
//! change nothing.

use super::*;

const PATH: &str = "/admin/api/v1/runtime-environments/restore-upgrade";

fn enable(reason: &str) -> Value {
    json!({"action": "enable", "reason": reason})
}

fn pause(reason: &str) -> Value {
    json!({"action": "pause", "reason": reason})
}

async fn enabled_in_store(pool: &PgPool) -> TestResult<bool> {
    Ok(policy_store::get_upgrade_on_restore_enabled(pool).await?)
}

/// `(status_code, count)` of the persisted audit events for this route.
async fn audited(pool: &PgPool) -> TestResult<Vec<(i32, usize)>> {
    let events = pplx_space_admin_audit_store::list_newest(
        pool,
        pplx_space_admin_audit_store::count(pool).await?,
    )
    .await?;
    let mut counts = BTreeMap::<i32, usize>::new();
    for event in events.iter().filter(|event| {
        event
            .path
            .ends_with("/runtime-environments/restore-upgrade")
            && event.method == "PUT"
    }) {
        *counts.entry(event.status_code).or_default() += 1;
    }
    Ok(counts.into_iter().collect())
}

#[tokio::test(flavor = "current_thread")]
async fn enable_needs_if_match_and_pause_always_goes_through() -> TestResult {
    let Some(h) = harness().await? else {
        return Ok(());
    };

    let (status, body) = h.get(PATH).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body,
        json!({"state": "paused", "enabled": false, "generation": 0, "policy_last_change": null})
    );

    // Enabling without If-Match is refused and writes nothing.
    let (status, body) = h.put(PATH, enable("canary")).await;
    assert_eq!(status, StatusCode::PRECONDITION_REQUIRED, "{body}");
    assert_error_contains(&body, "If-Match");
    assert_eq!(h.generation().await?, 0);

    // With the generation read, in either If-Match form.
    let (status, body) = h.put_if_match(PATH, enable("canary"), "\"0\"").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body,
        json!({"state": "enabled", "enabled": true, "generation": 1})
    );
    assert!(enabled_in_store(&h.db.pool).await?);

    let (status, body) = h.get(PATH).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["state"], "enabled");
    assert_eq!(body["enabled"], true);
    assert_eq!(body["generation"], 1);
    assert_eq!(body["policy_last_change"]["reason"], "canary");
    assert_eq!(
        body["policy_last_change"]["updated_by_user_id"],
        json!(h.user_id.to_string())
    );

    // A stale If-Match is refused, even on a pause, and changes nothing.
    let (status, body) = h.put_if_match(PATH, pause("stale"), "0").await;
    assert_eq!(status, StatusCode::PRECONDITION_FAILED, "{body}");
    assert_error_contains(&body, "generation 1, not 0");
    assert_eq!(h.generation().await?, 1);
    assert!(enabled_in_store(&h.db.pool).await?);

    // A pause naming the current generation goes through.
    let (status, body) = h.put_if_match(PATH, pause("rollback"), "1").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body,
        json!({"state": "paused", "enabled": false, "generation": 2})
    );
    assert!(!enabled_in_store(&h.db.pool).await?);

    // So does one without If-Match; pausing again bumps the generation and
    // keeps its reason.
    let (status, body) = h.put(PATH, pause("still paused")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["generation"], 3);
    let (_, body) = h.get(PATH).await;
    assert_eq!(body["state"], "paused");
    assert_eq!(body["policy_last_change"]["reason"], "still paused");

    // Every write is audited, refusals included.
    assert_eq!(audited(&h.db.pool).await?, [(200, 3), (412, 1), (428, 1)]);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn invalid_requests_are_refused_and_change_nothing() -> TestResult {
    let Some(h) = harness().await? else {
        return Ok(());
    };
    for (body, if_match, expected) in [
        (
            json!({"action": "resume", "reason": "r"}),
            Some("0"),
            "unknown variant",
        ),
        (json!({"action": "pause"}), None, "missing field"),
        (
            json!({"action": "pause", "reason": "r", "strand": true}),
            None,
            "unknown field",
        ),
        (
            json!({"action": "enable", "reason": ""}),
            Some("0"),
            "reason",
        ),
        (pause("r"), Some("\"0"), "If-Match"),
    ] {
        let (status, response) = match if_match {
            Some(if_match) => h.put_if_match(PATH, body.clone(), if_match).await,
            None => h.put(PATH, body.clone()).await,
        };
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}: {response}");
        assert_error_contains(&response, expected);
    }
    assert_eq!(h.generation().await?, 0);
    assert!(!enabled_in_store(&h.db.pool).await?);

    // Only a managing-org admin reads or writes it.
    let (_, member_token) =
        insert_session_user(&h.db.pool, pplx_space_accounts_store::UserRole::Member).await?;
    for (method, body) in [(Method::GET, None), (Method::PUT, Some(pause("r")))] {
        let (status, response) = call(&h.app, &member_token, method, PATH, body).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{response}");
    }
    assert_eq!(h.generation().await?, 0);
    Ok(())
}

/// Before the config column's migration (or after its rollback) the flag reads as
/// paused and a write answers 503 without bumping the generation.
#[tokio::test(flavor = "current_thread")]
async fn without_the_config_column_status_reads_paused_and_writes_are_unavailable() -> TestResult {
    let Some(h) = harness().await? else {
        return Ok(());
    };
    sqlx::query(sql!(
        "ALTER TABLE runtime_environment_policy DROP COLUMN config"
    ))
    .execute(&h.db.pool)
    .await?;

    let (status, body) = h.get(PATH).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["state"], "paused");
    assert_eq!(body["generation"], 0);

    for (body, if_match) in [(pause("r"), None), (enable("r"), Some("0"))] {
        let (status, response) = match if_match {
            Some(if_match) => h.put_if_match(PATH, body, if_match).await,
            None => h.put(PATH, body).await,
        };
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{response}");
        assert_error_contains(&response, "migration");
    }
    assert_eq!(h.generation().await?, 0);
    assert_eq!(audited(&h.db.pool).await?, [(503, 2)]);
    Ok(())
}

/// A write whose in-transaction audit event can't persist rolls back.
#[tokio::test(flavor = "current_thread")]
async fn a_write_whose_audit_event_fails_rolls_back() -> TestResult {
    let Some(h) = harness().await? else {
        return Ok(());
    };
    let pool = &h.db.pool;
    sqlx::query(sql!(
        "CREATE FUNCTION fail_restore_upgrade_audit() RETURNS trigger AS $$ \
         BEGIN IF NEW.status_code = 200 THEN RAISE EXCEPTION 'audit'; END IF; RETURN NEW; END; \
         $$ LANGUAGE plpgsql"
    ))
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "CREATE TRIGGER reject_restore_upgrade_audit BEFORE INSERT ON admin_audit_events \
         FOR EACH ROW EXECUTE FUNCTION fail_restore_upgrade_audit()"
    ))
    .execute(pool)
    .await?;

    let (status, body) = h.put_if_match(PATH, enable("canary"), "0").await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
    assert_eq!(h.generation().await?, 0);
    assert!(!enabled_in_store(pool).await?);
    // The middleware records the failure instead.
    assert_eq!(audited(pool).await?, [(500, 1)]);
    Ok(())
}

/// A stored flag of the wrong type fails the read instead of reading as
/// paused, and a pause replaces it.
#[tokio::test(flavor = "current_thread")]
async fn a_flag_of_the_wrong_type_fails_the_read_and_a_pause_repairs_it() -> TestResult {
    let Some(h) = harness().await? else {
        return Ok(());
    };
    sqlx::query(sql!(
        "UPDATE runtime_environment_policy
            SET config = '{\"upgrade_on_restore_enabled\": \"yes\"}'::jsonb
          WHERE singleton"
    ))
    .execute(&h.db.pool)
    .await?;

    let (status, body) = h.get(PATH).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
    assert_error_contains(&body, "config is invalid");

    let (status, body) = h.put(PATH, pause("repair")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = h.get(PATH).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["state"], "paused");
    assert_eq!(body["generation"], 1);
    Ok(())
}

/// A stored config that isn't an object fails the read, and a write refuses
/// it without writing: there's no key to set in it.
#[tokio::test(flavor = "current_thread")]
async fn a_config_that_isnt_an_object_fails_the_read_and_refuses_writes() -> TestResult {
    let Some(h) = harness().await? else {
        return Ok(());
    };
    sqlx::query(sql!(
        "UPDATE runtime_environment_policy SET config = '[]'::jsonb WHERE singleton"
    ))
    .execute(&h.db.pool)
    .await?;

    let (status, body) = h.get(PATH).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
    assert_error_contains(&body, "can't be read");

    for (body, if_match) in [(pause("r"), None), (enable("r"), Some("0"))] {
        let (status, response) = match if_match {
            Some(if_match) => h.put_if_match(PATH, body, if_match).await,
            None => h.put(PATH, body).await,
        };
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{response}");
        assert_error_contains(&response, "isn't an object");
        assert_error_contains(&response, "repair it by hand");
    }
    assert_eq!(h.generation().await?, 0);
    let stored: String = sqlx::query_scalar(sql!(
        "SELECT config::text FROM runtime_environment_policy WHERE singleton"
    ))
    .fetch_one(&h.db.pool)
    .await?;
    assert_eq!(stored, "[]");
    assert_eq!(audited(&h.db.pool).await?, [(500, 2)]);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn flag_writes_leave_the_default_and_environment_states_alone() -> TestResult {
    let Some(h) = harness().await? else {
        return Ok(());
    };
    let (e0, e1) = (environment(0), environment(1));
    let (status, body) = h.set_default(e0).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = h
        .set_state(e1, json!({"state": "deprecated", "reason": "superseded"}))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let before = policy_store::get(&h.db.pool).await?;
    assert_eq!(before.generation, 2);

    let (status, body) = h.put_if_match(PATH, enable("canary"), "2").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = h.put(PATH, pause("rollback")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    // An idempotent pause changes nothing but the generation either.
    let (status, body) = h.put(PATH, pause("still paused")).await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let after = policy_store::get(&h.db.pool).await?;
    assert_eq!(after.generation, 5);
    assert_eq!(after.default_environment, Some(e0));
    assert_eq!(after.environments, before.environments);
    assert_eq!(after.legacy_unbound_allowed, before.legacy_unbound_allowed);
    assert!(!enabled_in_store(&h.db.pool).await?);
    Ok(())
}
