use pplx_space_db_test_fixtures::{
    SEED_ORG_ID, SEED_USER_ID, insert_suspended_sandbox, pg_test_db,
};
use pplx_space_test_env::TestResult;
use sqlx::types::Uuid;

use super::*;
use crate::{NewSession, insert_session};

/// One of the cross-organization test orgs the database fixtures provision.
const OTHER_ORG_ID: Uuid = Uuid::from_u128(3);

/// Catches a read that filters by org, sandbox or expiry, that drops the
/// session-id order (the rows are inserted out of that order), or that
/// reads the attribution or token from the wrong column.
#[tokio::test(flavor = "current_thread")]
async fn stored_sessions_read_back_every_inserted_session() -> TestResult {
    let db = pg_test_db().await?;
    let org_id = OrgId::from_uuid(SEED_ORG_ID);
    let other_org = OrgId::from_uuid(OTHER_ORG_ID);
    let user_id = UserId::from_uuid(SEED_USER_ID);
    let sandbox_id = insert_suspended_sandbox(&db.pool, org_id, user_id).await?;
    let other_sandbox = insert_suspended_sandbox(&db.pool, other_org, user_id).await?;
    // Whole seconds, so the values survive Postgres's microsecond precision.
    let now = OffsetDateTime::from_unix_timestamp(OffsetDateTime::now_utc().unix_timestamp())?;
    let scopes = vec!["terminal:connect".to_string()];
    let adapter_state = serde_json::json!({});
    let operator = NewSession {
        session_id: "dps_a_operator",
        org_id,
        actor_user_id: Some(user_id),
        sandbox_id,
        kind: "terminal",
        state: "pending",
        scopes: &scopes,
        token_hash: "hash-a",
        token_expires_at: now + time::Duration::minutes(5),
        attach_deadline_at: now + time::Duration::minutes(1),
        target_port: None,
        target_protocol: None,
        target_path: None,
        adapter_state: &adapter_state,
        expires_at: now + time::Duration::hours(24),
    };
    let expired = NewSession {
        session_id: "dps_b_expired",
        org_id: other_org,
        actor_user_id: None,
        sandbox_id: other_sandbox,
        kind: "process",
        token_hash: "hash-b",
        token_expires_at: now - time::Duration::minutes(10),
        expires_at: now - time::Duration::minutes(5),
        ..operator
    };
    insert_session(&db.pool, &expired).await?;
    insert_session(&db.pool, &operator).await?;

    assert_eq!(
        stored_sessions(&db.pool).await?,
        [
            StoredSession {
                session_id: "dps_a_operator".to_owned(),
                org_id,
                actor_user_id: Some(user_id),
                kind: "terminal".to_owned(),
                token_hash: Some("hash-a".to_owned()),
                token_expires_at: Some(now + time::Duration::minutes(5)),
            },
            StoredSession {
                session_id: "dps_b_expired".to_owned(),
                org_id: other_org,
                actor_user_id: None,
                kind: "process".to_owned(),
                token_hash: Some("hash-b".to_owned()),
                token_expires_at: Some(now - time::Duration::minutes(10)),
            },
        ]
    );
    Ok(())
}
