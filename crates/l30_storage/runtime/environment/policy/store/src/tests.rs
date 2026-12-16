use std::collections::BTreeMap;

use pplx_space_accounts::UserId;
use pplx_space_content_digest::Digest;
use pplx_space_db_test_fixtures::{try_pg_test_db, try_pg_test_db_with_max_connections};
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use super::*;

/// Seeded by the PostgreSQL migrations.
const SEED_USER: Uuid = Uuid::from_u128(0x10);

fn environment(byte: u8) -> EnvironmentReference {
    EnvironmentReference::new(Digest::sha256([byte; 32]))
}

fn change(reason: &str) -> PolicyChange {
    PolicyChange {
        actor: Some(UserId::from_uuid(SEED_USER)),
        reason: PolicyChangeReason::new(reason).expect("valid reason"),
    }
}

async fn set_default_committed(
    pool: &PgPool,
    environment: EnvironmentReference,
) -> TestResult<u64> {
    let mut tx = pool.begin().await?;
    let generation = set_default(&mut *tx, environment, &change("set default")).await?;
    tx.commit().await?;
    Ok(generation)
}

async fn set_default_committed_result(
    pool: &PgPool,
    environment: EnvironmentReference,
) -> Result<u64, SetDefaultError> {
    let mut tx = pool.begin().await.map_err(DbError::from)?;
    let generation = set_default(&mut *tx, environment, &change("set default")).await?;
    tx.commit().await.map_err(DbError::from)?;
    Ok(generation)
}

async fn set_state_committed(
    pool: &PgPool,
    environment: EnvironmentReference,
    state: RuntimeEnvironmentState,
) -> Result<u64, SetEnvironmentStateError> {
    let mut tx = pool.begin().await.map_err(DbError::from)?;
    let generation =
        set_environment_state(&mut *tx, environment, state, &change("set state")).await?;
    tx.commit().await.map_err(DbError::from)?;
    Ok(generation)
}

async fn set_memory_committed(
    pool: &PgPool,
    environment: EnvironmentReference,
    memory_retired: bool,
    reason: &str,
) -> Result<u64, SetEnvironmentMemoryError> {
    let mut tx = pool.begin().await.map_err(DbError::from)?;
    let generation =
        set_environment_memory_retired(&mut *tx, environment, memory_retired, &change(reason))
            .await?;
    tx.commit().await.map_err(DbError::from)?;
    Ok(generation)
}

#[tokio::test(flavor = "current_thread")]
async fn bootstrap_policy_overrides_nothing() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let policy = get(&db.pool).await?;
    assert_eq!(
        policy,
        RuntimeEnvironmentPolicy {
            generation: 0,
            default_environment: None,
            legacy_unbound_allowed: None,
            environments: BTreeMap::new(),
        }
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn setting_a_default_allows_it_and_replacing_keeps_the_old_one_allowed() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (e0, e1) = (environment(0), environment(1));

    assert_eq!(set_default_committed(&db.pool, e0).await?, 1);
    assert_eq!(set_default_committed(&db.pool, e1).await?, 2);

    let policy = get(&db.pool).await?;
    assert_eq!(policy.generation, 2);
    assert_eq!(policy.default_environment, Some(e1));
    assert_eq!(
        policy.environments,
        BTreeMap::from([
            (e0, RuntimeEnvironmentState::Allowed),
            (e1, RuntimeEnvironmentState::Allowed),
        ])
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn setting_a_deprecated_environment_as_default_allows_it() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let e0 = environment(0);
    set_state_committed(&db.pool, e0, RuntimeEnvironmentState::Deprecated).await?;
    set_default_committed(&db.pool, e0).await?;

    let policy = get(&db.pool).await?;
    assert_eq!(policy.environments[&e0], RuntimeEnvironmentState::Allowed);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn blocking_requires_a_default_and_never_targets_it() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (e0, e1) = (environment(0), environment(1));

    let refused = set_state_committed(&db.pool, e1, RuntimeEnvironmentState::Blocked).await;
    assert!(
        matches!(refused, Err(SetEnvironmentStateError::BlockRequiresDefault(env)) if env == e1),
        "{refused:?}"
    );

    set_default_committed(&db.pool, e0).await?;
    for requested in [
        RuntimeEnvironmentState::Blocked,
        RuntimeEnvironmentState::Deprecated,
    ] {
        let refused = set_state_committed(&db.pool, e0, requested).await;
        assert!(
            matches!(
                refused,
                Err(SetEnvironmentStateError::DefaultMustStayAllowed { environment, requested: r })
                    if environment == e0 && r == requested
            ),
            "{refused:?}"
        );
    }

    assert_eq!(
        set_state_committed(&db.pool, e1, RuntimeEnvironmentState::Blocked).await?,
        2
    );
    let policy = get(&db.pool).await?;
    assert_eq!(policy.environments[&e1], RuntimeEnvironmentState::Blocked);
    assert_eq!(policy.executing().collect::<Vec<_>>(), vec![e0]);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_blocked_environment_cannot_become_the_default() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (e0, e1) = (environment(0), environment(1));
    set_default_committed(&db.pool, e0).await?;
    set_state_committed(&db.pool, e1, RuntimeEnvironmentState::Blocked).await?;

    let mut tx = db.pool.begin().await?;
    let refused = set_default(&mut *tx, e1, &change("promote blocked")).await;
    assert!(
        matches!(refused, Err(SetDefaultError::Blocked(env)) if env == e1),
        "{refused:?}"
    );
    tx.rollback().await?;

    assert_eq!(get(&db.pool).await?.default_environment, Some(e0));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_block_waits_for_a_concurrent_default_change_and_sees_it() -> TestResult {
    // One connection per writer plus one to watch the lock queue.
    let Some(db) = try_pg_test_db_with_max_connections(3).await? else {
        return Ok(());
    };
    let (e0, e1) = (environment(0), environment(1));
    set_default_committed(&db.pool, e0).await?;

    let mut first = db.pool.begin().await?;
    set_default(&mut *first, e1, &change("move default")).await?;

    let pool = db.pool.clone();
    let blocker = tokio::spawn(async move {
        set_state_committed(&pool, e1, RuntimeEnvironmentState::Blocked).await
    });
    // Hold the first writer open until the second is queued on the policy row
    // lock, so the second checks its rule against the committed default. Each
    // test has its own database, so counting lock waits in it sees only ours.
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let (waiting,) = sqlx::query_as::<_, (i64,)>(sql!(
            "SELECT count(*) FROM pg_stat_activity
             WHERE datname = current_database()
               AND wait_event_type = 'Lock'
               AND query LIKE '%FOR UPDATE%'"
        ))
        .fetch_one(&db.pool)
        .await?;
        if waiting > 0 {
            break;
        }
        assert!(
            !blocker.is_finished(),
            "the second writer finished without waiting for the first"
        );
        assert!(
            tokio::time::Instant::now() < deadline,
            "the second writer never queued on the policy row lock"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    first.commit().await?;

    let refused = blocker.await?;
    assert!(
        matches!(
            refused,
            Err(SetEnvironmentStateError::DefaultMustStayAllowed { environment, .. }) if environment == e1
        ),
        "{refused:?}"
    );
    let policy = get(&db.pool).await?;
    assert_eq!(policy.default_environment, Some(e1));
    assert_eq!(policy.environments[&e1], RuntimeEnvironmentState::Allowed);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_default_change_waits_for_a_concurrent_block_and_sees_it() -> TestResult {
    // One connection per writer plus one to watch the lock queue.
    let Some(db) = try_pg_test_db_with_max_connections(3).await? else {
        return Ok(());
    };
    let (e0, e1) = (environment(0), environment(1));
    set_default_committed(&db.pool, e0).await?;

    let mut first = db.pool.begin().await?;
    set_environment_state(
        &mut *first,
        e1,
        RuntimeEnvironmentState::Blocked,
        &change("block"),
    )
    .await?;

    let pool = db.pool.clone();
    let promoter = tokio::spawn(async move { set_default_committed_result(&pool, e1).await });
    // Hold the block open until the default change is queued on the policy row
    // lock, so it reads the environment's state only after the block commits.
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let (waiting,) = sqlx::query_as::<_, (i64,)>(sql!(
            "SELECT count(*) FROM pg_stat_activity
             WHERE datname = current_database()
               AND wait_event_type = 'Lock'
               AND query LIKE '%FOR UPDATE%'"
        ))
        .fetch_one(&db.pool)
        .await?;
        if waiting > 0 {
            break;
        }
        assert!(
            !promoter.is_finished(),
            "the default change finished without waiting for the block"
        );
        assert!(
            tokio::time::Instant::now() < deadline,
            "the default change never queued on the policy row lock"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    first.commit().await?;

    let refused = promoter.await?;
    assert!(
        matches!(refused, Err(SetDefaultError::Blocked(environment)) if environment == e1),
        "{refused:?}"
    );
    let policy = get(&db.pool).await?;
    assert_eq!(policy.default_environment, Some(e0));
    assert_eq!(policy.environments[&e1], RuntimeEnvironmentState::Blocked);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn executing_lists_allowed_and_deprecated() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (e0, e1, e2) = (environment(0), environment(1), environment(2));
    set_default_committed(&db.pool, e0).await?;
    set_state_committed(&db.pool, e1, RuntimeEnvironmentState::Deprecated).await?;
    set_state_committed(&db.pool, e2, RuntimeEnvironmentState::Blocked).await?;

    let policy = get(&db.pool).await?;
    assert_eq!(policy.executing().collect::<Vec<_>>(), vec![e0, e1]);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn legacy_permission_is_written_and_bumps_the_generation() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let mut tx = db.pool.begin().await?;
    assert_eq!(
        set_legacy_unbound_allowed(&mut *tx, false, &change("disable legacy")).await?,
        1
    );
    tx.commit().await?;

    let policy = get(&db.pool).await?;
    assert_eq!(policy.legacy_unbound_allowed, Some(false));
    assert_eq!(policy.generation, 1);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_write_composes_into_the_callers_transaction() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let e0 = environment(0);
    let mut tx = db.pool.begin().await?;
    set_default(&mut *tx, e0, &change("set default")).await?;
    set_legacy_unbound_allowed(&mut *tx, true, &change("allow legacy")).await?;
    assert_eq!(get(&mut *tx).await?.generation, 2);
    tx.rollback().await?;

    let policy = get(&db.pool).await?;
    assert_eq!(policy.generation, 0);
    assert_eq!(policy.default_environment, None);
    assert!(policy.environments.is_empty());
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn writes_record_the_actor_and_reason() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let e0 = environment(0);
    set_default_committed(&db.pool, e0).await?;

    let (policy_actor, policy_reason) = sqlx::query_as::<_, (Option<Uuid>, Option<String>)>(sql!(
        "SELECT updated_by_user_id, reason FROM runtime_environment_policy"
    ))
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(policy_actor, Some(SEED_USER));
    assert_eq!(policy_reason.as_deref(), Some("set default"));

    let (state_actor, state_reason) = sqlx::query_as::<_, (Option<Uuid>, String)>(sql!(
        "SELECT updated_by_user_id, reason FROM runtime_environment_states"
    ))
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(state_actor, Some(SEED_USER));
    assert_eq!(state_reason, "set default");
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn the_bootstrap_record_has_no_change() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let record = get_record(&db.pool).await?;
    assert_eq!(record.policy, get(&db.pool).await?);
    assert_eq!(record.last_change, None);
    assert!(record.environment_changes.is_empty());
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn the_record_reads_back_each_rows_actor_and_reason() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (e0, e1) = (environment(0), environment(1));
    set_default_committed(&db.pool, e0).await?;
    let mut tx = db.pool.begin().await?;
    let unattributed = PolicyChange {
        actor: None,
        reason: PolicyChangeReason::new("deprecate e1")?,
    };
    set_environment_state(
        &mut *tx,
        e1,
        RuntimeEnvironmentState::Deprecated,
        &unattributed,
    )
    .await?;
    tx.commit().await?;

    let record = get_record(&db.pool).await?;
    assert_eq!(record.policy, get(&db.pool).await?);
    let last_change = record.last_change.expect("a written policy has a change");
    assert_eq!(last_change.updated_by, None);
    assert_eq!(last_change.reason, "deprecate e1");

    let e0_change = &record.environment_changes[&e0];
    assert_eq!(e0_change.updated_by, Some(UserId::from_uuid(SEED_USER)));
    assert_eq!(e0_change.reason, "set default");
    let e1_change = &record.environment_changes[&e1];
    assert_eq!(e1_change.updated_by, None);
    assert_eq!(e1_change.reason, "deprecate e1");
    assert_eq!(
        record.environment_changes.keys().collect::<Vec<_>>(),
        record.policy.environments.keys().collect::<Vec<_>>(),
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_missing_policy_row_is_an_error_not_the_bootstrap_policy() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    sqlx::query(sql!("DELETE FROM runtime_environment_policy"))
        .execute(&db.pool)
        .await?;

    assert!(matches!(
        get(&db.pool).await,
        Err(GetPolicyError::PolicyRowMissing)
    ));
    let mut tx = db.pool.begin().await?;
    assert!(matches!(
        set_default(&mut *tx, environment(0), &change("set default")).await,
        Err(SetDefaultError::PolicyRowMissing)
    ));
    assert!(matches!(
        set_environment_state(
            &mut *tx,
            environment(1),
            RuntimeEnvironmentState::Allowed,
            &change("allow")
        )
        .await,
        Err(SetEnvironmentStateError::PolicyRowMissing)
    ));
    assert!(matches!(
        set_legacy_unbound_allowed(&mut *tx, true, &change("allow legacy")).await,
        Err(SetLegacyUnboundAllowedError::PolicyRowMissing)
    ));
    tx.rollback().await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn the_default_and_generation_read_past_an_unknown_state() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    assert_eq!(get_default(&db.pool).await?, None);
    let e0 = environment(0);
    set_default_committed(&db.pool, e0).await?;
    sqlx::query(sql!(
        "INSERT INTO runtime_environment_states (environment_ref, state, reason)
         VALUES ($1, 'retired', 'from a newer build')"
    ))
    .bind(environment(1).to_string())
    .execute(&db.pool)
    .await?;
    assert!(matches!(
        get(&db.pool).await,
        Err(GetPolicyError::UnknownState { .. })
    ));
    assert_eq!(get_default(&db.pool).await?, Some(e0));
    assert_eq!(get_generation(&db.pool).await?, 1);

    sqlx::query(sql!("DELETE FROM runtime_environment_policy"))
        .execute(&db.pool)
        .await?;
    assert!(matches!(
        get_default(&db.pool).await,
        Err(GetPolicyError::PolicyRowMissing)
    ));
    assert!(matches!(
        get_generation(&db.pool).await,
        Err(GetPolicyError::PolicyRowMissing)
    ));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn an_unknown_stored_state_fails_closed() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let e0 = environment(0);
    sqlx::query(sql!(
        "INSERT INTO runtime_environment_states (environment_ref, state, reason)
         VALUES ($1, 'retired', 'written by a newer binary')"
    ))
    .bind(e0.to_string())
    .execute(&db.pool)
    .await?;

    let read = get(&db.pool).await;
    assert!(
        matches!(read, Err(GetPolicyError::UnknownState { environment, .. }) if environment == e0),
        "{read:?}"
    );
    let mut tx = db.pool.begin().await?;
    let refused = set_default(&mut *tx, e0, &change("set default")).await;
    assert!(
        matches!(refused, Err(SetDefaultError::UnknownState { environment, .. }) if environment == e0),
        "{refused:?}"
    );
    tx.rollback().await?;

    // Assigning a known state over it is the repair.
    set_state_committed(&db.pool, e0, RuntimeEnvironmentState::Deprecated).await?;
    assert_eq!(
        get(&db.pool).await?.environments[&e0],
        RuntimeEnvironmentState::Deprecated
    );
    Ok(())
}

#[test]
fn reasons_follow_the_schema_bounds() {
    assert_eq!(
        PolicyChangeReason::new(""),
        Err(PolicyChangeReasonError::Empty)
    );
    let longest = "é".repeat(1024);
    assert_eq!(
        PolicyChangeReason::new(longest.clone()).map(|reason| reason.as_str().to_owned()),
        Ok(longest)
    );
    assert_eq!(
        PolicyChangeReason::new("x".repeat(1025)),
        Err(PolicyChangeReasonError::TooLong(1025))
    );
    assert_eq!(
        PolicyChangeReason::new("a\0b"),
        Err(PolicyChangeReasonError::ContainsNul)
    );
}

#[test]
fn states_round_trip_through_their_wire_values() {
    for state in RuntimeEnvironmentState::ALL {
        assert_eq!(state.to_string(), state.as_str());
        assert_eq!(state.as_str().parse(), Ok(state));
    }
    assert_eq!(
        "retired".parse::<RuntimeEnvironmentState>(),
        Err(UnknownRuntimeEnvironmentState("retired".to_owned()))
    );
}

#[tokio::test(flavor = "current_thread")]
async fn memory_retirement_transitions_pre_migration_and_locks() -> TestResult {
    use RuntimeEnvironmentState as S;
    use SetEnvironmentMemoryError as E;
    let Some(db) = try_pg_test_db_with_max_connections(3).await? else {
        return Ok(());
    };
    let (p, e0, e1, e2) = (&db.pool, environment(0), environment(1), environment(2));
    assert!(memory_retirement_schema_migrated(p).await?);
    assert!(matches!(
        set_memory_committed(p, e1, true, "r").await,
        Err(E::RetireRequiresDefault(_))
    ));
    set_default_committed(p, e0).await?;
    assert!(matches!(
        set_memory_committed(p, e0, true, "r").await,
        Err(E::CannotRetireDefault(_))
    ));
    assert!(matches!(
        set_memory_committed(p, e2, true, "r").await,
        Err(E::RequiresDeprecated { current: None, .. })
    ));
    set_state_committed(p, e1, S::Allowed).await?;
    let r = set_memory_committed(p, e1, true, "r").await;
    assert!(matches!(
        r,
        Err(E::RequiresDeprecated {
            current: Some(S::Allowed),
            ..
        })
    ));

    set_state_committed(p, e1, S::Deprecated).await?;
    let state_change_before = get_record(p).await?.environment_changes[&e1].clone();
    set_memory_committed(p, e1, true, "retire old memory").await?;

    let rec = get_record(p).await?;
    assert!(rec.is_memory_retired(e1) && !rec.is_memory_retired(e0));
    assert_eq!(rec.environment_changes[&e1], state_change_before);
    assert_eq!(
        rec.environment_memory_changes[&e1].reason,
        "retire old memory"
    );
    assert_eq!(memory_retired_environments(p).await?, BTreeSet::from([e1]));
    let def_err = set_default_committed_result(p, e1).await;
    assert!(matches!(def_err, Err(SetDefaultError::MemoryRetired(_))));
    let st_err = set_state_committed(p, e1, S::Allowed).await;
    assert!(matches!(
        st_err,
        Err(SetEnvironmentStateError::MemoryRetired(_))
    ));

    let mut share_tx = p.begin().await?;
    assert!(environment_is_memory_retired_for_share(&mut *share_tx, e1).await?);
    let p2 = p.clone();
    let unretire = tokio::spawn(async move { set_memory_committed(&p2, e1, false, "u").await });
    wait_for_locked_query(p, "%SET memory_retired%", &unretire).await?;
    share_tx.commit().await?;
    unretire.await??;
    assert!(!get_record(p).await?.is_memory_retired(e1));

    let mut writer = p.begin().await?;
    set_environment_memory_retired(&mut *writer, e1, true, &change("retire again")).await?;
    let p3 = p.clone();
    let reader = tokio::spawn(async move {
        let mut tx = p3.begin().await?;
        let r = get_key_share_locked(&mut *tx).await?;
        tx.commit().await?;
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(r)
    });
    wait_for_locked_query(p, "%FOR KEY SHARE%", &reader).await?;
    writer.commit().await?;
    assert!(reader.await??.is_memory_retired(e1));

    set_state_committed(p, e1, S::Blocked).await?;
    assert_eq!(memory_retired_environments(p).await?, BTreeSet::from([e1]));
    assert!(matches!(
        set_memory_committed(p, e1, false, "late").await,
        Err(E::BlockedCannotUnretire(_))
    ));

    test_support::reset_to_pre_memory_retirement_schema(p).await?;
    set_state_committed(p, e1, S::Deprecated).await?;
    assert!(!memory_retirement_schema_migrated(p).await?);
    assert!(get_record(p).await?.memory_retired_environments.is_empty());
    assert!(memory_retired_environments(p).await?.is_empty());
    assert!(matches!(
        set_memory_committed(p, e1, true, "pre").await,
        Err(E::SchemaNotMigrated)
    ));
    Ok(())
}

async fn set_upgrade_on_restore_committed(
    pool: &PgPool,
    enabled: bool,
    expected_generation: Option<u64>,
    reason: &str,
) -> Result<u64, SetUpgradeOnRestoreError> {
    let mut tx = pool.begin().await.map_err(DbError::from)?;
    let generation =
        set_upgrade_on_restore_enabled(&mut *tx, enabled, expected_generation, &change(reason))
            .await?;
    tx.commit().await.map_err(DbError::from)?;
    Ok(generation)
}

#[tokio::test(flavor = "current_thread")]
async fn upgrade_on_restore_is_off_until_enabled_and_records_each_change() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let p = &db.pool;
    assert!(!get_upgrade_on_restore_enabled(p).await?);
    assert_eq!(get_generation(p).await?, 0);

    assert_eq!(
        set_upgrade_on_restore_committed(p, true, Some(0), "enable").await?,
        1
    );
    assert!(get_upgrade_on_restore_enabled(p).await?);
    let record = get_record(p).await?;
    assert_eq!(record.policy.generation, 1);
    let last = record.last_change.expect("the enable is recorded");
    assert_eq!(last.updated_by, Some(UserId::from_uuid(SEED_USER)));
    assert_eq!(last.reason, "enable");

    // Disabling twice succeeds both times, and each records its own reason.
    assert_eq!(
        set_upgrade_on_restore_committed(p, false, Some(1), "disable").await?,
        2
    );
    assert_eq!(
        set_upgrade_on_restore_committed(p, false, None, "disable again").await?,
        3
    );
    assert!(!get_upgrade_on_restore_enabled(p).await?);
    let last = get_record(p)
        .await?
        .last_change
        .expect("the disable is recorded");
    assert_eq!(last.reason, "disable again");

    // Other policy writes leave the flag as it is.
    set_upgrade_on_restore_committed(p, true, None, "enable").await?;
    set_default_committed(p, environment(0)).await?;
    let mut tx = p.begin().await?;
    set_legacy_unbound_allowed(&mut *tx, false, &change("disable legacy")).await?;
    tx.commit().await?;
    assert!(get_upgrade_on_restore_enabled(p).await?);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_stale_generation_writes_nothing() -> TestResult {
    use SetUpgradeOnRestoreError as E;
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let p = &db.pool;
    assert!(matches!(
        set_upgrade_on_restore_committed(p, true, Some(1), "ahead").await,
        Err(E::StaleGeneration {
            expected: 1,
            current: 0
        })
    ));
    set_default_committed(p, environment(0)).await?;
    assert!(matches!(
        set_upgrade_on_restore_committed(p, true, Some(0), "behind").await,
        Err(E::StaleGeneration {
            expected: 0,
            current: 1
        })
    ));
    let record = get_record(p).await?;
    assert_eq!(record.policy.generation, 1);
    assert_eq!(
        record.last_change.map(|c| c.reason).as_deref(),
        Some("set default")
    );
    assert!(!get_upgrade_on_restore_enabled(p).await?);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_concurrent_writer_at_the_same_generation_is_refused() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(3).await? else {
        return Ok(());
    };
    let p = &db.pool;
    let mut first = p.begin().await?;
    set_upgrade_on_restore_enabled(&mut *first, true, Some(0), &change("enable")).await?;
    let p2 = p.clone();
    let second = tokio::spawn(async move {
        set_upgrade_on_restore_committed(&p2, false, Some(0), "disable").await
    });
    wait_for_locked_query(p, "%SELECT p.generation%FOR UPDATE%", &second).await?;
    first.commit().await?;
    assert!(matches!(
        second.await?,
        Err(SetUpgradeOnRestoreError::StaleGeneration {
            expected: 0,
            current: 1
        })
    ));
    assert!(get_upgrade_on_restore_enabled(p).await?);
    assert_eq!(get_generation(p).await?, 1);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn upgrade_on_restore_reads_off_without_its_column_and_fails_without_its_row() -> TestResult {
    use SetUpgradeOnRestoreError as E;
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let p = &db.pool;
    // The schema before the column's migration, or after its rollback.
    sqlx::query(sql!(
        "ALTER TABLE runtime_environment_policy DROP COLUMN config"
    ))
    .execute(p)
    .await?;
    assert!(!get_upgrade_on_restore_enabled(p).await?);
    assert!(matches!(
        set_upgrade_on_restore_committed(p, true, Some(0), "early").await,
        Err(E::SchemaNotMigrated)
    ));
    assert_eq!(get_generation(p).await?, 0);
    set_default_committed(p, environment(0)).await?;
    assert_eq!(get(p).await?.generation, 1);

    sqlx::query(sql!("DELETE FROM runtime_environment_policy"))
        .execute(p)
        .await?;
    assert!(matches!(
        get_upgrade_on_restore_enabled(p).await,
        Err(GetRuntimeEnvironmentConfigError::PolicyRowMissing)
    ));
    assert!(matches!(
        set_upgrade_on_restore_committed(p, false, None, "gone").await,
        Err(E::PolicyRowMissing)
    ));
    Ok(())
}

async fn store_raw_config(p: &PgPool, config: &str) -> TestResult {
    sqlx::query(sql!(
        "UPDATE runtime_environment_policy SET config = $1::jsonb WHERE singleton"
    ))
    .bind(config)
    .execute(p)
    .await?;
    Ok(())
}

async fn raw_config(p: &PgPool) -> TestResult<serde_json::Value> {
    let config = sqlx::query_scalar::<_, String>(sql!(
        "SELECT config::text FROM runtime_environment_policy WHERE singleton"
    ))
    .fetch_one(p)
    .await?;
    Ok(serde_json::from_str(&config)?)
}

#[tokio::test(flavor = "current_thread")]
async fn setting_the_flag_keeps_every_other_config_key() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let p = &db.pool;
    assert_eq!(raw_config(p).await?, serde_json::json!({}));
    assert_eq!(
        get_config(p).await?,
        ClusterRuntimeEnvironmentConfig::default()
    );

    // A key a later binary added, which this one doesn't know.
    store_raw_config(p, r#"{"future_setting": {"limit": 3}}"#).await?;
    assert!(!get_upgrade_on_restore_enabled(p).await?);
    set_upgrade_on_restore_committed(p, true, Some(0), "enable").await?;
    set_upgrade_on_restore_committed(p, false, Some(1), "disable").await?;
    assert_eq!(
        raw_config(p).await?,
        serde_json::json!({
            "future_setting": {"limit": 3},
            "upgrade_on_restore_enabled": false,
        })
    );
    assert!(!get_upgrade_on_restore_enabled(p).await?);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_malformed_flag_fails_the_read_instead_of_reading_as_off() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let p = &db.pool;
    for malformed in [
        r#"{"upgrade_on_restore_enabled": "true"}"#,
        r#"{"upgrade_on_restore_enabled": 1}"#,
        r#"{"upgrade_on_restore_enabled": null}"#,
        r#"{"upgrade_on_restore_enabled": {"enabled": true}}"#,
    ] {
        store_raw_config(p, malformed).await?;
        assert!(
            matches!(
                get_upgrade_on_restore_enabled(p).await,
                Err(GetRuntimeEnvironmentConfigError::InvalidConfig(_))
            ),
            "{malformed} must fail the read"
        );
    }

    // A set replaces the malformed value and keeps the generation semantics.
    assert_eq!(
        set_upgrade_on_restore_committed(p, true, Some(0), "repair").await?,
        1
    );
    assert!(get_upgrade_on_restore_enabled(p).await?);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_config_that_isnt_an_object_fails_the_read_and_the_set() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let p = &db.pool;
    // The schema takes any JSON, so the store is what refuses these. Arrays
    // matter most: a derived struct would read `[true]` by position.
    for (root, json_type) in [
        ("[]", "array"),
        ("[true]", "array"),
        ("[false]", "array"),
        ("null", "null"),
        (r#""true""#, "string"),
        ("1", "number"),
        ("true", "boolean"),
    ] {
        store_raw_config(p, root).await?;
        assert!(
            matches!(
                get_config(p).await,
                Err(GetRuntimeEnvironmentConfigError::InvalidConfig(_))
            ),
            "{root} must fail the read"
        );
        assert!(
            matches!(
                get_upgrade_on_restore_enabled(p).await,
                Err(GetRuntimeEnvironmentConfigError::InvalidConfig(_))
            ),
            "{root} must fail the flag read"
        );
        let generation = get_generation(p).await?;
        match set_upgrade_on_restore_committed(p, true, Some(generation), "refused").await {
            Err(SetUpgradeOnRestoreError::ConfigNotObject(found)) => {
                assert_eq!(found, json_type, "{root}");
            }
            other => panic!("{root} must refuse the set, got {other:?}"),
        }
        assert_eq!(get_generation(p).await?, generation, "{root} wrote");
        assert_eq!(
            raw_config(p).await?,
            serde_json::from_str::<serde_json::Value>(root)?
        );
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn concurrent_unconditional_sets_serialize() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(3).await? else {
        return Ok(());
    };
    let p = &db.pool;
    let mut first = p.begin().await?;
    assert_eq!(
        set_upgrade_on_restore_enabled(&mut *first, true, None, &change("enable")).await?,
        1
    );
    let p2 = p.clone();
    let second =
        tokio::spawn(
            async move { set_upgrade_on_restore_committed(&p2, false, None, "disable").await },
        );
    wait_for_locked_query(p, "%SELECT p.generation%FOR UPDATE%", &second).await?;
    first.commit().await?;
    assert_eq!(second.await??, 2);
    assert!(!get_upgrade_on_restore_enabled(p).await?);
    let record = get_record(p).await?;
    assert_eq!(record.policy.generation, 2);
    assert_eq!(
        record.last_change.map(|c| c.reason).as_deref(),
        Some("disable")
    );
    Ok(())
}

/// A newer binary's typed reader: this binary's key plus one it doesn't know
/// yet, with a nested shape.
#[derive(Debug, Default, PartialEq, serde::Deserialize)]
struct NewerConfig {
    #[serde(default)]
    upgrade_on_restore_enabled: Option<bool>,
    #[serde(default)]
    future_setting: Option<FutureSetting>,
}

#[derive(Debug, PartialEq, serde::Deserialize)]
struct FutureSetting {
    limit: u32,
    nested: serde_json::Value,
}

async fn read_as_newer(p: &PgPool) -> TestResult<NewerConfig> {
    Ok(serde_json::from_value(raw_config(p).await?)?)
}

/// A newer binary's narrow write of its own key, as this binary writes its
/// key: one `jsonb_set` and a generation bump under the row lock.
async fn newer_writer_sets_future_setting(p: &PgPool, value: &str) -> TestResult<u64> {
    let mut tx = p.begin().await?;
    lock_generation(&mut *tx).await?;
    let generation = sqlx::query_scalar::<_, i64>(sql!(
        "UPDATE runtime_environment_policy
         SET config = jsonb_set(config, '{future_setting}', $1::jsonb),
             generation = generation + 1,
             reason = 'newer writer'
         WHERE singleton
         RETURNING generation"
    ))
    .bind(value)
    .fetch_one(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(u64::try_from(generation)?)
}

#[tokio::test(flavor = "current_thread")]
async fn binaries_of_both_versions_share_the_config_through_a_rollout() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let p = &db.pool;
    // The object as the migration leaves it reads as every default, for both.
    assert_eq!(raw_config(p).await?, serde_json::json!({}));
    assert!(!get_upgrade_on_restore_enabled(p).await?);
    assert_eq!(read_as_newer(p).await?, NewerConfig::default());

    // A newer binary writes a key this one doesn't know, nested.
    let future = r#"{"limit": 3, "nested": {"deeper": [1, {"k": "v"}]}}"#;
    assert_eq!(newer_writer_sets_future_setting(p, future).await?, 1);
    assert_eq!(
        get_config(p).await?,
        ClusterRuntimeEnvironmentConfig::default()
    );

    // This binary enables and disables its flag. The newer reader sees each
    // change and its own key unchanged.
    assert_eq!(
        set_upgrade_on_restore_committed(p, true, Some(1), "enable").await?,
        2
    );
    let newer = read_as_newer(p).await?;
    assert_eq!(newer.upgrade_on_restore_enabled, Some(true));
    let expected_future = FutureSetting {
        limit: 3,
        nested: serde_json::json!({"deeper": [1, {"k": "v"}]}),
    };
    assert_eq!(newer.future_setting.as_ref(), Some(&expected_future));
    assert_eq!(
        set_upgrade_on_restore_committed(p, false, Some(2), "disable").await?,
        3
    );
    assert_eq!(
        read_as_newer(p).await?.upgrade_on_restore_enabled,
        Some(false)
    );
    // The newer key's stored value is the one written, not a reserialization.
    assert_eq!(
        raw_config(p).await?["future_setting"],
        serde_json::from_str::<serde_json::Value>(future)?
    );
    set_upgrade_on_restore_committed(p, true, Some(3), "enable again").await?;

    // The newer binary rewrites its key and leaves this binary's flag alone.
    assert_eq!(
        newer_writer_sets_future_setting(p, r#"{"limit": 4, "nested": null}"#).await?,
        5
    );
    assert!(get_upgrade_on_restore_enabled(p).await?);
    assert_eq!(
        raw_config(p).await?,
        serde_json::json!({
            "future_setting": {"limit": 4, "nested": null},
            "upgrade_on_restore_enabled": true,
        })
    );

    // A write decided before the newer binary's write is refused.
    assert!(matches!(
        set_upgrade_on_restore_committed(p, false, Some(4), "stale").await,
        Err(SetUpgradeOnRestoreError::StaleGeneration {
            expected: 4,
            current: 5
        })
    ));
    assert!(get_upgrade_on_restore_enabled(p).await?);

    // A wrong type never enables, for either reader, even beside newer keys.
    for malformed in [r#""true""#, "null", "1", r#"{"enabled": true}"#] {
        sqlx::query(sql!(
            "UPDATE runtime_environment_policy
             SET config = jsonb_set(config, '{upgrade_on_restore_enabled}', $1::jsonb)
             WHERE singleton"
        ))
        .bind(malformed)
        .execute(p)
        .await?;
        assert!(
            matches!(
                get_upgrade_on_restore_enabled(p).await,
                Err(GetRuntimeEnvironmentConfigError::InvalidConfig(_))
            ),
            "{malformed} must fail the read"
        );
        assert_ne!(
            read_as_newer(p)
                .await
                .ok()
                .and_then(|c| c.upgrade_on_restore_enabled),
            Some(true),
            "{malformed} must not enable for the newer reader"
        );
    }

    // Rolling the schema back drops the column: the flag reads off again.
    sqlx::query(sql!(
        "ALTER TABLE runtime_environment_policy DROP COLUMN config"
    ))
    .execute(p)
    .await?;
    assert!(!get_upgrade_on_restore_enabled(p).await?);
    Ok(())
}

async fn wait_for_locked_query<T>(
    p: &PgPool,
    pat: &str,
    t: &tokio::task::JoinHandle<T>,
) -> TestResult {
    let dl = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    let q = sql!(
        "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock' AND query LIKE $1"
    );
    while sqlx::query_scalar::<_, i64>(q)
        .bind(pat)
        .fetch_one(p)
        .await?
        == 0
    {
        assert!(
            !t.is_finished() && tokio::time::Instant::now() < dl,
            "{pat} never queued"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    Ok(())
}
