//! The observed-state publication writes against Postgres, with a Direct
//! route identity seeded: each accepts a sandbox placed on the publishing
//! node through its route identity, or one with no row, and skips the rest,
//! including one whose active node is the publisher but whose route identity
//! moved it elsewhere.

use std::collections::BTreeSet;

use pplx_space_accounts::{NodeId, OrgId, UserId};
use pplx_space_db_test_fixtures::{
    SEED_ORG_ID, SEED_USER_ID, TestDbResult, insert_suspended_sandbox, pg_test_db,
};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use sqlx::PgPool;
use uuid::Uuid;

use super::{
    DegradedObservedState, PublishedObservedState, write_degraded_observed_states,
    write_published_observed_states,
};

struct Placement {
    publisher: NodeId,
    other: NodeId,
    /// Placed on `publisher` by its route identity, though its active node
    /// is another.
    routed: SandboxId,
    /// Placed on another node.
    elsewhere: SandboxId,
    /// Active on `publisher`, but placed on another node by its route
    /// identity.
    routed_away: SandboxId,
}

async fn placement(pool: &PgPool) -> TestDbResult<Placement> {
    let (publisher, other) = (NodeId::new(), NodeId::new());
    sqlx::query(sql!(
        "INSERT INTO nodes (id, address, role, managed_by, state)
         VALUES ($1, '127.0.0.1', 'worker', 'space', 'registered'),
                ($2, '127.0.0.2', 'worker', 'space', 'registered')"
    ))
    .bind(publisher)
    .bind(other)
    .execute(pool)
    .await?;
    let mut placed = Vec::new();
    for active_node in [other, other, publisher] {
        let sandbox_id = insert_suspended_sandbox(
            pool,
            OrgId::from_uuid(SEED_ORG_ID),
            UserId::from_uuid(SEED_USER_ID),
        )
        .await?;
        sqlx::query(sql!(
            "UPDATE sandboxes
                SET lifecycle = 'started', active_node_id = $2, target_node_id = $2
              WHERE id = $1"
        ))
        .bind(sandbox_id)
        .bind(active_node)
        .execute(pool)
        .await?;
        placed.push(sandbox_id);
    }
    for (sandbox_id, current_node) in [(placed[0], publisher), (placed[2], other)] {
        sqlx::query(sql!(
            "INSERT INTO sandbox_direct_route_identities (
                 sandbox_id, route_generation, current_node_id, substrate_kind,
                 execution_generation, activation_attempt_id
             )
             VALUES ($1, 1, $2, 'space', 1, $3)"
        ))
        .bind(sandbox_id)
        .bind(current_node)
        .bind(Uuid::now_v7())
        .execute(pool)
        .await?;
    }
    Ok(Placement {
        publisher,
        other,
        routed: placed[0],
        elsewhere: placed[1],
        routed_away: placed[2],
    })
}

/// `node_id`, `status`, `snapshots_enabled` of a stored observation.
async fn stored(
    pool: &PgPool,
    sandbox_id: SandboxId,
) -> TestDbResult<Option<(NodeId, Option<String>, bool)>> {
    Ok(sqlx::query_as::<_, (NodeId, Option<String>, bool)>(sql!(
        "SELECT node_id, status, snapshots_enabled
           FROM sandbox_observed_states
          WHERE sandbox_id = $1"
    ))
    .bind(sandbox_id)
    .fetch_optional(pool)
    .await?)
}

fn degraded(sandbox_id: SandboxId, status: Option<&str>) -> DegradedObservedState {
    DegradedObservedState {
        sandbox_id,
        status: status.map(str::to_owned),
    }
}

#[tokio::test(flavor = "current_thread")]
async fn degraded_observations_are_fenced_on_placement() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let placement = placement(pool).await?;
    let rowless = SandboxId::new();

    let written = write_degraded_observed_states(
        pool,
        placement.publisher,
        &[
            degraded(placement.routed, Some("started")),
            degraded(placement.elsewhere, Some("started")),
            degraded(placement.routed_away, Some("started")),
            degraded(rowless, None),
        ],
    )
    .await?;
    assert_eq!(
        written.into_iter().collect::<BTreeSet<_>>(),
        BTreeSet::from([placement.routed, rowless])
    );
    assert_eq!(
        stored(pool, placement.routed).await?,
        Some((placement.publisher, Some("started".to_owned()), false))
    );
    assert_eq!(
        stored(pool, rowless).await?,
        Some((placement.publisher, None, false))
    );
    let rowless_observed_fresh: bool = sqlx::query_scalar(sql!(
        "SELECT observed_at > NOW() - INTERVAL '1 minute' AND observed_at <= NOW()
           FROM sandbox_observed_states
          WHERE sandbox_id = $1"
    ))
    .bind(rowless)
    .fetch_one(pool)
    .await?;
    assert!(rowless_observed_fresh);
    assert_eq!(stored(pool, placement.elsewhere).await?, None);
    assert_eq!(stored(pool, placement.routed_away).await?, None);

    // A NULL status keeps the stored one and leaves `snapshots_enabled` false
    // on the same node, while clearing execution fields after a full publish.
    write_degraded_observed_states(
        pool,
        placement.publisher,
        &[degraded(placement.routed, None)],
    )
    .await?;
    assert_eq!(
        stored(pool, placement.routed).await?,
        Some((placement.publisher, Some("started".to_owned()), false))
    );
    let seeded_full = PublishedObservedState {
        guest_os: Some("linux"),
        guest_arch: Some("x86_64"),
        state_format_name: Some("firecracker-snapshot"),
        state_format_version: Some("9.0.0"),
        ..published(placement.routed, "started")
    };
    publish(pool, placement.publisher, &[seeded_full]).await?;
    write_degraded_observed_states(
        pool,
        placement.publisher,
        &[degraded(placement.routed, None)],
    )
    .await?;
    assert_eq!(
        stored(pool, placement.routed).await?,
        Some((placement.publisher, Some("started".to_owned()), true))
    );
    let same_node_cols: (Option<String>, Option<String>, Option<i64>) = sqlx::query_as(sql!(
        "SELECT runtime, state_format_version, disk_usage_bytes
           FROM sandbox_observed_states
          WHERE sandbox_id = $1"
    ))
    .bind(placement.routed)
    .fetch_one(pool)
    .await?;
    assert_eq!(same_node_cols, (None, None, Some(4096)));

    // Moving the route to another node and publishing a degraded observation
    // clears execution fields and resets node-scoped columns from the old node.
    publish(pool, placement.publisher, &[seeded_full]).await?;
    sqlx::query(sql!(
        "UPDATE sandbox_observed_states
            SET network_policy_authority = 'cluster'
          WHERE sandbox_id = $1"
    ))
    .bind(placement.routed)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "UPDATE sandbox_direct_route_identities
            SET current_node_id = $2
          WHERE sandbox_id = $1"
    ))
    .bind(placement.routed)
    .bind(placement.other)
    .execute(pool)
    .await?;
    write_degraded_observed_states(pool, placement.other, &[degraded(placement.routed, None)])
        .await?;
    assert_eq!(
        stored(pool, placement.routed).await?,
        Some((placement.other, None, false))
    );
    let moved_cols: (Option<String>, Option<String>, Option<i64>, Option<String>) =
        sqlx::query_as(sql!(
            "SELECT runtime, state_format_version, disk_usage_bytes, network_policy_authority
               FROM sandbox_observed_states
              WHERE sandbox_id = $1"
        ))
        .bind(placement.routed)
        .fetch_one(pool)
        .await?;
    assert_eq!(moved_cols, (None, None, None, None));
    Ok(())
}

fn published(sandbox_id: SandboxId, status: &str) -> PublishedObservedState<'_> {
    PublishedObservedState {
        sandbox_id,
        status: Some(status),
        state_changed_at: None,
        template: Some("tmpl-store-test"),
        runtime: Some("fc"),
        spaced_version: None,
        runtime_version: None,
        guest_os: None,
        guest_arch: None,
        state_format_name: None,
        state_format_version: None,
        execution_metadata: None,
        pid: Some(7),
        namespace: None,
        uptime: None,
        sandbox_owner: None,
        sandbox_user: None,
        image_hash: None,
        snapshots_enabled: true,
        pool_template: None,
        failure_reason: None,
        observed_created_at: None,
        network_tx_bytes: Some(1111),
        network_rx_bytes: Some(2222),
        disk_usage_bytes: Some(4096),
        auto_lifecycle_authority: None,
        execution_generation: None,
        pod_uid: None,
    }
}

/// `sandbox_id`, `assigned_to_node`, `inserted`, `updated`, `first_seen`,
/// `status_changed` of each accepted row, sorted.
type Accepted = Vec<(SandboxId, bool, bool, bool, bool, bool)>;

async fn publish(
    pool: &PgPool,
    node_id: NodeId,
    rows: &[PublishedObservedState<'_>],
) -> TestDbResult<Accepted> {
    let mut accepted = write_published_observed_states(pool, node_id, rows)
        .await?
        .into_iter()
        .map(|row| {
            (
                row.sandbox_id,
                row.assigned_to_node,
                row.inserted,
                row.updated,
                row.first_seen,
                row.status_changed,
            )
        })
        .collect::<Vec<_>>();
    accepted.sort();
    Ok(accepted)
}

#[tokio::test(flavor = "current_thread")]
async fn published_observations_write_only_what_changed_on_the_placed_node() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let placement = placement(pool).await?;
    let rowless = SandboxId::new();
    let node_id = placement.publisher;
    let sorted = |mut rows: Accepted| {
        rows.sort();
        rows
    };

    let first = [
        published(placement.routed, "started"),
        published(placement.elsewhere, "started"),
        published(placement.routed_away, "started"),
        published(rowless, "started"),
    ];
    assert_eq!(
        publish(pool, node_id, &first).await?,
        sorted(vec![
            (placement.routed, true, true, false, true, true),
            (rowless, false, true, false, true, true),
        ]),
        "the sandboxes placed elsewhere are not accepted"
    );
    assert_eq!(stored(pool, placement.elsewhere).await?, None);
    assert_eq!(stored(pool, placement.routed_away).await?, None);
    let network_bytes: (Option<i64>, Option<i64>) = sqlx::query_as(sql!(
        "SELECT network_tx_bytes, network_rx_bytes
           FROM sandbox_observed_states
          WHERE sandbox_id = $1"
    ))
    .bind(placement.routed)
    .fetch_one(pool)
    .await?;
    assert_eq!(network_bytes, (Some(1111), Some(2222)));

    // An identical publication writes nothing.
    assert_eq!(
        publish(pool, node_id, &first).await?,
        sorted(vec![
            (placement.routed, true, false, false, false, false),
            (rowless, false, false, false, false, false),
        ])
    );

    // A changed status updates the row. A NULL disk usage keeps the stored one.
    let changed = [PublishedObservedState {
        disk_usage_bytes: None,
        ..published(placement.routed, "paused")
    }];
    assert_eq!(
        publish(pool, node_id, &changed).await?,
        vec![(placement.routed, true, false, true, false, true)]
    );
    assert_eq!(
        stored(pool, placement.routed).await?,
        Some((node_id, Some("paused".to_owned()), true))
    );
    let disk_usage_bytes: Option<i64> = sqlx::query_scalar(sql!(
        "SELECT disk_usage_bytes FROM sandbox_observed_states WHERE sandbox_id = $1"
    ))
    .bind(placement.routed)
    .fetch_one(pool)
    .await?;
    assert_eq!(disk_usage_bytes, Some(4096));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn deleting_observations_clears_guest_execution_confirmation() -> TestDbResult<()> {
    use crate::observed_states::{
        FACET_SANDBOX_INVENTORY, SANDBOX_GUEST_EXECUTION_KEY, clear_failed_observation, delete,
        delete_absent_on_node,
    };

    let db = pg_test_db().await?;
    let pool = &db.pool;
    let placement = placement(pool).await?;
    let node_id = placement.publisher;
    let sbx = placement.routed;

    let guest_execution = async || -> TestDbResult<Option<serde_json::Value>> {
        Ok(sqlx::query_scalar(sql!(
            "SELECT observed_payload -> $3
               FROM node_facet_observed_status
              WHERE node_id = $1 AND facet = $2 AND element = $4"
        ))
        .bind(node_id)
        .bind(FACET_SANDBOX_INVENTORY)
        .bind(SANDBOX_GUEST_EXECUTION_KEY)
        .bind(sbx.to_string())
        .fetch_optional(pool)
        .await?
        .flatten())
    };

    // Undegraded terminal publish records guest_execution confirmation.
    publish(pool, node_id, &[published(sbx, "stopped")]).await?;
    assert_eq!(
        guest_execution().await?.and_then(|v| v
            .get("status")
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned)),
        Some("stopped".to_owned())
    );

    // Explicit absence deletes the observation and clears its confirmation; a later
    // degraded terminal status-only publish must not resurrect the old confirmation.
    assert_eq!(delete_absent_on_node(pool, node_id, &[sbx]).await?, 1);
    assert_eq!(stored(pool, sbx).await?, None);
    assert_eq!(guest_execution().await?, None);
    write_degraded_observed_states(pool, node_id, &[degraded(sbx, Some("stopped"))]).await?;
    assert_eq!(
        stored(pool, sbx).await?,
        Some((node_id, Some("stopped".to_owned()), false))
    );
    assert_eq!(guest_execution().await?, None);

    // Unconditional delete and clear_failed_observation also clear confirmation.
    publish(pool, node_id, &[published(sbx, "stopped")]).await?;
    assert!(guest_execution().await?.is_some());
    delete(pool, sbx).await?;
    assert_eq!(guest_execution().await?, None);

    publish(
        pool,
        node_id,
        &[PublishedObservedState {
            pid: None,
            ..published(sbx, "failed")
        }],
    )
    .await?;
    assert!(guest_execution().await?.is_some());
    let mut tx = pool.begin().await?;
    clear_failed_observation(&mut *tx, sbx).await?;
    tx.commit().await?;
    assert_eq!(guest_execution().await?, None);
    Ok(())
}
