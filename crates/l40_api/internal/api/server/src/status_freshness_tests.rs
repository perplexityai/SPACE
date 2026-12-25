//! A node's status window is derived from the poll interval it reports, so a
//! node that publishes only on its node-ctl tick never reads stale, and one
//! that stops publishing reads stale within the documented bound.

use std::time::Duration;

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::{TestDb, try_pg_test_db};
use pplx_space_node_api_client::node_status_freshness::{
    DEFAULT_NODE_CTL_POLL_INTERVAL, DEFAULT_NODE_STATUS_FRESHNESS, NODE_STATUS_OUTBOUND_RECONCILER,
    node_status_freshness,
};
use pplx_space_node_registration_store::direct::{AdminNodeRow, admin_node};
use pplx_space_node_test_fixtures::insert_ready_worker_node;
use pplx_space_sandbox_residency::node_heartbeat_fresh;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;

use crate::ClusterApiService;
use crate::proto::{
    NodeCtlStatus, NodeRole as ProtoNodeRole, PublishNodeStateRequest, PublishedNodeStatus,
    ReconciliationStatus,
};
use crate::tests::{TEST_WORKER_IP, request_from_node};

struct Node {
    db: TestDb,
    service: ClusterApiService,
    node_id: NodeId,
}

async fn node() -> TestResult<Option<Node>> {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(None);
    };
    let node_id = NodeId::new();
    insert_ready_worker_node(&db.pool, node_id).await?;
    let service = ClusterApiService::new(db.pool.clone());
    Ok(Some(Node {
        db,
        service,
        node_id,
    }))
}

impl Node {
    /// The node-status facet's publication, reporting `poll_interval` for its
    /// own reconciler the way node-ctl does on every tick.
    async fn publish_status(&self, poll_interval: Duration) -> Result<(), tonic::Status> {
        self.publish(Some(PublishedNodeStatus {
            node_ctl: Some(NodeCtlStatus {
                reachable: true,
                error: None,
                reconciliations: vec![ReconciliationStatus {
                    name: NODE_STATUS_OUTBOUND_RECONCILER.to_string(),
                    poll_interval_secs: poll_interval.as_secs(),
                    ..Default::default()
                }],
                sync_overrides: Vec::new(),
                reads_twin_metadata: None,
                serves_s3_volumes: None,
                boot_id: None,
            }),
            ..Default::default()
        }))
        .await
    }

    async fn publish(&self, node_status: Option<PublishedNodeStatus>) -> Result<(), tonic::Status> {
        let request = request_from_node(
            PublishNodeStateRequest {
                node_id: self.node_id.to_string(),
                role: Some(ProtoNodeRole::Worker as i32),
                node_status,
                ..PublishNodeStateRequest::default()
            },
            TEST_WORKER_IP,
        );
        self.service.publish_node_state(request).await.map(|_| ())
    }

    /// The node's admin row, with its stored status snapshot.
    async fn admin_row(&self) -> TestResult<AdminNodeRow<serde_json::Value, serde_json::Value>> {
        Ok(admin_node(&self.db.pool, self.node_id)
            .await?
            .ok_or("the node has a nodes row")?)
    }

    /// `stale_after - observed_at` of the stored snapshot.
    async fn window(&self) -> TestResult<Duration> {
        let row = self.admin_row().await?;
        let stale_after = row
            .status_stale_after
            .ok_or("the node has a status snapshot")?;
        let observed_at = row
            .status_observed_at
            .ok_or("the node has a status snapshot")?;
        Ok(Duration::try_from(stale_after - observed_at)?)
    }

    /// Moves the last publication `elapsed` into the past, as if the node had
    /// been silent that long since.
    async fn go_quiet_for(&self, elapsed: Duration) -> TestResult {
        sqlx::query(sql!(
            "UPDATE node_status_snapshots
                SET observed_at = observed_at - make_interval(secs => $2::DOUBLE PRECISION),
                    stale_after = stale_after - make_interval(secs => $2::DOUBLE PRECISION)
              WHERE node_id = $1"
        ))
        .bind(self.node_id)
        .bind(elapsed.as_secs_f64())
        .execute(&self.db.pool)
        .await?;
        Ok(())
    }

    /// The admin API's `status.stale` and drainability's `heartbeat_fresh`,
    /// read together: `(stale, heartbeat_fresh)`.
    async fn freshness(&self) -> TestResult<(bool, bool)> {
        Ok(sqlx::query_as(sqlx::AssertSqlSafe(sql!(format!(
            "SELECT stale_after <= NOW(), {}
               FROM node_status_snapshots
              WHERE node_id = $1",
            node_heartbeat_fresh("$1")
        ))))
        .bind(self.node_id)
        .fetch_one(&self.db.pool)
        .await?)
    }
}

/// A quiet node publishes once per tick. Freshness only falls as the gap
/// grows, so a node still fresh two whole ticks after its last publication (one
/// lost) is fresh at every point in between.
#[tokio::test(flavor = "current_thread")]
async fn node_two_ticks_after_its_last_publication_still_reads_fresh() -> TestResult {
    let Some(node) = node().await? else {
        return Ok(());
    };
    let tick = DEFAULT_NODE_CTL_POLL_INTERVAL;
    node.publish_status(tick).await?;
    node.go_quiet_for(tick * 2).await?;
    assert_eq!(node.freshness().await?, (false, true));
    Ok(())
}

/// A node that stops publishing reads stale once the window has passed.
#[tokio::test(flavor = "current_thread")]
async fn node_reads_stale_once_the_window_has_passed() -> TestResult {
    let Some(node) = node().await? else {
        return Ok(());
    };
    let tick = DEFAULT_NODE_CTL_POLL_INTERVAL;
    node.publish_status(tick).await?;
    assert_eq!(node.window().await?, DEFAULT_NODE_STATUS_FRESHNESS);

    node.go_quiet_for(DEFAULT_NODE_STATUS_FRESHNESS).await?;
    assert_eq!(node.freshness().await?, (true, false));
    Ok(())
}

/// A publication without a usable interval keeps the window the node's last
/// reported interval set, and a node's first one gets the default.
#[tokio::test(flavor = "current_thread")]
async fn publication_without_an_interval_keeps_the_last_reported_window() -> TestResult {
    let Some(node) = node().await? else {
        return Ok(());
    };
    node.publish(None).await?;
    assert_eq!(node.window().await?, DEFAULT_NODE_STATUS_FRESHNESS);

    let tick = Duration::from_secs(120);
    node.publish_status(tick).await?;
    node.go_quiet_for(tick).await?;
    node.publish(None).await?;
    assert_eq!(node.window().await?, node_status_freshness(tick));
    Ok(())
}

/// A status publication that reports a shorter interval holds the node to it
/// at once, rather than to the later deadline its old interval set.
#[tokio::test(flavor = "current_thread")]
async fn status_publication_with_a_shorter_interval_replaces_the_deadline() -> TestResult {
    let Some(node) = node().await? else {
        return Ok(());
    };
    node.publish_status(Duration::from_secs(120)).await?;
    let tick = Duration::from_secs(20);
    node.publish_status(tick).await?;
    assert_eq!(node.window().await?, node_status_freshness(tick));
    Ok(())
}

/// node-ctl's `reads_twin_metadata` reaches the stored `node_ctl` document as
/// JSON `true`, the only value the node status store's
/// `reads_twin_metadata` predicate accepts. A publication without it, from a
/// node that predates it, stores `null` over an earlier `true`, and one
/// without a node-ctl status leaves the stored document as it was.
#[tokio::test(flavor = "current_thread")]
async fn the_twin_metadata_report_reaches_the_node_ctl_document() -> TestResult {
    let Some(node) = node().await? else {
        return Ok(());
    };
    let published = |reads_twin_metadata| {
        Some(PublishedNodeStatus {
            node_ctl: Some(NodeCtlStatus {
                reachable: true,
                reads_twin_metadata,
                ..Default::default()
            }),
            ..Default::default()
        })
    };
    let stored = || async {
        TestResult::Ok(
            node.admin_row()
                .await?
                .status_node_ctl
                .and_then(|node_ctl| node_ctl.get("reads_twin_metadata").map(ToString::to_string)),
        )
    };
    node.publish(published(Some(true))).await?;
    assert_eq!(stored().await?.as_deref(), Some("true"));
    node.publish(None).await?;
    assert_eq!(
        stored().await?.as_deref(),
        Some("true"),
        "kept without a status"
    );
    node.publish(published(None)).await?;
    assert_eq!(
        stored().await?.as_deref(),
        Some("null"),
        "an older node clears it"
    );
    Ok(())
}

/// The stored `node_ctl` document carries `serves_s3_volumes` as reported,
/// and as `null` when a publication leaves it out.
#[test]
fn the_s3_volume_ability_is_written_as_reported_or_null() {
    for (reported, written) in [
        (Some(true), serde_json::json!(true)),
        (Some(false), serde_json::json!(false)),
        (None, serde_json::Value::Null),
    ] {
        let document = crate::node_ctl_status_json(NodeCtlStatus {
            serves_s3_volumes: reported,
            ..Default::default()
        });
        assert_eq!(document.get("serves_s3_volumes"), Some(&written));
    }
}

/// The stored `node_ctl` document carries a boot id only when the reported text
/// is a UUID, in the form the store compares; anything else is `null`.
#[test]
fn the_boot_id_is_stored_only_as_a_lower_case_uuid() {
    let boot = serde_json::json!("0f8fad5b-d9cb-469f-a165-70867728950e");
    for (reported, written) in [
        (Some("0f8fad5b-d9cb-469f-a165-70867728950e"), boot.clone()),
        (Some("0F8FAD5B-D9CB-469F-A165-70867728950E"), boot.clone()),
        (Some("{0f8fad5b-d9cb-469f-a165-70867728950e}"), boot),
        (Some("not a boot id"), serde_json::Value::Null),
        (Some(""), serde_json::Value::Null),
        (None, serde_json::Value::Null),
    ] {
        let document = crate::node_ctl_status_json(NodeCtlStatus {
            boot_id: reported.map(str::to_owned),
            ..Default::default()
        });
        assert_eq!(document.get("boot_id"), Some(&written), "{reported:?}");
    }
}

/// The publish call itself stores the boot id in the form the store compares,
/// and clears it when a later publication's is not one.
#[tokio::test(flavor = "current_thread")]
async fn a_publication_stores_its_boot_id_as_a_lower_case_uuid() -> TestResult {
    let Some(node) = node().await? else {
        return Ok(());
    };
    for (reported, stored) in [
        (
            "0F8FAD5B-D9CB-469F-A165-70867728950E",
            Some("0f8fad5b-d9cb-469f-a165-70867728950e"),
        ),
        ("not a boot id", None),
    ] {
        node.publish(Some(PublishedNodeStatus {
            node_ctl: Some(NodeCtlStatus {
                reachable: true,
                boot_id: Some(reported.to_string()),
                ..Default::default()
            }),
            ..Default::default()
        }))
        .await?;
        let boot_id: Option<String> = sqlx::query_scalar(sql!(
            "SELECT node_ctl ->> 'boot_id' FROM node_status_snapshots WHERE node_id = $1"
        ))
        .bind(node.node_id)
        .fetch_one(&node.db.pool)
        .await?;
        assert_eq!(boot_id.as_deref(), stored, "{reported}");
    }
    Ok(())
}
