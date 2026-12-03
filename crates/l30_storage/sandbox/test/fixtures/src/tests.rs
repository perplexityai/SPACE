//! Each fixture writes exactly the row it promises, read back through
//! `pplx-space-sandbox-store`'s read verbs.

use std::net::IpAddr;
use std::time::Duration;

use pplx_space_accounts::{NodeId, OrgId, UserId};
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, pg_test_db};
use pplx_space_node_model::SubstrateKind;
use pplx_space_postgres_pool::DbErrorKind;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_sandbox_store::debug_reads::{self, ExecutionRow, SandboxDebugRecord};
use pplx_space_sandbox_store::{StoredSandboxLifecycle, get, stuck};
use pplx_space_test_env::TestResult;
use sqlx::PgPool;

use super::*;
use crate::executions::{ExecutionForce, force_execution};
use crate::sandboxes::{SandboxForce, force_sandbox};

mod aged;
mod corrupt;
mod matrix;
mod other_release;

const HOUR: Duration = Duration::from_secs(60 * 60);
const DAY: Duration = Duration::from_secs(24 * 60 * 60);

/// Slack for comparing a timestamp written by one statement's `NOW()` with
/// another statement's.
const CLOCK_SLACK: time::Duration = time::Duration::seconds(60);

async fn debug_record(pool: &PgPool, id: SandboxId) -> TestResult<SandboxDebugRecord> {
    Ok(debug_reads::record(pool, id)
        .await?
        .ok_or("the seeded sandbox is missing")?)
}

async fn only_execution(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<ExecutionRow> {
    let mut rows = debug_reads::executions(pool, sandbox_id).await?;
    assert_eq!(rows.len(), 1, "{rows:#?}");
    Ok(rows.pop().ok_or("no execution")?)
}

/// The age of the oldest row in transient `lifecycle`, measured by the
/// stuck-sandbox census against `NOW()`.
async fn oldest_in(pool: &PgPool, lifecycle: SandboxLifecycle) -> TestResult<Option<Duration>> {
    Ok(stuck::transient_lifecycle_ages(pool, &[])
        .await?
        .into_iter()
        .find(|ages| ages.lifecycle == lifecycle)
        .ok_or("not a transient lifecycle")?
        .oldest_age)
}

/// A scenario that matched no row fails as a `force_*` does.
fn assert_not_found(result: Result<(), crate::DbError>) {
    assert_eq!(
        result.err().map(|error| error.kind()),
        Some(DbErrorKind::NotFound)
    );
}

fn assert_age(age: Option<Duration>, expected: Duration) {
    let age = age.expect("a row in the lifecycle");
    assert!(
        age >= expected && age < expected + Duration::from_secs(60),
        "age {age:?}, expected {expected:?}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn seed_sandbox_default_writes_the_column_defaults() -> TestResult {
    let db = pg_test_db().await?;

    let id = seed_sandbox(&db.pool, SandboxSeed::default()).await?;

    let row = get(&db.pool, id).await?.ok_or("missing")?;
    assert_eq!(row.user_id, UserId::from_uuid(SEED_USER_ID));
    assert_eq!(row.org_id, OrgId::from_uuid(SEED_ORG_ID));
    assert_eq!(row.managed_by, SubstrateKind::Space);
    assert_eq!(row.lifecycle, "creating");
    assert_eq!(row.placement, "unplaced");
    assert_eq!(row.active_node_id, None);
    assert_eq!(row.target_node_id, None);
    assert_eq!(row.template_id, None);
    assert_eq!(row.created_at, row.updated_at, "one statement's NOW()");
    let debug = debug_record(&db.pool, id).await?;
    assert_eq!(debug.content_hash, None);
    assert_eq!(debug.network_policy_generation, 1);
    assert_eq!(debug.placement_changed_at, None);
    assert_age(
        oldest_in(&db.pool, SandboxLifecycle::Creating).await?,
        Duration::ZERO,
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn seed_sandbox_writes_every_field() -> TestResult {
    let db = pg_test_db().await?;
    let id = SandboxId::new();
    let (active, target) = (NodeId::new(), NodeId::new());

    let seeded = seed_sandbox(
        &db.pool,
        SandboxSeed {
            id,
            managed_by: SubstrateKind::Kubernetes,
            lifecycle: SandboxLifecycle::Starting.into(),
            placement: Placement::OnNode,
            active_node_id: Some(active),
            target_node_id: Some(target),
            template_id: Some("tmpl-fixture".to_owned()),
            content_hash: Some("sha256:fixture".to_owned()),
            network_policy_generation: 7,
            created_at: DbTime::Ago(8 * DAY),
            updated_at: DbTime::Ago(3 * DAY),
            lifecycle_changed_at: DbTime::Ago(2 * HOUR),
            placement_changed_at: Some(DbTime::FromNow(HOUR)),
            ..SandboxSeed::default()
        },
    )
    .await?;

    assert_eq!(seeded, id);
    let row = get(&db.pool, id).await?.ok_or("missing")?;
    assert_eq!(row.managed_by, SubstrateKind::Kubernetes);
    assert_eq!(row.lifecycle, "starting");
    assert_eq!(row.placement, "on_node");
    assert_eq!(row.active_node_id, Some(active));
    assert_eq!(row.target_node_id, Some(target));
    assert_eq!(row.template_id.as_deref(), Some("tmpl-fixture"));
    // Every offset is from the same `NOW()`.
    assert_eq!(row.updated_at - row.created_at, time::Duration::days(5));
    let debug = debug_record(&db.pool, id).await?;
    assert_eq!(debug.content_hash.as_deref(), Some("sha256:fixture"));
    assert_eq!(debug.network_policy_generation, 7);
    assert_eq!(
        debug.placement_changed_at,
        Some(row.created_at + time::Duration::days(8) + time::Duration::hours(1))
    );
    assert_age(
        oldest_in(&db.pool, SandboxLifecycle::Starting).await?,
        2 * HOUR,
    );
    Ok(())
}

/// The CHECK-less columns take any text: a tombstone, a value outside the
/// vocabulary and the padded spelling a normalizing guard admits.
#[tokio::test(flavor = "current_thread")]
async fn seed_sandbox_writes_stored_and_unrecognized_text() -> TestResult {
    let db = pg_test_db().await?;
    for (lifecycle, placement, stored) in [
        (
            Lifecycle::from(StoredSandboxLifecycle::Deleted),
            Placement::Unplaced,
            ("deleted", "unplaced"),
        ),
        (
            Lifecycle::Text("bogus".to_owned()),
            Placement::Text("placed".to_owned()),
            ("bogus", "placed"),
        ),
        (
            Lifecycle::Text(" Suspended ".to_owned()),
            Placement::OnNode,
            (" Suspended ", "on_node"),
        ),
    ] {
        let id = seed_sandbox(
            &db.pool,
            SandboxSeed {
                lifecycle,
                placement,
                ..SandboxSeed::default()
            },
        )
        .await?;

        let row = get(&db.pool, id).await?.ok_or("missing")?;
        assert_eq!((row.lifecycle.as_str(), row.placement.as_str()), stored);
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn force_sandbox_sets_only_the_named_columns() -> TestResult {
    let db = pg_test_db().await?;
    let (active, target, moved) = (NodeId::new(), NodeId::new(), NodeId::new());
    let id = seed_sandbox(
        &db.pool,
        SandboxSeed {
            managed_by: SubstrateKind::Kubernetes,
            lifecycle: SandboxLifecycle::Started.into(),
            placement: Placement::OnNode,
            active_node_id: Some(active),
            target_node_id: Some(target),
            template_id: Some("tmpl-fixture".to_owned()),
            created_at: DbTime::Ago(DAY),
            placement_changed_at: Some(DbTime::Ago(DAY)),
            ..SandboxSeed::default()
        },
    )
    .await?;
    let before = debug_record(&db.pool, id).await?;

    force_sandbox(
        &db.pool,
        id,
        SandboxForce {
            lifecycle: Some(Lifecycle::Text("bogus".to_owned())),
            placement: Some(Placement::Unplaced),
            managed_by: Some(SubstrateKind::Space),
            active_node_id: Some(None),
            target_node_id: Some(Some(moved)),
            ..SandboxForce::default()
        },
    )
    .await?;

    let row = get(&db.pool, id).await?.ok_or("missing")?;
    assert_eq!(row.lifecycle, "bogus");
    assert_eq!(row.placement, "unplaced");
    assert_eq!(row.managed_by, SubstrateKind::Space);
    assert_eq!(row.active_node_id, None);
    assert_eq!(row.target_node_id, Some(moved));
    assert_eq!(row.template_id.as_deref(), Some("tmpl-fixture"));
    assert_eq!(row.created_at, before.created_at);
    let after = debug_record(&db.pool, id).await?;
    assert_eq!(after.placement_changed_at, before.placement_changed_at);
    assert!(
        row.updated_at > before.updated_at,
        "the updated_at trigger stamps a changed row"
    );
    force_sandbox(
        &db.pool,
        id,
        SandboxForce {
            active_node_id: Some(Some(active)),
            placement_changed_at: Some(Some(DbTime::Ago(2 * HOUR))),
            ..SandboxForce::default()
        },
    )
    .await?;
    let row = get(&db.pool, id).await?.ok_or("missing")?;
    assert_eq!(row.active_node_id, Some(active));
    assert_eq!(
        debug_record(&db.pool, id).await?.placement_changed_at,
        Some(row.updated_at - time::Duration::hours(2)),
        "the updated_at trigger stamps the statement's NOW()"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn force_sandbox_backdates_timestamps_and_an_empty_force_changes_nothing() -> TestResult {
    let db = pg_test_db().await?;
    let id = seed_sandbox(
        &db.pool,
        SandboxSeed {
            managed_by: SubstrateKind::Kubernetes,
            lifecycle: SandboxLifecycle::Stopping.into(),
            placement: Placement::OnNode,
            active_node_id: Some(NodeId::new()),
            target_node_id: Some(NodeId::new()),
            placement_changed_at: Some(DbTime::Now),
            ..SandboxSeed::default()
        },
    )
    .await?;
    let seeded = get(&db.pool, id).await?.ok_or("missing")?;

    force_sandbox(&db.pool, id, SandboxForce::default()).await?;
    let untouched = get(&db.pool, id).await?.ok_or("missing")?;
    assert_eq!(untouched.updated_at, seeded.updated_at);

    force_sandbox(
        &db.pool,
        id,
        SandboxForce {
            updated_at: Some(DbTime::Ago(8 * DAY)),
            lifecycle_changed_at: Some(DbTime::Ago(3 * HOUR)),
            placement_changed_at: Some(None),
            ..SandboxForce::default()
        },
    )
    .await?;

    let row = get(&db.pool, id).await?.ok_or("missing")?;
    let expected = seeded.created_at - time::Duration::days(8);
    assert!(
        (row.updated_at - expected).abs() < CLOCK_SLACK,
        "updated_at {}, expected about {expected}",
        row.updated_at
    );
    assert_eq!(debug_record(&db.pool, id).await?.placement_changed_at, None);
    // A force of timestamps alone leaves every other column as it was.
    assert_eq!(
        (
            row.managed_by,
            row.lifecycle.as_str(),
            row.placement.as_str(),
            row.active_node_id,
            row.target_node_id,
        ),
        (
            seeded.managed_by,
            seeded.lifecycle.as_str(),
            seeded.placement.as_str(),
            seeded.active_node_id,
            seeded.target_node_id,
        )
    );
    assert_age(
        oldest_in(&db.pool, SandboxLifecycle::Stopping).await?,
        3 * HOUR,
    );
    Ok(())
}

/// A forced lifecycle change runs the row's lifecycle trigger, which stamps
/// `lifecycle_changed_at` with `NOW()`; a force that also sets
/// `lifecycle_changed_at` panics before it writes, and a second force
/// backdates it.
#[tokio::test(flavor = "current_thread")]
async fn force_sandbox_lifecycle_change_restamps_lifecycle_changed_at() -> TestResult {
    let db = pg_test_db().await?;
    let id = seed_sandbox(
        &db.pool,
        SandboxSeed {
            lifecycle: SandboxLifecycle::Started.into(),
            ..SandboxSeed::default()
        },
    )
    .await?;
    let aged = SandboxForce {
        lifecycle_changed_at: Some(DbTime::Ago(2 * HOUR)),
        ..SandboxForce::default()
    };
    let suspending = SandboxForce {
        lifecycle: Some(SandboxLifecycle::Suspending.into()),
        ..SandboxForce::default()
    };

    let both = SandboxForce {
        lifecycle: suspending.lifecycle.clone(),
        ..aged.clone()
    };
    let pool = db.pool.clone();
    let refused = tokio::spawn(async move { force_sandbox(&pool, id, both).await }).await;
    assert!(
        refused.as_ref().is_err_and(|error| error.is_panic()),
        "{refused:?}"
    );
    let row = get(&db.pool, id).await?.ok_or("missing")?;
    assert_eq!(row.lifecycle, "started", "the refused force wrote nothing");

    force_sandbox(&db.pool, id, suspending).await?;
    assert_age(
        oldest_in(&db.pool, SandboxLifecycle::Suspending).await?,
        Duration::ZERO,
    );

    force_sandbox(&db.pool, id, aged).await?;
    assert_age(
        oldest_in(&db.pool, SandboxLifecycle::Suspending).await?,
        2 * HOUR,
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn force_sandbox_fails_without_the_row() -> TestResult {
    let db = pg_test_db().await?;

    let forced = force_sandbox(&db.pool, SandboxId::new(), SandboxForce::default()).await;

    match forced {
        Ok(()) => Err("forced a row that does not exist".into()),
        Err(error) if error.kind() == DbErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

#[tokio::test(flavor = "current_thread")]
async fn seed_execution_default_writes_the_column_defaults() -> TestResult {
    let db = pg_test_db().await?;
    let sandbox_id = seed_sandbox(&db.pool, SandboxSeed::default()).await?;

    let id = seed_execution(&db.pool, sandbox_id, ExecutionSeed::default()).await?;

    let row = only_execution(&db.pool, sandbox_id).await?;
    assert_eq!(row.id, id);
    assert_eq!(row.generation, 1);
    assert_eq!(row.pod_name, format!("sbx-fixture-{id}"));
    assert_eq!(row.pod_namespace, "space");
    assert_eq!(row.pod_uid, None);
    assert_eq!(row.pod_ip, None);
    assert_eq!(row.k8s_node_name, None);
    assert_eq!(row.state, "creating");
    assert!(row.active);
    assert_eq!(row.created_at, row.updated_at, "one statement's NOW()");
    assert_eq!(row.terminated_at, None);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn seed_execution_writes_every_field() -> TestResult {
    let db = pg_test_db().await?;
    let sandbox_id = seed_sandbox(&db.pool, SandboxSeed::default()).await?;
    let pod_ip: IpAddr = "10.0.0.5".parse()?;

    seed_execution(
        &db.pool,
        sandbox_id,
        ExecutionSeed {
            generation: 7,
            pod_name: Some("sbx-fixture-every-field".to_owned()),
            pod_namespace: "sandboxes".to_owned(),
            pod_uid: Some("pod-uid-7".to_owned()),
            pod_ip: Some(pod_ip),
            k8s_node_name: Some("k8s-node-a".to_owned()),
            state: "replaced".to_owned(),
            active: false,
            created_at: DbTime::Ago(2 * DAY),
            updated_at: DbTime::Ago(DAY),
            terminated_at: Some(DbTime::Ago(HOUR)),
        },
    )
    .await?;

    let row = only_execution(&db.pool, sandbox_id).await?;
    assert_eq!(row.generation, 7);
    assert_eq!(row.pod_name, "sbx-fixture-every-field");
    assert_eq!(row.pod_namespace, "sandboxes");
    assert_eq!(
        row.pod_uid.as_ref().map(|uid| uid.as_str()),
        Some("pod-uid-7")
    );
    assert_eq!(row.pod_ip.as_deref(), Some("10.0.0.5"));
    assert_eq!(row.k8s_node_name.as_deref(), Some("k8s-node-a"));
    assert_eq!(row.state, "replaced");
    assert!(!row.active);
    assert_eq!(row.updated_at - row.created_at, time::Duration::days(1));
    assert_eq!(
        row.terminated_at,
        Some(row.created_at + time::Duration::days(2) - time::Duration::hours(1))
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn force_execution_sets_only_the_named_columns() -> TestResult {
    let db = pg_test_db().await?;
    let sandbox_id = seed_sandbox(&db.pool, SandboxSeed::default()).await?;
    let pod_ip: IpAddr = "10.0.0.9".parse()?;
    seed_execution(
        &db.pool,
        sandbox_id,
        ExecutionSeed {
            generation: 2,
            pod_uid: Some("pod-uid-2".to_owned()),
            k8s_node_name: Some("k8s-node-a".to_owned()),
            state: "running".to_owned(),
            ..ExecutionSeed::default()
        },
    )
    .await?;
    let before = only_execution(&db.pool, sandbox_id).await?;

    force_execution(&db.pool, sandbox_id, 2, ExecutionForce::default()).await?;
    let untouched = only_execution(&db.pool, sandbox_id).await?;
    assert_eq!(untouched.updated_at, before.updated_at);
    assert_eq!(untouched.pod_uid, before.pod_uid);

    force_execution(
        &db.pool,
        sandbox_id,
        2,
        ExecutionForce {
            state: Some("terminated".to_owned()),
            active: Some(false),
            pod_uid: Some(None),
            pod_ip: Some(Some(pod_ip)),
            created_at: Some(DbTime::Ago(3 * HOUR)),
            updated_at: Some(DbTime::Ago(2 * HOUR)),
            terminated_at: Some(Some(DbTime::Ago(HOUR))),
            ..ExecutionForce::default()
        },
    )
    .await?;

    let row = only_execution(&db.pool, sandbox_id).await?;
    assert_eq!(row.state, "terminated");
    assert!(!row.active);
    assert_eq!(row.pod_uid, None);
    assert_eq!(row.pod_ip.as_deref(), Some("10.0.0.9"));
    assert_eq!(row.k8s_node_name.as_deref(), Some("k8s-node-a"));
    assert_eq!(row.pod_name, before.pod_name);
    assert_eq!(row.updated_at - row.created_at, time::Duration::hours(1));
    assert_eq!(
        row.terminated_at,
        Some(row.created_at + time::Duration::hours(2))
    );
    let expected = before.created_at - time::Duration::hours(3);
    assert!(
        (row.created_at - expected).abs() < CLOCK_SLACK,
        "created_at {}, expected about {expected}",
        row.created_at
    );
    force_execution(
        &db.pool,
        sandbox_id,
        2,
        ExecutionForce {
            pod_uid: Some(Some("pod-uid-3".to_owned())),
            k8s_node_name: Some(Some("k8s-node-b".to_owned())),
            ..ExecutionForce::default()
        },
    )
    .await?;
    let renamed = only_execution(&db.pool, sandbox_id).await?;
    assert_eq!(
        renamed.pod_uid.as_ref().map(|uid| uid.as_str()),
        Some("pod-uid-3")
    );
    assert_eq!(renamed.k8s_node_name.as_deref(), Some("k8s-node-b"));
    assert_eq!(
        renamed.terminated_at, row.terminated_at,
        "an unforced column keeps its value"
    );

    force_execution(
        &db.pool,
        sandbox_id,
        2,
        ExecutionForce {
            terminated_at: Some(None),
            k8s_node_name: Some(None),
            ..ExecutionForce::default()
        },
    )
    .await?;
    let cleared = only_execution(&db.pool, sandbox_id).await?;
    assert_eq!(cleared.terminated_at, None);
    assert_eq!(cleared.k8s_node_name, None);
    assert_eq!(cleared.updated_at, row.updated_at, "no trigger stamps it");
    assert_eq!(
        (
            cleared.state.as_str(),
            cleared.active,
            cleared.pod_ip.as_deref(),
            cleared.created_at,
        ),
        (
            row.state.as_str(),
            row.active,
            row.pod_ip.as_deref(),
            row.created_at
        )
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn force_execution_fails_without_the_row() -> TestResult {
    let db = pg_test_db().await?;
    let sandbox_id = seed_sandbox(&db.pool, SandboxSeed::default()).await?;
    seed_execution(&db.pool, sandbox_id, ExecutionSeed::default()).await?;

    let forced = force_execution(&db.pool, sandbox_id, 2, ExecutionForce::default()).await;

    match forced {
        Ok(()) => Err("forced a row that does not exist".into()),
        Err(error) if error.kind() == DbErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}
