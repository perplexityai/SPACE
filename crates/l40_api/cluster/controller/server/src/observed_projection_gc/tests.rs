use std::collections::BTreeMap;

use pplx_space_accounts::{NodeId, OrgId, UserId};
use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
use pplx_space_execution_spec::DiskIoLimits;
use pplx_space_net_common::NetworkPolicyV1;
use pplx_space_node_model::{NodeRole, SubstrateKind};
use pplx_space_node_registration_store::direct::registry::{RegistryNodeWrite, register_node};
use pplx_space_node_template_inventory_store::upsert_published_templates;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_store::action_stamp::{ActionStamp, stamp_action_lifecycle};
use pplx_space_sandbox_store::create::{finalize_created, record_created_placement};
use pplx_space_sandbox_store::{SandboxCreate, SandboxMetadata, insert_unplaced};
use pplx_space_sandbox_teardown::conditions::record_apply_failed;
use pplx_space_sandbox_teardown::direct::observed_publication::{
    DegradedObservedState, write_degraded_observed_states,
};
use pplx_space_sandbox_teardown::observed_states::get_with_node;
use pplx_space_sandbox_teardown::observed_status::{
    keys_in_window, touch, upsert_quarantine_recovery,
};
use pplx_space_template_model::{TemplateDesiredState, TemplateId, TemplateVisibility};
use pplx_space_template_store::templates::{NewTemplate, insert_if_absent};

use super::*;
use std::sync::{Arc, Mutex};

use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, try_pg_test_db};
use pplx_space_sql_locator::sql;
use sqlx::PgPool;
use uuid::Uuid;

use pplx_space_test_env::TestResult;

#[derive(Clone)]
struct FakeSink {
    seen: Arc<Mutex<Option<PruneRequest>>>,
    report: TickReport,
}

impl ProjectionGcSink for FakeSink {
    async fn prune_observed_projections(
        &self,
        request: PruneRequest,
    ) -> Result<TickReport, sqlx::Error> {
        *self.seen.lock().unwrap() = Some(request);
        Ok(self.report)
    }
}

#[test]
fn default_config_is_self_healing() {
    let config = ReconcilerConfig::default();

    assert!(config.enabled);
    assert_eq!(config.tick, DEFAULT_TICK);
    assert_eq!(config.max_per_tick, DEFAULT_MAX_PER_TICK);
    assert_eq!(
        config.stale_suspended_age.get(),
        Duration::from_secs(DEFAULT_STALE_SUSPENDED_AGE_SECS)
    );
    assert_eq!(
        config.orphan_age.get(),
        Duration::from_secs(DEFAULT_ORPHAN_AGE_SECS)
    );
    assert_eq!(config.scan_window, DEFAULT_SCAN_WINDOW);
    assert_eq!(config.windows_per_tick, DEFAULT_WINDOWS_PER_TICK);
}

#[tokio::test(flavor = "current_thread")]
async fn tick_passes_bounded_prune_request_to_sink() {
    let seen = Arc::new(Mutex::new(None));
    let sink = FakeSink {
        seen: seen.clone(),
        report: TickReport {
            stale_suspended_observed: 1,
            orphaned_observed: 2,
            orphaned_facet_status: 3,
            orphaned_facet_conditions: 4,
        },
    };
    let config = ReconcilerConfig {
        enabled: true,
        tick: Duration::from_secs(30),
        stale_suspended_age: PositiveDuration::new_panic(Duration::from_secs(10)),
        orphan_age: PositiveDuration::new_panic(Duration::from_secs(20)),
        max_per_tick: 7,
        scan_window: 11,
        windows_per_tick: 3,
    };

    let report = Reconciler::new(config, sink).tick().await;
    let request = seen.lock().unwrap().expect("request captured");

    assert_eq!(report.stale_suspended_observed, 1);
    assert_eq!(request.stale_suspended_age.get(), Duration::from_secs(10));
    assert_eq!(request.orphan_age.get(), Duration::from_secs(20));
    assert_eq!(request.max_per_tick, 7);
    assert_eq!(request.scan_window, 11);
    assert_eq!(request.windows_per_tick, 3);
}

fn prune_request() -> PruneRequest {
    PruneRequest {
        stale_suspended_age: PositiveDuration::new_panic(Duration::from_secs(60)),
        orphan_age: PositiveDuration::new_panic(Duration::from_secs(60)),
        max_per_tick: 20,
        scan_window: DEFAULT_SCAN_WINDOW,
        windows_per_tick: DEFAULT_WINDOWS_PER_TICK,
    }
}

/// Full-table window bounds for tests that drive one windowed delete
/// directly.
fn full_range() -> (Uuid, Uuid) {
    (Uuid::nil(), Uuid::max())
}

async fn insert_node(pool: &PgPool, node_id: NodeId) -> TestResult {
    register_node(
        pool,
        node_id,
        &RegistryNodeWrite {
            address: Some("127.0.0.1"),
            role: NodeRole::Worker,
            managed_by: SubstrateKind::Space,
            state: None,
            stamp_heartbeat: false,
        },
    )
    .await?;
    Ok(())
}

async fn insert_suspended_sandbox(
    pool: &PgPool,
    node_id: NodeId,
    sandbox_id: SandboxId,
) -> TestResult {
    insert_sandbox_with_state(pool, node_id, sandbox_id, "suspended", 120).await
}

/// A Direct sandbox created on `node_id` (the create's insert, placement and
/// finalize), then suspended through the api's post-suspend stamp when
/// `lifecycle` is `suspended`. Its row is left last changed `age_minutes` ago.
async fn insert_sandbox_with_state(
    pool: &PgPool,
    node_id: NodeId,
    sandbox_id: SandboxId,
    lifecycle: &str,
    age_minutes: i64,
) -> TestResult {
    let env = BTreeMap::new();
    let metadata = SandboxMetadata::new();
    let auto_lifecycle = AutoLifecyclePolicy::default();
    insert_unplaced(
        pool,
        &SandboxCreate {
            id: sandbox_id,
            name: None,
            user_id: UserId::from_uuid(SEED_USER_ID),
            org_id: OrgId::from_uuid(SEED_ORG_ID),
            managed_by: "space",
            template: "gc-template",
            content_hash: "gc-content",
            vcpu: None,
            memory_mib: None,
            disk_mib: None,
            disk_io_limits: DiskIoLimits::default(),
            env: &env,
            metadata: &metadata,
            auto_lifecycle: &auto_lifecycle,
            network_policy_override_json: None,
            egress_profiles: &[],
            activating_client_id: None,
        },
        false,
        None,
        0,
    )
    .await?;
    record_created_placement(pool, sandbox_id, node_id).await?;
    if !finalize_created(
        pool,
        sandbox_id,
        "started",
        "on_node",
        Some(node_id),
        true,
        None,
    )
    .await?
    {
        return Err("the create's finalize matched no row".into());
    }
    match lifecycle {
        "started" => {}
        "suspended" => {
            if !stamp_action_lifecycle(pool, sandbox_id, ActionStamp::Suspend).await? {
                return Err("the suspend stamp matched no row".into());
            }
        }
        other => return Err(format!("no seed reaches lifecycle {other}").into()),
    }
    // The sweep compares the row's last change against its age, and no writer
    // stamps one in the past.
    let backdated = sqlx::query(sql!(
        "UPDATE sandboxes
         SET updated_at = NOW() - make_interval(mins => $2::INTEGER)
         WHERE id = $1"
    ))
    .bind(sandbox_id)
    .bind(i32::try_from(age_minutes)?)
    .execute(pool)
    .await?
    .rows_affected();
    if backdated != 1 {
        return Err("the sandbox row is gone".into());
    }
    Ok(())
}

/// `node_id` reports `sandbox_id` `suspended`, last two hours ago. The
/// sandbox must have no row or be placed on `node_id`: the publication
/// skips one placed elsewhere.
async fn insert_observed_sandbox(
    pool: &PgPool,
    node_id: NodeId,
    sandbox_id: SandboxId,
) -> TestResult {
    let written = write_degraded_observed_states(
        pool,
        node_id,
        &[DegradedObservedState {
            sandbox_id,
            status: Some("suspended".to_owned()),
        }],
    )
    .await?;
    if written != [sandbox_id] {
        return Err(format!("the publication wrote {written:?}, not {sandbox_id}").into());
    }
    // The orphan sweep compares the observation's last update against its
    // age.
    let backdated = sqlx::query(sql!(
        "UPDATE sandbox_observed_states
         SET updated_at = NOW() - INTERVAL '2 hours'
         WHERE sandbox_id = $1"
    ))
    .bind(sandbox_id)
    .execute(pool)
    .await?
    .rows_affected();
    if backdated != 1 {
        return Err("the observed row is gone".into());
    }
    Ok(())
}

/// `node_id` publishes a build of template `template_name`.
async fn insert_template_inventory(
    pool: &PgPool,
    node_id: NodeId,
    template_name: &str,
) -> TestResult {
    insert_if_absent(
        pool,
        NewTemplate {
            id: TemplateId::new(),
            name: template_name,
            description: None,
            org_id: Some(OrgId::from_uuid(SEED_ORG_ID)),
            visibility: TemplateVisibility::OrgSpecific,
            network_policy: &NetworkPolicyV1::deny_all(),
            desired_state: TemplateDesiredState::Present,
        },
    )
    .await?
    .ok_or("a template row with that name already exists")?;
    let accepted = upsert_published_templates(
        pool,
        node_id,
        &serde_json::json!([{ "template_name": template_name, "content_hash": "" }]),
    )
    .await?;
    if accepted.len() != 1 {
        return Err(format!("the inventory accepted {} builds, not one", accepted.len()).into());
    }
    Ok(())
}

/// `node_id`'s observed status for `(facet, element)`, last updated two hours
/// ago, with a failed-apply condition.
async fn insert_facet_status_and_condition(
    pool: &PgPool,
    node_id: NodeId,
    facet: &str,
    element: &str,
) -> TestResult {
    touch(pool, node_id, facet, Some(element)).await?;
    record_apply_failed(pool, node_id, facet, Some(element), "test failure").await?;
    // The facet sweep compares the status row's last update against its age.
    let backdated = sqlx::query(sql!(
        "UPDATE node_facet_observed_status
         SET updated_at = NOW() - INTERVAL '2 hours'
         WHERE node_id = $1
           AND facet = $2
           AND element = $3"
    ))
    .bind(node_id)
    .bind(facet)
    .bind(element)
    .execute(pool)
    .await?
    .rows_affected();
    if backdated != 1 {
        return Err("the observed-status row is gone".into());
    }
    Ok(())
}

/// `node_id` publishes a quarantine recovery for `sandbox_id`, observed
/// `age_minutes` ago.
async fn insert_quarantine_recovery_facet(
    pool: &PgPool,
    node_id: NodeId,
    sandbox_id: SandboxId,
    age_minutes: i64,
) -> TestResult {
    upsert_quarantine_recovery(
        pool,
        node_id,
        &serde_json::json!([{
            "sandbox_id": sandbox_id,
            "quarantine_recovery_payload": { "schema_version": 1 },
            "quarantine_recovery_observation_degraded": false,
        }]),
        "sandbox-desired-state",
        60,
    )
    .await?;
    if age_minutes == 0 {
        return Ok(());
    }
    // The sweeps compare the observation's age, and the facet sweep the row's
    // last update.
    let backdated = sqlx::query(sql!(
        "UPDATE node_facet_observed_status
         SET observed_at = NOW() - make_interval(mins => $3::INTEGER),
             updated_at = NOW() - make_interval(mins => $3::INTEGER)
         WHERE node_id = $1
           AND facet = 'sandbox-desired-state'
           AND element = $2"
    ))
    .bind(node_id)
    .bind(sandbox_id.to_string())
    .bind(i32::try_from(age_minutes)?)
    .execute(pool)
    .await?
    .rows_affected();
    if backdated != 1 {
        return Err("the observed-status row is gone".into());
    }
    Ok(())
}

/// Whether `node_id` has an observed-status row for `(facet, element)`, a
/// non-empty element: the window just above `(node_id, facet, "")` through
/// the key holds it exactly when it exists.
async fn facet_status_exists(
    pool: &PgPool,
    node_id: NodeId,
    facet: &str,
    element: &str,
) -> TestResult<bool> {
    let key = ObservedStatusKey {
        node_id,
        facet: facet.to_owned(),
        element: element.to_owned(),
    };
    let after = ObservedStatusKey {
        element: String::new(),
        ..key.clone()
    };
    Ok(keys_in_window(pool, &after, &key, i64::MAX)
        .await?
        .contains(&key))
}

async fn facet_condition_exists(
    pool: &PgPool,
    node_id: NodeId,
    facet: &str,
    element: &str,
) -> TestResult<bool> {
    let exists = sqlx::query_scalar(sql!(
        "SELECT EXISTS (
             SELECT 1
             FROM node_facet_conditions
             WHERE node_id = $1
               AND facet = $2
               AND element = $3
         )"
    ))
    .bind(node_id)
    .bind(facet)
    .bind(element)
    .fetch_one(pool)
    .await?;
    Ok(exists)
}

async fn observed_exists(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<bool> {
    Ok(get_with_node(pool, sandbox_id).await?.is_some())
}

/// Selection is unordered (the LIMIT short-circuits the candidate scan),
/// so the per-tick contract is: exactly `max_per_tick` eligible rows go per
/// tick, ineligible rows are untouched, and repeated ticks reach every
/// eligible row — progress, not pick order, is the invariant.
#[tokio::test]
async fn stale_suspended_gc_bounds_each_tick_and_reaches_all_eligible() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let eligible_ids = [SandboxId::new(), SandboxId::new(), SandboxId::new()];
    let too_new_id = SandboxId::new();
    let active_id = SandboxId::new();

    insert_node(&db.pool, node_id).await?;
    for (sandbox_id, lifecycle, age_minutes) in [
        (eligible_ids[0], "suspended", 300),
        (eligible_ids[1], "suspended", 240),
        (eligible_ids[2], "suspended", 240),
        (too_new_id, "suspended", 30),
        (active_id, "started", 300),
    ] {
        insert_sandbox_with_state(&db.pool, node_id, sandbox_id, lifecycle, age_minutes).await?;
        insert_observed_sandbox(&db.pool, node_id, sandbox_id).await?;
    }

    let request = PruneRequest {
        stale_suspended_age: PositiveDuration::new_panic(Duration::from_secs(60 * 60)),
        orphan_age: PositiveDuration::new_panic(Duration::from_secs(24 * 60 * 60)),
        max_per_tick: 2,
        scan_window: DEFAULT_SCAN_WINDOW,
        windows_per_tick: DEFAULT_WINDOWS_PER_TICK,
    };
    let (from, to) = full_range();
    let deleted = delete_stale_suspended_observed(&db.pool, request, 2, from, to).await?;

    assert_eq!(
        deleted,
        (2, 0, 0),
        "first tick deletes exactly max_per_tick"
    );
    let mut survivors = 0;
    for id in eligible_ids {
        if observed_exists(&db.pool, id).await? {
            survivors += 1;
        }
    }
    assert_eq!(
        survivors, 1,
        "exactly one eligible row awaits the next tick"
    );
    assert!(observed_exists(&db.pool, too_new_id).await?);
    assert!(observed_exists(&db.pool, active_id).await?);

    let deleted = delete_stale_suspended_observed(&db.pool, request, 2, from, to).await?;
    assert_eq!(deleted, (1, 0, 0), "second tick drains the backlog");
    for id in eligible_ids {
        assert!(
            !observed_exists(&db.pool, id).await?,
            "every eligible row is reached across ticks"
        );
    }
    assert!(observed_exists(&db.pool, too_new_id).await?);
    assert!(observed_exists(&db.pool, active_id).await?);

    Ok(())
}

#[tokio::test]
async fn stale_suspended_gc_removes_bare_and_prefixed_sandbox_facets() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    let bare_element = sandbox_id.to_string();
    let network_policy_element = format!("sandbox:{sandbox_id}");

    insert_node(&db.pool, node_id).await?;
    insert_suspended_sandbox(&db.pool, node_id, sandbox_id).await?;
    insert_observed_sandbox(&db.pool, node_id, sandbox_id).await?;
    insert_facet_status_and_condition(&db.pool, node_id, "sandbox-desired-state", &bare_element)
        .await?;
    insert_facet_status_and_condition(&db.pool, node_id, "sandbox-inventory", &bare_element)
        .await?;
    insert_facet_status_and_condition(&db.pool, node_id, "network-policy", &network_policy_element)
        .await?;

    let report = ObservedProjectionDbStore::new(db.pool.clone())
        .prune_observed_projections(prune_request())
        .await?;

    assert_eq!(report.stale_suspended_observed, 1);
    assert_eq!(report.orphaned_facet_status, 3);
    assert_eq!(report.orphaned_facet_conditions, 3);
    assert!(!facet_status_exists(&db.pool, node_id, "sandbox-desired-state", &bare_element).await?);
    assert!(
        !facet_condition_exists(&db.pool, node_id, "sandbox-desired-state", &bare_element).await?
    );
    assert!(!facet_status_exists(&db.pool, node_id, "sandbox-inventory", &bare_element).await?);
    assert!(!facet_condition_exists(&db.pool, node_id, "sandbox-inventory", &bare_element).await?);
    assert!(
        !facet_status_exists(&db.pool, node_id, "network-policy", &network_policy_element).await?
    );

    Ok(())
}

#[tokio::test]
async fn stale_suspended_gc_preserves_fresh_quarantine_recovery_evidence() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();

    insert_node(&db.pool, node_id).await?;
    insert_suspended_sandbox(&db.pool, node_id, sandbox_id).await?;
    insert_observed_sandbox(&db.pool, node_id, sandbox_id).await?;
    insert_quarantine_recovery_facet(&db.pool, node_id, sandbox_id, 0).await?;

    let report = ObservedProjectionDbStore::new(db.pool.clone())
        .prune_observed_projections(prune_request())
        .await?;

    assert_eq!(report.stale_suspended_observed, 0);
    assert!(observed_exists(&db.pool, sandbox_id).await?);
    assert!(
        facet_status_exists(
            &db.pool,
            node_id,
            "sandbox-desired-state",
            &sandbox_id.to_string()
        )
        .await?
    );
    Ok(())
}

#[tokio::test]
async fn stale_suspended_gc_removes_expired_quarantine_recovery_evidence() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();

    insert_node(&db.pool, node_id).await?;
    insert_suspended_sandbox(&db.pool, node_id, sandbox_id).await?;
    insert_observed_sandbox(&db.pool, node_id, sandbox_id).await?;
    insert_quarantine_recovery_facet(&db.pool, node_id, sandbox_id, 120).await?;

    let report = ObservedProjectionDbStore::new(db.pool.clone())
        .prune_observed_projections(prune_request())
        .await?;

    assert_eq!(report.stale_suspended_observed, 1);
    assert!(!observed_exists(&db.pool, sandbox_id).await?);
    assert!(
        !facet_status_exists(
            &db.pool,
            node_id,
            "sandbox-desired-state",
            &sandbox_id.to_string()
        )
        .await?
    );
    Ok(())
}

#[tokio::test]
async fn orphaned_observed_gc_removes_bare_and_prefixed_sandbox_facets() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();
    let bare_element = sandbox_id.to_string();
    let network_policy_element = format!("sandbox:{sandbox_id}");

    insert_node(&db.pool, node_id).await?;
    insert_observed_sandbox(&db.pool, node_id, sandbox_id).await?;
    insert_facet_status_and_condition(&db.pool, node_id, "sandbox-inventory", &bare_element)
        .await?;
    insert_facet_status_and_condition(&db.pool, node_id, "network-policy", &network_policy_element)
        .await?;

    let report = ObservedProjectionDbStore::new(db.pool.clone())
        .prune_observed_projections(prune_request())
        .await?;

    assert_eq!(report.orphaned_observed, 1);
    assert_eq!(report.orphaned_facet_status, 2);
    assert_eq!(report.orphaned_facet_conditions, 2);
    assert!(!facet_status_exists(&db.pool, node_id, "sandbox-inventory", &bare_element).await?);
    assert!(
        !facet_status_exists(&db.pool, node_id, "network-policy", &network_policy_element).await?
    );

    Ok(())
}

#[tokio::test]
async fn orphaned_observed_gc_preserves_fresh_quarantine_recovery_evidence() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();

    insert_node(&db.pool, node_id).await?;
    insert_observed_sandbox(&db.pool, node_id, sandbox_id).await?;
    insert_quarantine_recovery_facet(&db.pool, node_id, sandbox_id, 0).await?;

    let report = ObservedProjectionDbStore::new(db.pool.clone())
        .prune_observed_projections(prune_request())
        .await?;

    assert_eq!(report.orphaned_observed, 0);
    assert!(observed_exists(&db.pool, sandbox_id).await?);
    assert!(
        facet_status_exists(
            &db.pool,
            node_id,
            "sandbox-desired-state",
            &sandbox_id.to_string()
        )
        .await?
    );
    Ok(())
}

#[tokio::test]
async fn orphaned_facet_gc_removes_bare_template_facets_without_inventory() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();

    insert_node(&db.pool, node_id).await?;
    insert_facet_status_and_condition(
        &db.pool,
        node_id,
        "template-desired-state",
        "orphan-template",
    )
    .await?;
    insert_facet_status_and_condition(
        &db.pool,
        node_id,
        "network-policy",
        "template:orphan-template",
    )
    .await?;

    let report = ObservedProjectionDbStore::new(db.pool.clone())
        .prune_observed_projections(prune_request())
        .await?;

    assert_eq!(report.orphaned_facet_status, 2);
    assert_eq!(report.orphaned_facet_conditions, 2);
    assert!(
        !facet_status_exists(
            &db.pool,
            node_id,
            "template-desired-state",
            "orphan-template"
        )
        .await?
    );
    assert!(
        !facet_status_exists(
            &db.pool,
            node_id,
            "network-policy",
            "template:orphan-template"
        )
        .await?
    );

    Ok(())
}

#[tokio::test]
async fn orphaned_facet_gc_keeps_bare_template_facets_with_inventory() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();

    insert_node(&db.pool, node_id).await?;
    insert_template_inventory(&db.pool, node_id, "live-template").await?;
    insert_facet_status_and_condition(
        &db.pool,
        node_id,
        "template-base-snapshot-policy",
        "live-template",
    )
    .await?;

    let report = ObservedProjectionDbStore::new(db.pool.clone())
        .prune_observed_projections(prune_request())
        .await?;

    assert_eq!(report.orphaned_facet_status, 0);
    assert_eq!(report.orphaned_facet_conditions, 0);
    assert!(
        facet_status_exists(
            &db.pool,
            node_id,
            "template-base-snapshot-policy",
            "live-template"
        )
        .await?
    );
    assert!(
        facet_condition_exists(
            &db.pool,
            node_id,
            "template-base-snapshot-policy",
            "live-template"
        )
        .await?
    );

    Ok(())
}

/// With a scan window smaller than the table, one prune call sweeps only the
/// first windows; the persisted lap cursor makes later calls reach the rest,
/// and a finished lap starts over. This is the windowed-sweep contract that
/// replaced the full-table pass.
#[tokio::test]
async fn windowed_prune_reaches_all_rows_across_calls() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let eligible_ids = [SandboxId::new(), SandboxId::new(), SandboxId::new()];
    let active_id = SandboxId::new();

    insert_node(&db.pool, node_id).await?;
    for (sandbox_id, lifecycle) in [
        (eligible_ids[0], "suspended"),
        (eligible_ids[1], "suspended"),
        (eligible_ids[2], "suspended"),
        (active_id, "started"),
    ] {
        insert_sandbox_with_state(&db.pool, node_id, sandbox_id, lifecycle, 300).await?;
        insert_observed_sandbox(&db.pool, node_id, sandbox_id).await?;
    }

    let store = ObservedProjectionDbStore::new(db.pool.clone());
    let request = PruneRequest {
        stale_suspended_age: PositiveDuration::new_panic(Duration::from_secs(60 * 60)),
        orphan_age: PositiveDuration::new_panic(Duration::from_secs(24 * 60 * 60)),
        max_per_tick: 20,
        scan_window: 1,
        windows_per_tick: 1,
    };

    // One 1-row window per call: four observed rows take at most four calls
    // to lap, plus one call that observes the empty tail and resets the lap.
    let mut deleted_total = 0;
    for _ in 0..6 {
        deleted_total += store
            .prune_observed_projections(request)
            .await?
            .stale_suspended_observed;
    }
    assert_eq!(
        deleted_total, 3,
        "every eligible row is reached across calls"
    );
    for id in eligible_ids {
        assert!(!observed_exists(&db.pool, id).await?);
    }
    assert!(
        observed_exists(&db.pool, active_id).await?,
        "ineligible rows survive the full lap"
    );

    Ok(())
}

/// `max_per_tick` bounds one prune call's deletes even when the per-call
/// window budget could sweep further.
#[tokio::test]
async fn windowed_prune_respects_max_per_tick_across_windows() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let eligible_ids = [SandboxId::new(), SandboxId::new(), SandboxId::new()];

    insert_node(&db.pool, node_id).await?;
    for sandbox_id in eligible_ids {
        insert_sandbox_with_state(&db.pool, node_id, sandbox_id, "suspended", 300).await?;
        insert_observed_sandbox(&db.pool, node_id, sandbox_id).await?;
    }

    let store = ObservedProjectionDbStore::new(db.pool.clone());
    let request = PruneRequest {
        stale_suspended_age: PositiveDuration::new_panic(Duration::from_secs(60 * 60)),
        orphan_age: PositiveDuration::new_panic(Duration::from_secs(24 * 60 * 60)),
        max_per_tick: 2,
        scan_window: 1,
        windows_per_tick: 10,
    };

    let report = store.prune_observed_projections(request).await?;
    assert_eq!(
        report.stale_suspended_observed, 2,
        "one call stops at max_per_tick despite remaining window budget"
    );

    let report = store.prune_observed_projections(request).await?;
    assert_eq!(
        report.stale_suspended_observed, 1,
        "the next call finishes the backlog"
    );

    Ok(())
}

/// The observed sweeps delete facet-status rows as side effects of each
/// stale observed row. Those must not consume the facet lap's own budget:
/// under ordinary suspend churn they would zero it every tick and the facet
/// cursor would never advance.
#[tokio::test]
async fn facet_sweep_budget_survives_observed_churn() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let churn_ids = [Uuid::now_v7(), Uuid::now_v7()];
    let orphan_element = Uuid::now_v7().to_string();

    insert_node(&db.pool, node_id).await?;
    // Two stale observed rows whose facet side-deletes alone consume
    // max_per_tick (2) worth of status rows.
    for sandbox_id in churn_ids {
        insert_suspended_sandbox(&db.pool, node_id, SandboxId::from_uuid(sandbox_id)).await?;
        insert_observed_sandbox(&db.pool, node_id, SandboxId::from_uuid(sandbox_id)).await?;
        insert_facet_status_and_condition(
            &db.pool,
            node_id,
            "sandbox-inventory",
            &sandbox_id.to_string(),
        )
        .await?;
    }
    // One aged facet row with no observed backing: only the facet lap can
    // remove it.
    insert_facet_status_and_condition(&db.pool, node_id, "sandbox-inventory", &orphan_element)
        .await?;

    let store = ObservedProjectionDbStore::new(db.pool.clone());
    let request = PruneRequest {
        stale_suspended_age: PositiveDuration::new_panic(Duration::from_secs(60)),
        orphan_age: PositiveDuration::new_panic(Duration::from_secs(60)),
        max_per_tick: 2,
        scan_window: DEFAULT_SCAN_WINDOW,
        windows_per_tick: DEFAULT_WINDOWS_PER_TICK,
    };
    let report = store.prune_observed_projections(request).await?;

    assert_eq!(report.stale_suspended_observed, 2);
    assert!(
        !facet_status_exists(&db.pool, node_id, "sandbox-inventory", &orphan_element).await?,
        "facet lap must run with its own budget despite observed-churn side-deletes"
    );
    assert_eq!(
        report.orphaned_facet_status, 3,
        "two churn side-deletes plus the orphaned facet row"
    );

    Ok(())
}
