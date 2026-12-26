//! Regression tests for warm-pool reflector-lag deferral, cancellation
//! release (`PoolClaimCancelGuard`), and transient admitted-claim lookups.

use std::collections::BTreeMap;
use std::time::Duration;

use axum::http::{Method, StatusCode};
use k8s_openapi::api::core::v1::Pod;
use pplx_space_accounts::{Email, NodeId, OrgId, UserId};
use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
use pplx_space_cluster_pool::{ManualPoolConfigSpec, NewPoolSlot, PoolSlotState, WarmPoolStore};
use pplx_space_db_test_fixtures::{pg_test_db, pg_test_db_with_max_connections};
use pplx_space_execution_spec::{DiskIoLimits, VcpuCount};
use pplx_space_k8s_ids::PodUid;
use pplx_space_net_common::NetworkPolicyV1;
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use pplx_space_substrate::{
    ActorRef, AdmittedPoolClaim, AdmittedPoolClaimLookup, PooledExecutionClaim,
    PooledExecutionClaimRequest, SubstrateAdapter,
};
use pplx_space_test_env::TestResult;
use rstest::rstest;
use sqlx::PgPool;
use tokio::sync::Notify;
use tokio_util::task::TaskTracker;
use uuid::Uuid;

use super::claim_guard::PoolClaimCancelGuard;

use crate::metrics::sandbox::api::SandboxApiMetricIdentity;
use crate::pod_ops::{pooled_claim_pod_cache_is_authoritative, pooled_claim_pod_reflector_lagging};
use crate::sandbox_pod_view::SandboxPodView;
use crate::test_fixtures::{
    kube_status, pod_reply, scripted_kube_client, scripted_kube_client_async,
};
use crate::test_substrate::{TEST_SANDBOX_NAMESPACE, substrate_with_pod_cache_feed};

fn test_pod(
    pod_name: &str,
    uid: &str,
    phase: Option<&str>,
    pod_ip: Option<&str>,
    deleting: bool,
) -> Pod {
    serde_json::from_value(serde_json::json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            "name": pod_name,
            "namespace": TEST_SANDBOX_NAMESPACE,
            "uid": uid,
            "deletionTimestamp": deleting.then_some("2026-12-01T00:00:00Z"),
        },
        "spec": { "nodeName": "pool-node-1" },
        "status": {
            "phase": phase,
            "podIP": pod_ip,
        },
    }))
    .expect("valid test Pod JSON")
}

fn sample_claim(pod_name: &str, uid: Option<&str>, pod_ip: &str) -> PooledExecutionClaim {
    PooledExecutionClaim {
        claim_id: Uuid::now_v7(),
        pool_slot_id: Some(Uuid::now_v7()),
        sandbox_id: SandboxId::new(),
        content_hash: format!("sha256:{}", "a".repeat(64)),
        template_release_id: Some(Uuid::now_v7()),
        pod_name: pod_name.to_string(),
        pod_uid: uid.map(|u| PodUid::parse(u).expect("valid pod uid")),
        execution_generation: 1,
        pod_ip: pod_ip.to_string(),
        vcpu: Some(4),
        memory_mib: Some(2048),
        disk_mib: Some(10_240),
        disk_io_limits: DiskIoLimits::default(),
        active_node_id: Some(NodeId::new()),
        route_identity: None,
    }
}

#[rstest]
#[case::pending_same_uid_no_ip(Some("uid-1"), Some("Pending"), None, false, true, false)]
#[case::none_phase_same_uid(Some("uid-1"), None, None, false, true, false)]
#[case::running_usable(Some("uid-1"), Some("Running"), Some("10.90.0.11"), false, false, true)]
#[case::running_without_ip_falls_through(Some("uid-1"), Some("Running"), None, false, false, false)]
#[case::unknown_phase_falls_through(Some("uid-1"), Some("Unknown"), None, false, false, false)]
#[case::deleting_pending_authoritative(Some("uid-1"), Some("Pending"), None, true, false, true)]
#[case::failed_terminal_authoritative(Some("uid-1"), Some("Failed"), None, false, false, true)]
#[case::different_uid_falls_through(Some("uid-other"), Some("Pending"), None, false, false, false)]
#[case::claim_without_uid(None, Some("Pending"), None, false, false, false)]
fn pooled_claim_pod_cache_classification_matrix(
    #[case] claim_uid: Option<&str>,
    #[case] phase: Option<&str>,
    #[case] pod_ip: Option<&str>,
    #[case] deleting: bool,
    #[case] expected_lagging: bool,
    #[case] expected_authoritative: bool,
) {
    let claim = sample_claim("space-sbx-lag-g1", claim_uid, "10.90.0.11");
    let pod = test_pod("space-sbx-lag-g1", "uid-1", phase, pod_ip, deleting);
    let view = SandboxPodView::from(pod);
    assert_eq!(
        pooled_claim_pod_reflector_lagging(&claim, &view),
        expected_lagging
    );
    assert_eq!(
        pooled_claim_pod_cache_is_authoritative(&claim, &view),
        expected_authoritative
    );
}

struct PoolTestSeed {
    org_id: OrgId,
    user_id: UserId,
    config_id: Uuid,
    release_id: Uuid,
    content_hash: String,
}

impl PoolTestSeed {
    async fn create(pool: &PgPool) -> TestResult<Self> {
        let org_id = OrgId::new();
        let user_id = UserId::new();
        let node_id = NodeId::new();
        let content_hash = format!("sha256:{}", "b".repeat(64));

        pplx_space_accounts_store::organizations::create_organization(
            pool,
            pplx_space_accounts_store::organizations::NewOrganization {
                id: org_id,
                name: "Claim Guard Test".to_string(),
                slug: format!("claim-guard-test-{org_id}"),
                parent_id: None,
                theme_primary: None,
                theme_secondary: None,
                logo_url: None,
            },
        )
        .await?;
        pplx_space_accounts_store::users::create_user(
            pool,
            pplx_space_accounts_store::users::NewUser {
                id: user_id,
                email: format!("claim-guard-{user_id}@example.com"),
                password_hash: "unused".to_string(),
                display_name: "Claim Guard Test".to_string(),
                org_id,
                role: pplx_space_accounts_store::UserRole::Member,
            },
        )
        .await?;
        pplx_space_template_store::templates::insert_if_absent(
            pool,
            pplx_space_template_store::templates::NewTemplate {
                id: pplx_space_template_model::TemplateId::new(),
                name: "seed",
                description: None,
                org_id: Some(org_id),
                visibility: pplx_space_template_model::TemplateVisibility::Generic,
                network_policy: &NetworkPolicyV1::default(),
                desired_state: pplx_space_template_model::TemplateDesiredState::Present,
            },
        )
        .await?;
        let mut conn = pool.acquire().await?;
        let release_id = pplx_space_template_release_store::registration::insert_release(
            &mut *conn,
            "seed",
            "fc",
            &content_hash,
            None,
            None,
        )
        .await?
        .ok_or("seed release already exists")?
        .id;
        drop(conn);
        pplx_space_template_store::release_tags::insert_if_absent(
            pool,
            release_id,
            "seed",
            &pplx_space_template_model::TemplateTag::parse("latest")?,
        )
        .await?;
        let mut tx = pool.begin().await?;
        let config_id = WarmPoolStore::upsert_manual_config(
            &mut *tx,
            release_id,
            &ManualPoolConfigSpec {
                vcpu: 4,
                memory_mib: 2048,
                disk_mib: None,
                reset_disk_to_template_default: false,
                target_ready_slots: 2,
                refill_per_tick: 1,
                max_warming_slots: 2,
                namespace: TEST_SANDBOX_NAMESPACE,
                enabled: true,
                encryptable: false,
            },
        )
        .await?;
        pplx_space_node_registration_store::register_k8s_node(
            &mut *tx,
            pplx_space_node_registration_store::K8sNodeRegistration {
                node_id,
                name: "pool-node-1",
                uid: "node-uid-1",
                role: pplx_space_node_model::NodeRole::Worker,
                address: Some("10.0.0.10"),
                state: "registered",
                manage_state: true,
                instance_id: None,
            },
            |_| {},
        )
        .await?;
        tx.commit().await?;

        Ok(Self {
            org_id,
            user_id,
            config_id,
            release_id,
            content_hash,
        })
    }

    async fn insert_ready_slot(
        &self,
        pool: &PgPool,
        pod_name: &str,
        pod_uid: &str,
        pod_ip: &str,
        ready_at_offset_secs: i64,
    ) -> TestResult<(Uuid, SandboxId)> {
        let sandbox_id = SandboxId::new();
        let store = WarmPoolStore::new(Db::from(pool.clone()));
        let slot = store
            .insert_warming_slot(NewPoolSlot {
                config_id: self.config_id,
                template_release_id: self.release_id,
                reserved_sandbox_id: sandbox_id,
                template_name: &pplx_space_template_model::TemplateName::parse("seed")?,
                content_hash: self.content_hash.parse()?,
                vcpu: VcpuCount::try_from_u32(4)?,
                memory: pplx_space_byte_size::MemorySize::mib(2048)?,
                pod_name,
                pod_namespace: TEST_SANDBOX_NAMESPACE,
            })
            .await?;
        store
            .mark_slot_ready(slot.id, pod_uid, pod_ip, "pool-node-1")
            .await?;
        sqlx::query(sql!(
            "UPDATE kubernetes_pool_slots
             SET ready_at = NOW() + make_interval(secs => $2)
             WHERE id = $1"
        ))
        .bind(slot.id)
        .bind(ready_at_offset_secs as f64)
        .execute(pool)
        .await?;
        Ok((slot.id, sandbox_id))
    }

    fn actor(&self, email: &str) -> TestResult<ActorRef> {
        Ok(ActorRef::new(
            self.user_id,
            self.org_id,
            Email::parse(email)?,
        ))
    }

    fn request<'a>(
        &self,
        actor: &'a ActorRef,
        env: &'a BTreeMap<String, String>,
        auto_lifecycle: &'a AutoLifecyclePolicy,
        template_network_policy: &'a NetworkPolicyV1,
    ) -> PooledExecutionClaimRequest<'a> {
        PooledExecutionClaimRequest {
            usage_owner_json: None,
            metric_identity: SandboxApiMetricIdentity::native("create"),
            actor,
            template: "seed",
            content_hash: None,
            template_release_id: None,
            runtime: "fc",
            vcpu: Some(4),
            memory_mib: Some(2048),
            env,
            auto_lifecycle,
            network_policy_override: None,
            network_policy_generation: 0,
            template_network_policy,
            template_network_policy_generation: 0,
            volume_encryption: false,
            client_id: None,
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn claim_defers_reflector_lagging_slot_adopts_healthy_next_and_rotates_ready_at() -> TestResult
{
    let db = pg_test_db().await?;
    let seed = PoolTestSeed::create(&db.pool).await?;
    let (lag_slot_id, _lag_sbx) = seed
        .insert_ready_slot(&db.pool, "space-sbx-lag-g1", "uid-lag", "10.90.0.11", -120)
        .await?;
    let (_ok_slot_id, ok_sbx) = seed
        .insert_ready_slot(&db.pool, "space-sbx-ok-g1", "uid-ok", "10.90.0.12", -60)
        .await?;
    let initial_lag_ready_at: time::OffsetDateTime = sqlx::query_scalar(sql!(
        "SELECT ready_at FROM kubernetes_pool_slots WHERE id = $1"
    ))
    .bind(lag_slot_id)
    .fetch_one(&db.pool)
    .await?;

    let (client, log) =
        scripted_kube_client(|_req| kube_status(StatusCode::INTERNAL_SERVER_ERROR, "unexpected"));
    let (mut substrate, _feed) = substrate_with_pod_cache_feed(
        db.pool.clone(),
        client,
        9090,
        vec![
            test_pod("space-sbx-lag-g1", "uid-lag", Some("Pending"), None, false),
            test_pod(
                "space-sbx-ok-g1",
                "uid-ok",
                Some("Running"),
                Some("10.90.0.12"),
                false,
            ),
        ],
        true,
    );
    substrate.budgets.reflector_wait = Duration::from_millis(5);

    let actor = seed.actor("claim@example.com")?;
    let env = BTreeMap::new();
    let auto_lifecycle = AutoLifecyclePolicy::default();
    let policy = NetworkPolicyV1::default();
    let attempt = substrate
        .claim_pooled_execution(&seed.request(&actor, &env, &auto_lifecycle, &policy))
        .await?;
    let chosen = attempt.claim.expect("second healthy slot must be adopted");
    assert_eq!(chosen.sandbox_id, ok_sbx);
    assert!(
        log.lock().unwrap().is_empty(),
        "reflector-lagging slot must not trigger apiserver GETs"
    );

    let (lag_state, lag_claim_id, new_lag_ready_at): (String, Option<Uuid>, time::OffsetDateTime) =
        sqlx::query_as(sql!(
            "SELECT state, claim_id, ready_at FROM kubernetes_pool_slots WHERE id = $1"
        ))
        .bind(lag_slot_id)
        .fetch_one(&db.pool)
        .await?;
    assert_eq!(lag_state, PoolSlotState::Ready.as_str());
    assert!(lag_claim_id.is_none());
    assert!(
        new_lag_ready_at > initial_lag_ready_at,
        "lagging slot release must rotate ready_at forward"
    );

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn cancelled_claim_releases_deferred_lagging_and_active_slots_on_drop() -> TestResult {
    let db = pg_test_db().await?;
    let seed = PoolTestSeed::create(&db.pool).await?;
    let (lag_slot_id, _) = seed
        .insert_ready_slot(&db.pool, "space-sbx-lag-g1", "uid-lag", "10.90.0.11", -120)
        .await?;
    let (active_slot_id, _) = seed
        .insert_ready_slot(
            &db.pool,
            "space-sbx-active-g1",
            "uid-active",
            "10.90.0.12",
            -60,
        )
        .await?;

    let entered_get = std::sync::Arc::new(Notify::new());
    let release_get = std::sync::Arc::new(Notify::new());
    let entered_clone = entered_get.clone();
    let release_clone = release_get.clone();
    let (client, _log) = scripted_kube_client_async(move |req| {
        let entered = entered_clone.clone();
        let release = release_clone.clone();
        async move {
            assert_eq!(req.method, Method::GET);
            entered.notify_one();
            release.notified().await;
            pod_reply(&test_pod(
                "space-sbx-active-g1",
                "uid-active",
                Some("Running"),
                Some("10.90.0.12"),
                false,
            ))
        }
    });

    // Only the lagging pod is in the healthy reflector; the second slot is
    // absent from cache so `read_pooled_claim_pod_with_wait` blocks on the
    // fallback GET where we drop the future.
    let (mut substrate, _feed) = substrate_with_pod_cache_feed(
        db.pool.clone(),
        client,
        9090,
        vec![test_pod(
            "space-sbx-lag-g1",
            "uid-lag",
            Some("Pending"),
            None,
            false,
        )],
        true,
    );
    substrate.budgets.reflector_wait = Duration::from_millis(5);
    let task_tracker = substrate.task_tracker.clone();

    let actor = seed.actor("cancel@example.com")?;
    let env = BTreeMap::new();
    let auto_lifecycle = AutoLifecyclePolicy::default();
    let policy = NetworkPolicyV1::default();
    let req = seed.request(&actor, &env, &auto_lifecycle, &policy);
    {
        let claim_fut = substrate.claim_pooled_execution(&req);
        tokio::pin!(claim_fut);
        tokio::select! {
            _ = &mut claim_fut => panic!("claim future should stay suspended on GET"),
            _ = entered_get.notified() => {}
        }
        // Dropping `claim_fut` here triggers `PoolClaimCancelGuard::drop`.
    }
    release_get.notify_one();
    drop(_feed);

    task_tracker.close();
    tokio::time::timeout(Duration::from_secs(5), task_tracker.wait()).await?;

    for slot_id in [lag_slot_id, active_slot_id] {
        let (state, claim_id): (String, Option<Uuid>) = sqlx::query_as(sql!(
            "SELECT state, claim_id FROM kubernetes_pool_slots WHERE id = $1"
        ))
        .bind(slot_id)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(state, PoolSlotState::Ready.as_str());
        assert!(
            claim_id.is_none(),
            "cancelled claim must release slot {slot_id}"
        );
    }

    Ok(())
}

#[rstest]
#[case::reflector_lag_apiserver_still_pending(
    true,
    Some(test_pod("space-sbx-adm-g1", "uid-adm", Some("Pending"), None, false)),
    Some(test_pod("space-sbx-adm-g1", "uid-adm", Some("Pending"), None, false)),
    StatusCode::INTERNAL_SERVER_ERROR,
    1
)]
#[case::reflector_lag_apiserver_429(
    true,
    Some(test_pod("space-sbx-adm-g1", "uid-adm", Some("Pending"), None, false)),
    None,
    StatusCode::TOO_MANY_REQUESTS,
    1
)]
#[case::degraded_fallback_429(false, None, None, StatusCode::TOO_MANY_REQUESTS, 1)]
#[tokio::test(flavor = "current_thread")]
async fn admitted_lookup_returns_transient_without_invalidating_slot(
    #[case] watch_healthy: bool,
    #[case] cached_pod: Option<Pod>,
    #[case] apiserver_pod: Option<Pod>,
    #[case] fallback_status: StatusCode,
    #[case] expected_gets: usize,
) -> TestResult {
    let db = pg_test_db().await?;
    let seed = PoolTestSeed::create(&db.pool).await?;
    let (slot_id, sandbox_id) = seed
        .insert_ready_slot(&db.pool, "space-sbx-adm-g1", "uid-adm", "10.90.0.15", -30)
        .await?;
    let claim_id = Uuid::now_v7();
    sqlx::query(sql!(
        "UPDATE kubernetes_pool_slots
         SET state = 'claimed', claim_id = $2, claimed_at = NOW()
         WHERE id = $1"
    ))
    .bind(slot_id)
    .bind(claim_id)
    .execute(&db.pool)
    .await?;

    let (client, log) = scripted_kube_client(move |_req| match apiserver_pod.as_ref() {
        Some(pod) => pod_reply(pod),
        None => kube_status(fallback_status, "transient"),
    });
    let (mut substrate, _feed) = substrate_with_pod_cache_feed(
        db.pool.clone(),
        client,
        9090,
        cached_pod.into_iter().collect(),
        watch_healthy,
    );
    substrate.budgets.reflector_wait = Duration::from_millis(5);

    let actor = seed.actor("admitted@example.com")?;
    let env = BTreeMap::new();
    let auto_lifecycle = AutoLifecyclePolicy::default();
    let policy = NetworkPolicyV1::default();
    let lookup = substrate
        .lookup_admitted_pooled_execution(
            &seed.request(&actor, &env, &auto_lifecycle, &policy),
            AdmittedPoolClaim {
                claim_id,
                pool_slot_id: slot_id,
            },
            sandbox_id,
        )
        .await?;
    assert!(matches!(lookup, AdmittedPoolClaimLookup::Transient));
    assert_eq!(log.lock().unwrap().len(), expected_gets);

    let (state, stored_claim_id): (String, Option<Uuid>) = sqlx::query_as(sql!(
        "SELECT state, claim_id FROM kubernetes_pool_slots WHERE id = $1"
    ))
    .bind(slot_id)
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(state, PoolSlotState::Claimed.as_str());
    assert_eq!(stored_claim_id, Some(claim_id));

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn admitted_lookup_verifies_lagging_pending_pod_against_apiserver_and_adopts() -> TestResult {
    let db = pg_test_db().await?;
    let seed = PoolTestSeed::create(&db.pool).await?;
    let (slot_id, sandbox_id) = seed
        .insert_ready_slot(&db.pool, "space-sbx-adm-g1", "uid-adm", "10.90.0.15", -30)
        .await?;
    let claim_id = Uuid::now_v7();
    sqlx::query(sql!(
        "UPDATE kubernetes_pool_slots
         SET state = 'claimed', claim_id = $2, claimed_at = NOW()
         WHERE id = $1"
    ))
    .bind(slot_id)
    .bind(claim_id)
    .execute(&db.pool)
    .await?;

    let ready_pod = test_pod(
        "space-sbx-adm-g1",
        "uid-adm",
        Some("Running"),
        Some("10.90.0.15"),
        false,
    );
    let (client, log) = scripted_kube_client(move |_req| pod_reply(&ready_pod));
    let (mut substrate, _feed) = substrate_with_pod_cache_feed(
        db.pool.clone(),
        client,
        9090,
        vec![test_pod(
            "space-sbx-adm-g1",
            "uid-adm",
            Some("Pending"),
            None,
            false,
        )],
        true,
    );
    substrate.budgets.reflector_wait = Duration::from_millis(5);

    let actor = seed.actor("admitted-adopt@example.com")?;
    let env = BTreeMap::new();
    let auto_lifecycle = AutoLifecyclePolicy::default();
    let policy = NetworkPolicyV1::default();
    let lookup = substrate
        .lookup_admitted_pooled_execution(
            &seed.request(&actor, &env, &auto_lifecycle, &policy),
            AdmittedPoolClaim {
                claim_id,
                pool_slot_id: slot_id,
            },
            sandbox_id,
        )
        .await?;
    let AdmittedPoolClaimLookup::Adoptable { claim, .. } = lookup else {
        panic!("expected Adoptable after apiserver verification");
    };
    assert_eq!(claim.sandbox_id, sandbox_id);
    assert_eq!(claim.claim_id, claim_id);
    assert_eq!(log.lock().unwrap().len(), 1);

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn drop_release_does_not_starve_uncontended_claims_when_one_row_is_locked() -> TestResult {
    let db = pg_test_db_with_max_connections(6).await?;
    let seed = PoolTestSeed::create(&db.pool).await?;

    let mut slots = Vec::new();
    for (idx, (pod_name, uid, ip)) in [
        ("space-sbx-lock-0", "uid-lock-0", "10.90.0.21"),
        ("space-sbx-lock-1", "uid-lock-1", "10.90.0.22"),
        ("space-sbx-lock-2", "uid-lock-2", "10.90.0.23"),
    ]
    .into_iter()
    .enumerate()
    {
        let (slot_id, sandbox_id) = seed
            .insert_ready_slot(&db.pool, pod_name, uid, ip, -120 + (idx as i64) * 30)
            .await?;
        let mut claim = sample_claim(pod_name, Some(uid), ip);
        claim.pool_slot_id = Some(slot_id);
        claim.sandbox_id = sandbox_id;
        sqlx::query(sql!(
            "UPDATE kubernetes_pool_slots
             SET state = 'claimed', claim_id = $2, claimed_at = NOW()
             WHERE id = $1"
        ))
        .bind(slot_id)
        .bind(claim.claim_id)
        .execute(&db.pool)
        .await?;
        slots.push((slot_id, claim));
    }

    let (blocked_slot_id, blocked_claim) = slots.remove(0);
    let (uncontended_deferred_id, uncontended_deferred_claim) = slots.remove(0);
    let (uncontended_active_id, uncontended_active_claim) = slots.remove(0);

    let mut lock_tx = db.pool.begin().await?;
    let _: Uuid = sqlx::query_scalar(sql!(
        "SELECT id FROM kubernetes_pool_slots WHERE id = $1 FOR UPDATE"
    ))
    .bind(blocked_slot_id)
    .fetch_one(&mut *lock_tx)
    .await?;

    let task_tracker = TaskTracker::new();
    {
        let mut guard = PoolClaimCancelGuard::new(Db::from(db.pool.clone()), task_tracker.clone());
        guard.track_active(&blocked_claim);
        guard.defer_active_as_lagging();
        guard.track_active(&uncontended_deferred_claim);
        guard.defer_active_as_lagging();
        guard.track_active(&uncontended_active_claim);
    }

    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let ready_count: i64 = sqlx::query_scalar(sql!(
                "SELECT COUNT(*) FROM kubernetes_pool_slots
                 WHERE id IN ($1, $2) AND state = 'ready' AND claim_id IS NULL"
            ))
            .bind(uncontended_deferred_id)
            .bind(uncontended_active_id)
            .fetch_one(&db.pool)
            .await?;
            if ready_count == 2 {
                return Ok::<_, sqlx::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await??;

    let (blocked_state, blocked_claim_id): (String, Option<Uuid>) = sqlx::query_as(sql!(
        "SELECT state, claim_id FROM kubernetes_pool_slots WHERE id = $1"
    ))
    .bind(blocked_slot_id)
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(blocked_state, PoolSlotState::Claimed.as_str());
    assert_eq!(blocked_claim_id, Some(blocked_claim.claim_id));

    lock_tx.rollback().await?;
    task_tracker.close();
    tokio::time::timeout(Duration::from_secs(5), task_tracker.wait()).await?;

    let (released_state, released_claim_id): (String, Option<Uuid>) = sqlx::query_as(sql!(
        "SELECT state, claim_id FROM kubernetes_pool_slots WHERE id = $1"
    ))
    .bind(blocked_slot_id)
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(released_state, PoolSlotState::Ready.as_str());
    assert!(released_claim_id.is_none());

    Ok(())
}
