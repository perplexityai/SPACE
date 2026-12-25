//! Unit and DB-backed tests for warm-pool node-health eviction and fail-open gating.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};

use k8s_openapi::api::core::v1::{NodeCondition, NodeSpec, NodeStatus, PodCondition, Taint};
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use kube::{
    client::{Body as KubeBody, ClientBuilder},
    runtime::{reflector, watcher::Event},
};
use pplx_space_byte_size::MemorySize;
use pplx_space_cluster_pool::{ManualPoolConfigSpec, NewPoolSlot, PoolSlot, PoolSlotState};
use pplx_space_content_digest::{ContentHash, Digest};
use pplx_space_control_plane::controllers::substrate::{
    direct::DirectSubstrate, environment_placement::EnvironmentPlacementGate,
};
use pplx_space_db_test_fixtures::pg_test_db;
use pplx_space_execution_spec::{EnvironmentReference, VcpuCount};
use pplx_space_node_model::{
    NodeGroup, NodeGroupId, NodeGroupName, NodeGroupPolicy, TemplateCompatSpec,
};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_pod::{
    ENVIRONMENT_USABLE_LABEL_VALUE, NODE_SERVICES_NOT_READY_VALUE, NODE_SERVICES_READY_LABEL,
    NodeGroupPlacement, SANDBOX_NETWORK_SLOTS_RESOURCE, SANDBOX_NODE_GROUP_LABEL,
    SANDBOX_POOL_CONFIG_ID_KEY, SANDBOX_POOL_ROLE_KEY, SANDBOX_POOL_ROLE_WARM,
    environment_label_key,
};
use pplx_space_sql_locator::sql;
use pplx_space_template_model::{TemplateName, TemplateVisibility};
use time::{Duration as TimeDuration, OffsetDateTime};
use tonic::codegen::http::{Method, Request, StatusCode};

use crate::env_config::EnvConfig;

use super::node_health::{
    FORWARD_RULES_LABEL_ABSENCE_WAIT, ForwardRulesLabelAbsence, NodeEvictionScope,
    NodeHealthSnapshot, UnboundWarmingSlot,
    UnhealthyNodeReason::{self, Cordoned, NotReady},
};
use super::probe::{SbxManagerWarmSlotReadyProbe, WARM_SLOT_STARTED_PROBE_TIMEOUT};
use super::sweeps::RetirementCandidate;
use super::tests::{
    SPACED_WAIT_READY, TestResult, TestWorkerApi, fill_execution_metadata,
    kubernetes_json_response, pool_pod_config, pool_slot_created_at, reconcile_test_reconciler,
    running_ready_pod, seed_pool_config, seeded_pool_config, set_pool_max_warming,
};
use super::*;

const NR: Option<&str> = Some(NODE_SERVICES_NOT_READY_VALUE);
pub(super) const OK: Option<&str> = Some("true");

fn node_store_from(nodes: impl IntoIterator<Item = Node>) -> Store<Node> {
    let (store, mut writer) = reflector::store();
    writer.apply_watcher_event(&Event::Init);
    for node in nodes {
        writer.apply_watcher_event(&Event::InitApply(node));
    }
    writer.apply_watcher_event(&Event::InitDone);
    store
}

pub(super) fn cap(
    nodes: impl IntoIterator<Item = Node>,
    cfg: &SandboxPodConfigValues,
) -> NodeHealthSnapshot {
    NodeHealthSnapshot::capture(&node_store_from(nodes), &pod_cache_from([]).store, cfg)
}

fn pod_cache_from(pods: impl IntoIterator<Item = Pod>) -> PodCache {
    let (store, mut writer) = reflector::store();
    writer.apply_watcher_event(&Event::Init);
    for pod in pods {
        writer.apply_watcher_event(&Event::InitApply(SandboxPodView::from(pod)));
    }
    writer.apply_watcher_event(&Event::InitDone);
    PodCache {
        store,
        ready: ReflectorReady::always_ready(),
    }
}

fn wnode(name: &str, cordoned: bool, ready: bool, svc_ready: Option<&str>) -> Node {
    let mut labels = BTreeMap::from([("space.pplx.net/node-pool".into(), "workers".into())]);
    if let Some(v) = svc_ready {
        labels.insert(NODE_SERVICES_READY_LABEL.into(), v.into());
    }
    let cond = NodeCondition {
        type_: "Ready".into(),
        status: if ready { "True" } else { "False" }.into(),
        ..Default::default()
    };
    Node {
        metadata: ObjectMeta {
            name: Some(name.into()),
            labels: Some(labels),
            ..Default::default()
        },
        spec: Some(NodeSpec {
            unschedulable: cordoned.then_some(true),
            ..Default::default()
        }),
        status: Some(NodeStatus {
            conditions: Some(vec![cond]),
            ..Default::default()
        }),
    }
}

pub(super) fn wnode_slots(
    name: &str,
    cord: bool,
    ready: bool,
    svc: Option<&str>,
    slots: Option<&str>,
) -> Node {
    let mut node = wnode(name, cord, ready, svc);
    if let Some(s) = slots {
        let alloc = node
            .status
            .get_or_insert_default()
            .allocatable
            .get_or_insert_default();
        alloc.insert(SANDBOX_NETWORK_SLOTS_RESOURCE.into(), Quantity(s.into()));
    }
    node
}

fn tainted(mut node: Node, key: &str) -> Node {
    node.spec
        .get_or_insert_with(NodeSpec::default)
        .taints
        .get_or_insert_with(Vec::new)
        .push(Taint {
            key: key.into(),
            value: Some("1".into()),
            effect: "NoSchedule".into(),
            time_added: None,
        });
    node
}

fn wpod(name: &str, cfg: Uuid, node: &str, ready: bool) -> Pod {
    let mut pod = running_ready_pod(&format!("uid-{name}"), "127.0.0.1", node);
    pod.metadata.name = Some(name.into());
    pod.metadata.resource_version = Some("rv-1".into());
    pod.metadata.labels = Some(BTreeMap::from([
        (SANDBOX_POOL_ROLE_KEY.into(), SANDBOX_POOL_ROLE_WARM.into()),
        (SANDBOX_POOL_CONFIG_ID_KEY.into(), cfg.to_string()),
    ]));
    if !ready {
        let st = pod.status.as_mut().unwrap();
        st.phase = Some("Pending".into());
        st.pod_ip = None;
        st.conditions = None;
    }
    pod
}

fn wpod_state(name: &str, cfg: Uuid, node: Option<&str>, phase: &str) -> Pod {
    let mut pod = wpod(name, cfg, node.unwrap_or(""), false);
    pod.spec.as_mut().unwrap().node_name = node.map(Into::into);
    pod.status.as_mut().unwrap().phase = Some(phase.into());
    pod
}

fn wpod_unsched(name: &str, cfg: Uuid) -> Pod {
    let mut pod = wpod_state(name, cfg, None, "Pending");
    pod.status.get_or_insert_default().conditions = Some(vec![PodCondition {
        type_: "PodScheduled".into(),
        status: "False".into(),
        reason: Some("Unschedulable".into()),
        ..Default::default()
    }]);
    pod
}

type SharedVec<T> = Arc<Mutex<Vec<T>>>;

fn empty_node_list() -> serde_json::Value {
    serde_json::json!({"apiVersion": "v1", "kind": "List", "metadata": {}, "items": []})
}

type KubeRes =
    Result<tonic::codegen::http::Response<KubeBody>, Box<dyn std::error::Error + Send + Sync>>;

async fn req_json<T: serde::de::DeserializeOwned>(req: Request<KubeBody>) -> TestResult<T> {
    let b = http_body_util::BodyExt::collect(req.into_body())
        .await?
        .to_bytes();
    Ok(serde_json::from_slice(&b)?)
}

async fn record_created_pod(req: Request<KubeBody>, crt_s: &SharedVec<Pod>) -> KubeRes {
    let pod: Pod = req_json(req).await?;
    crt_s.lock().unwrap().push(pod.clone());
    kubernetes_json_response(StatusCode::CREATED, &pod)
}

fn kube_err(code: StatusCode, reason: &str) -> KubeRes {
    let st = serde_json::json!({"apiVersion": "v1", "kind": "Status", "status": "Failure", "reason": reason, "code": code.as_u16()});
    kubernetes_json_response(code, &st)
}

#[derive(Default)]
struct MockKubeFaults {
    panic_delete_once: AtomicBool,
    conflict_delete_once: AtomicBool,
    not_found_delete_once: AtomicBool,
    ambiguous_post_once: AtomicBool,
    delete_opts: Mutex<Vec<serde_json::Value>>,
    pod_gets: Mutex<Vec<String>>,
}

fn cold_pod_cache(pc: &PodCache) -> PodCache {
    PodCache {
        store: pc.store.clone(),
        ready: ReflectorReady::new(),
    }
}

fn mock_kube() -> (Client, SharedVec<String>, SharedVec<Pod>) {
    mock_kube_faults(None)
}

fn mock_kube_faults(
    faults: Option<Arc<MockKubeFaults>>,
) -> (Client, SharedVec<String>, SharedVec<Pod>) {
    let (deleted, created): (SharedVec<String>, SharedVec<Pod>) = Default::default();
    let (del_s, crt_s) = (Arc::clone(&deleted), Arc::clone(&created));
    let svc = tower::service_fn(move |req: Request<KubeBody>| {
        let (del_s, crt_s, faults) = (Arc::clone(&del_s), Arc::clone(&crt_s), faults.clone());
        async move {
            match (req.method().clone(), req.uri().path()) {
                (Method::GET, "/api/v1/nodes") => {
                    kubernetes_json_response(StatusCode::OK, &empty_node_list())
                }
                (Method::GET, p) if p.starts_with("/api/v1/namespaces/space/pods/") => {
                    if let Some(f) = &faults {
                        let name = p.rsplit('/').next().unwrap().into();
                        f.pod_gets.lock().unwrap().push(name);
                    }
                    Err(format!("unexpected pod GET: {p}").into())
                }
                (Method::DELETE, p) if p.starts_with("/api/v1/namespaces/space/pods/") => {
                    let name: String = p.rsplit('/').next().unwrap().into();
                    del_s.lock().unwrap().push(name);
                    if let Some(f) = &faults {
                        let opts = req_json(req).await?;
                        f.delete_opts.lock().unwrap().push(opts);
                        assert!(
                            !f.panic_delete_once.swap(false, Ordering::SeqCst),
                            "simulated delete panic"
                        );
                        if f.conflict_delete_once.swap(false, Ordering::SeqCst) {
                            return kube_err(StatusCode::CONFLICT, "Conflict");
                        }
                        if f.not_found_delete_once.swap(false, Ordering::SeqCst) {
                            return kube_err(StatusCode::NOT_FOUND, "NotFound");
                        }
                    }
                    kubernetes_json_response(StatusCode::OK, &Pod::default())
                }
                (Method::POST, "/api/v1/namespaces/space/pods") => {
                    if let Some(f) = &faults
                        && f.ambiguous_post_once.swap(false, Ordering::SeqCst)
                    {
                        let _ = req_json::<Pod>(req).await?;
                        return kube_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalError");
                    }
                    record_created_pod(req, &crt_s).await
                }
                (m, p) => Err(format!("unexpected K8s call: {m} {p}").into()),
            }
        }
    });
    (ClientBuilder::new(svc, "space").build(), deleted, created)
}

fn has_required_expr(pod: &Pod, key: &str, op: &str, val: &str) -> bool {
    let na = pod
        .spec
        .as_ref()
        .and_then(|s| s.affinity.as_ref())
        .and_then(|a| a.node_affinity.as_ref());
    let Some(req) = na.and_then(|n| {
        n.required_during_scheduling_ignored_during_execution
            .as_ref()
    }) else {
        return false;
    };
    req.node_selector_terms
        .iter()
        .flat_map(|t| t.match_expressions.iter().flatten())
        .any(|e| {
            e.key == key
                && e.operator == op
                && e.values.as_deref() == Some([val.to_string()].as_slice())
        })
}

fn has_services_affinity(pod: &Pod) -> bool {
    has_required_expr(
        pod,
        NODE_SERVICES_READY_LABEL,
        "NotIn",
        NODE_SERVICES_NOT_READY_VALUE,
    )
}

fn evict(
    s: &NodeHealthSnapshot,
    n: &str,
    c: &SandboxPodConfigValues,
) -> Option<UnhealthyNodeReason> {
    s.eviction_reason(n, c, true, None, None, false)
}

fn eff(s: &NodeHealthSnapshot, cfg: &SandboxPodConfigValues) -> bool {
    s.effective_pool_pod_config(cfg, None, None, false)
        .node_services_ready_affinity
}

fn eff_scoped(
    s: &NodeHealthSnapshot,
    cfg: &SandboxPodConfigValues,
    pl: Option<&NodeGroupPlacement>,
    env: Option<&EnvironmentReference>,
) -> bool {
    s.effective_pool_pod_config(cfg, pl, env, false)
        .node_services_ready_affinity
}

struct SeededPool {
    pool: sqlx::PgPool,
    store: WarmPoolStore,
    config_id: Uuid,
    rel_id: Uuid,
    tname: TemplateName,
    hash: ContentHash,
}

impl SeededPool {
    async fn new(pool: &sqlx::PgPool, fill: u8) -> TestResult<Self> {
        let store = WarmPoolStore::new(Db::from(pool.clone()));
        let tname = TemplateName::parse(format!("app-runtime-{fill:02x}"))?;
        let (rel_id, config_id) = (Uuid::now_v7(), Uuid::now_v7());
        let hash = ContentHash::new(Digest::sha256([fill; 32]));
        seed_pool_config(pool, &tname, rel_id, config_id, hash).await?;
        set_pool_max_warming(pool, config_id, 4).await?;
        Ok(Self {
            pool: pool.clone(),
            store,
            config_id,
            rel_id,
            tname,
            hash,
        })
    }

    async fn warming(&self, pod_name: &str) -> TestResult<PoolSlot> {
        Ok(self
            .store
            .insert_warming_slot(NewPoolSlot {
                config_id: self.config_id,
                template_release_id: self.rel_id,
                reserved_sandbox_id: SandboxId::new(),
                template_name: &self.tname,
                content_hash: self.hash,
                vcpu: VcpuCount::try_from_u32(2)?,
                memory: MemorySize::mib(1024)?,
                pod_name,
                pod_namespace: "space",
            })
            .await?)
    }

    async fn ready(&self, pod_name: &str, node: &str) -> TestResult<PoolSlot> {
        let slot = self.warming(pod_name).await?;
        let uid = format!("uid-{pod_name}");
        self.store
            .mark_slot_ready(slot.id, &uid, "127.0.0.1", node)
            .await?;
        Ok(slot)
    }

    async fn open_ids(&self) -> TestResult<BTreeSet<Uuid>> {
        Ok(self
            .store
            .open_slots(self.config_id)
            .await?
            .into_iter()
            .map(|s| s.id)
            .collect())
    }

    async fn set_target_ready(&self, target_ready_slots: i32) -> TestResult<()> {
        let mut tx = self.store.pool().begin().await?;
        let spec = ManualPoolConfigSpec {
            vcpu: 2,
            memory_mib: 1024,
            disk_mib: None,
            reset_disk_to_template_default: false,
            target_ready_slots,
            refill_per_tick: target_ready_slots.max(1),
            max_warming_slots: target_ready_slots.max(1),
            namespace: "space",
            enabled: true,
            encryptable: false,
        };
        WarmPoolStore::upsert_manual_config(&mut tx, self.rel_id, &spec).await?;
        Ok(tx.commit().await?)
    }

    async fn clear_open(&self) -> TestResult<()> {
        self.clear_open_except(None).await
    }

    async fn clear_open_except(&self, keep: Option<Uuid>) -> TestResult<()> {
        for slot in self.store.open_slots(self.config_id).await? {
            if Some(slot.id) != keep {
                self.store.delete_open_slot(slot.id).await?;
            }
        }
        Ok(())
    }

    async fn age_slot(&self, slot_id: Uuid, age_secs: f64) -> TestResult<()> {
        sqlx::query(sql!(
            "UPDATE kubernetes_pool_slots
             SET created_at = NOW() - ($2 * INTERVAL '1 second')
             WHERE id = $1"
        ))
        .bind(slot_id)
        .bind(age_secs)
        .execute(&self.pool)
        .await?;
        Ok(())
    }
}

#[test]
fn not_ready_eviction_requires_affinity_flag_and_fails_open_for_fleet_scope_and_taints() {
    let (mut off_cfg, mut on_cfg) = (pool_pod_config(), pool_pod_config());
    off_cfg.node_services_ready_affinity = false;
    on_cfg.node_services_ready_affinity = true;

    let a_b_nr = [wnode("a", false, true, NR), wnode("b", false, true, NR)];
    let all_nr = cap(a_b_nr, &on_cfg);
    assert!(!all_nr.has_evictable_nodes(&on_cfg, true) && evict(&all_nr, "a", &on_cfg).is_none());
    assert!(!eff(&all_nr, &on_cfg));

    let bad_ok = [wnode("bad", false, true, NR), wnode("ok", false, true, OK)];
    let half_nr = cap(bad_ok, &on_cfg);
    assert!(half_nr.has_evictable_nodes(&on_cfg, true) && eff(&half_nr, &on_cfg));
    assert_eq!(evict(&half_nr, "bad", &on_cfg), Some(NotReady));
    assert_eq!(evict(&half_nr, "ok", &on_cfg), None);

    let fleet = node_store_from([
        wnode("cordoned", true, true, OK),
        wnode("kubelet-nr", false, false, OK),
        wnode("svc-nr", false, true, NR),
        wnode("ok-1", false, true, OK),
        wnode("ok-2", false, true, OK),
        wnode("ok-3", false, true, OK),
    ]);
    let empty_pods = pod_cache_from([]);
    let off_snap = NodeHealthSnapshot::capture(&fleet, &empty_pods.store, &off_cfg);
    let on_snap = NodeHealthSnapshot::capture(&fleet, &empty_pods.store, &on_cfg);
    assert_eq!(evict(&off_snap, "cordoned", &off_cfg), Some(Cordoned));
    assert_eq!(evict(&off_snap, "kubelet-nr", &off_cfg), None);
    assert_eq!(evict(&off_snap, "svc-nr", &off_cfg), None);
    assert_eq!(evict(&on_snap, "kubelet-nr", &on_cfg), Some(NotReady));
    assert_eq!(
        on_snap.eviction_reason("kubelet-nr", &on_cfg, false, None, None, false),
        None
    );
    assert_eq!(
        on_snap.eviction_reason("cordoned", &on_cfg, false, None, None, false),
        Some(Cordoned)
    );

    let nr_taint = "node.kubernetes.io/not-ready";
    let nr_nodes = [
        tainted(wnode("nr-a", false, false, OK), nr_taint),
        tainted(wnode("nr-b", false, false, OK), nr_taint),
        wnode("nr-ok", false, true, OK),
    ];
    assert_eq!(evict(&cap(nr_nodes, &on_cfg), "nr-a", &on_cfg), None);

    let cp = |n: &str, ready: bool| Node {
        metadata: ObjectMeta {
            name: Some(n.into()),
            ..Default::default()
        },
        ..wnode(n, false, ready, OK)
    };
    let cp_snap = cap([cp("bad", false), cp("c1", true), cp("c2", true)], &on_cfg);
    assert_eq!(evict(&cp_snap, "bad", &on_cfg), None);

    let env_a: EnvironmentReference = format!("sha256:{}", "a".repeat(64)).parse().unwrap();
    let env_b: EnvironmentReference = format!("sha256:{}", "b".repeat(64)).parse().unwrap();
    let scoped = |mut n: Node, grp: &str, env: &EnvironmentReference| {
        let l = n.metadata.labels.get_or_insert_with(BTreeMap::new);
        l.insert(SANDBOX_NODE_GROUP_LABEL.into(), grp.into());
        l.insert(
            environment_label_key(env),
            ENVIRONMENT_USABLE_LABEL_VALUE.into(),
        );
        n
    };
    let grp_nodes = [
        scoped(wnode("ga-1", false, true, NR), "group-a", &env_a),
        scoped(wnode("ga-2", false, true, NR), "group-a", &env_a),
        scoped(wnode("gb-1", false, true, OK), "group-b", &env_b),
        scoped(wnode("gb-2", false, true, OK), "group-b", &env_b),
    ];
    let grp_snap = cap(grp_nodes, &on_cfg);
    let pl_a = mk_ng_placement("group-a", TemplateName::parse("app-runtime").unwrap());
    assert!(
        grp_snap
            .eviction_reason("ga-1", &on_cfg, true, Some(&pl_a), None, false)
            .is_none()
            && grp_snap
                .eviction_reason("ga-1", &on_cfg, true, None, Some(&env_a), false)
                .is_none()
    );
    assert!(!eff_scoped(&grp_snap, &on_cfg, Some(&pl_a), None));
    assert!(!eff_scoped(&grp_snap, &on_cfg, None, Some(&env_a)));
    assert!(eff_scoped(&grp_snap, &on_cfg, None, Some(&env_b)) && eff(&grp_snap, &on_cfg));

    let t_a = scoped(wnode("w-a", false, true, NR), "group-a", &env_a);
    let t_b = tainted(
        scoped(wnode("w-b", false, true, OK), "group-a", &env_a),
        "maint",
    );
    let t_only = cap([t_a, t_b], &on_cfg);
    assert!(
        evict(&t_only, "w-a", &on_cfg).is_none()
            && t_only
                .eviction_reason("w-a", &on_cfg, true, Some(&pl_a), Some(&env_a), false)
                .is_none()
    );
    assert!(!eff(&t_only, &on_cfg) && !eff_scoped(&t_only, &on_cfg, Some(&pl_a), Some(&env_a)));

    let u_nodes = [
        wnode("w-a", false, true, NR),
        tainted(wnode("w-b", false, true, OK), "maint"),
        wnode("w-c", false, true, OK),
    ];
    let with_untainted = cap(u_nodes, &on_cfg);
    assert_eq!(evict(&with_untainted, "w-a", &on_cfg), Some(NotReady));
    assert!(eff(&with_untainted, &on_cfg));

    assert!(!eff(&NodeHealthSnapshot::empty(), &on_cfg));
    let reg = Node {
        status: None,
        ..wnode("reg", false, true, OK)
    };
    let r_snap = cap([reg.clone(), wnode("r1", false, true, OK)], &on_cfg);
    assert_eq!(evict(&r_snap, "reg", &on_cfg), Some(NotReady));
    let m_nodes = [
        reg,
        wnode("kd", false, false, OK),
        wnode("s1", false, true, NR),
        wnode("s2", false, true, NR),
        wnode("sok", false, true, OK),
    ];
    assert!(!eff(&cap(m_nodes, &on_cfg), &on_cfg));
}

#[tokio::test]
async fn evict_slots_on_unhealthy_nodes_preserves_flag_off_cordon_and_evicts_bad_workers_when_on()
-> TestResult {
    let db = pg_test_db().await?;
    let p = SeededPool::new(&db.pool, 0x62).await?;
    let (config_id, store) = (p.config_id, p.store.clone());
    let ready_deg = p.ready("space-sbx-ready-deg", "worker-deg").await?;
    let warm_deg = p.warming("space-sbx-warm-deg").await?;
    p.ready("space-sbx-ready-cord", "worker-cord").await?;
    let warm_cord = p.warming("space-sbx-warm-cord").await?;
    let ready_ok = p.ready("space-sbx-ready-ok", "worker-ok").await?;
    let warm_ok = p.warming("space-sbx-warm-ok").await?;

    let pod_cache = pod_cache_from([
        wpod(&warm_deg.pod_name, config_id, "worker-deg", false),
        wpod(&warm_cord.pod_name, config_id, "worker-cord", false),
        wpod(&warm_ok.pod_name, config_id, "worker-ok", false),
    ]);
    let node_store = node_store_from([
        wnode("worker-deg", false, true, NR),
        wnode("worker-cord", true, true, OK),
        wnode("worker-ok", false, true, OK),
        wnode("worker-ok-2", false, true, OK),
    ]);
    let (kube, deleted_pods, _) = mock_kube();
    let config = seeded_pool_config(&store, config_id).await;

    let mut off_cfg = pool_pod_config();
    off_cfg.node_services_ready_affinity = false;
    let off_snap = NodeHealthSnapshot::capture(&node_store, &pod_cache.store, &off_cfg);
    let mut on_cfg = pool_pod_config();
    on_cfg.node_services_ready_affinity = true;
    let on_snap = NodeHealthSnapshot::capture(&node_store, &pod_cache.store, &on_cfg);
    let off_rec = Reconciler {
        pod_cache,
        node_store: node_store.clone(),
        pod_config: off_cfg,
        ..reconcile_test_reconciler(kube, store.clone(), db.pool.clone())
    };
    let off_sum = off_rec
        .evict_slots_on_unhealthy_nodes(&config, NodeEvictionScope::unobserved(&off_snap))
        .await?;
    assert_eq!(off_sum.deleted_cordoned_slots, 1);
    assert_eq!(off_sum.deleted_unhealthy_node_slots, 0);
    let kept_off = BTreeSet::from([
        ready_deg.id,
        warm_deg.id,
        warm_cord.id,
        ready_ok.id,
        warm_ok.id,
    ]);
    assert_eq!(p.open_ids().await?, kept_off);

    let on_rec = Reconciler {
        pod_config: on_cfg,
        ..off_rec
    };
    let scope = NodeEvictionScope {
        node_health: &on_snap,
        allow_not_ready_eviction: true,
        placement: None,
        required_environment: None,
        egress_forward_rules: false,
        allow_unlabeled_retirement: false,
    };
    let on_sum = on_rec
        .evict_slots_on_unhealthy_nodes(&config, scope)
        .await?;
    assert_eq!(on_sum.deleted_cordoned_slots, 1);
    assert_eq!(on_sum.deleted_unhealthy_node_slots, 2);
    assert_eq!(
        p.open_ids().await?,
        BTreeSet::from([ready_ok.id, warm_ok.id])
    );
    assert_eq!(deleted_pods.lock().unwrap().len(), 4);
    Ok(())
}

#[tokio::test]
async fn reconcile_config_evicts_warming_slot_before_probing_and_blocks_late_unhealthy_promotion()
-> TestResult {
    let env_vars = [
        (
            "SPACE_INTERNAL_TOKEN",
            Some(std::ffi::OsStr::new("warm-pool-probe-test-token")),
        ),
        (
            "SPACE_INTERNAL_RPC_INSECURE_DEV",
            Some(std::ffi::OsStr::new("true")),
        ),
    ];
    if !pplx_space_test_env::enter_test_process(&env_vars) {
        return Ok(());
    }
    let db = pg_test_db().await?;
    let p = SeededPool::new(&db.pool, 0x84).await?;
    let (config_id, store) = (p.config_id, p.store.clone());
    let worker = TestWorkerApi::spawn_ready().await;
    let warming = p.warming("space-sbx-warming-services-nr").await?;
    let mut pod_config = pool_pod_config();
    pod_config.node_services_ready_affinity = true;
    let nodes = [
        wnode("worker-services-nr", false, true, NR),
        wnode("worker-ok-1", false, true, OK),
        wnode("worker-ok-2", false, true, OK),
    ];
    let node_store = node_store_from(nodes);
    let (kube, _, created_pods) = mock_kube();
    let w_pod = wpod(&warming.pod_name, config_id, "worker-services-nr", true);
    let pod_cache = pod_cache_from([w_pod]);
    let snapshot = NodeHealthSnapshot::capture(&node_store, &pod_cache.store, &pod_config);
    let ready_probe = SbxManagerWarmSlotReadyProbe {
        sandbox_proxy_port: worker.port(),
        probe_timeout: WARM_SLOT_STARTED_PROBE_TIMEOUT,
    };
    let reconciler = Reconciler {
        pod_cache,
        node_store,
        pod_config: pod_config.clone(),
        ready_probe,
        ..reconcile_test_reconciler(kube, store.clone(), db.pool.clone())
    };
    let mut config = seeded_pool_config(&store, config_id).await;
    config.target_ready_slots = 1;
    let summary = reconciler.reconcile_config(&config, &snapshot).await?;
    assert_eq!(summary.deleted_unhealthy_node_slots, 1);
    assert_eq!(summary.marked_ready_slots, 0);
    assert_eq!(summary.created_slots, 1);
    assert_eq!(worker.calls(SPACED_WAIT_READY), 0);
    assert!(has_services_affinity(&created_pods.lock().unwrap()[0]));

    let fo_nodes = [
        wnode("nr-1", false, true, NR),
        wnode("nr-2", false, true, NR),
    ];
    let fo_snap = cap(fo_nodes, &pod_config);
    p.set_target_ready(2).await?;
    let config = seeded_pool_config(&store, config_id).await;
    let second = reconciler.reconcile_config(&config, &fo_snap).await?;
    assert_eq!(second.created_slots, 1);
    assert!(!has_services_affinity(&created_pods.lock().unwrap()[1]));

    p.set_target_ready(3).await?;
    let late = p.warming("space-sbx-late-cordoned").await?;
    let mut off_cfg = pool_pod_config();
    off_cfg.node_services_ready_affinity = false;
    let cord_snap = cap([wnode("worker-cordoned", true, true, OK)], &off_cfg);
    let late_pod = wpod(&late.pod_name, config_id, "worker-cordoned", true);
    let late_rec = Reconciler {
        pod_cache: pod_cache_from([late_pod]),
        pod_config: off_cfg,
        ..reconciler
    };
    let late_sum = late_rec
        .observe_warming_slots(&config, NodeEvictionScope::unobserved(&cord_snap))
        .await?;
    assert_eq!(worker.calls(SPACED_WAIT_READY), 1);
    assert_eq!(late_sum.deleted_cordoned_slots, 1);
    assert_eq!(late_sum.marked_ready_slots, 0);
    Ok(())
}

#[tokio::test]
async fn reconcile_config_reads_post_annotation_eviction_scope_and_refreshes_environment_before_refill()
-> TestResult {
    const E1: &str = "sha256:1111111111111111111111111111111111111111111111111111111111111111";
    let db = pg_test_db().await?;
    let p = SeededPool::new(&db.pool, 0x85).await?;
    let p2 = SeededPool::new(&db.pool, 0x86).await?;
    let (config_id, rel_id, store) = (p.config_id, p.rel_id, p.store.clone());
    let ready_slot = p.ready("space-sbx-env-holder-nr", "worker-env-nr").await?;
    p2.ready("space-sbx-missing-obs", "worker-no-env-ok")
        .await?;
    let rel2 = p2.rel_id;

    let env_ref: EnvironmentReference = E1.parse()?;
    let mut worker_a = wnode("worker-env-nr", false, true, NR);
    let env_key = environment_label_key(&env_ref);
    let usable = ENVIRONMENT_USABLE_LABEL_VALUE;
    worker_a
        .metadata
        .labels
        .get_or_insert_default()
        .insert(env_key.clone(), usable.into());
    let mut pod_config = pool_pod_config();
    pod_config.node_services_ready_affinity = true;
    let node_store = node_store_from([worker_a, wnode("worker-no-env-ok", false, true, OK)]);
    let snapshot = NodeHealthSnapshot::capture(&node_store, &pod_cache_from([]).store, &pod_config);

    let created_pods: SharedVec<Pod> = Default::default();
    let crt_s = Arc::clone(&created_pods);
    let pool = db.pool.clone();
    let svc = tower::service_fn(move |req: Request<KubeBody>| {
        let (pool, crt_s) = (pool.clone(), Arc::clone(&crt_s));
        let meta = serde_json::json!({"environment": E1});
        async move {
            match (req.method().clone(), req.uri().path()) {
                (Method::GET, "/api/v1/nodes") => {
                    let _ = fill_execution_metadata(&pool, rel_id, &meta).await;
                    kubernetes_json_response(StatusCode::OK, &empty_node_list())
                }
                (Method::DELETE, "/api/v1/namespaces/space/pods/space-sbx-missing-obs") => {
                    fill_execution_metadata(&pool, rel2, &meta).await?;
                    kubernetes_json_response(StatusCode::OK, &Pod::default())
                }
                (Method::POST, "/api/v1/namespaces/space/pods") => {
                    record_created_pod(req, &crt_s).await
                }
                (m, p) => Err(format!("unexpected K8s call: {m} {p}").into()),
            }
        }
    });
    let kube = ClientBuilder::new(svc, "space").build();
    let direct = DirectSubstrate::new(db.pool.clone())
        .with_environment_placement_gate(EnvironmentPlacementGate::On);
    let r_pod = wpod(&ready_slot.pod_name, config_id, "worker-env-nr", true);
    let reconciler = Reconciler {
        pod_cache: pod_cache_from([r_pod]),
        substrate: Arc::new(Substrate::from_direct(direct)),
        node_store,
        pod_config,
        ..reconcile_test_reconciler(kube, store.clone(), db.pool.clone())
    };
    let mut config = seeded_pool_config(&store, config_id).await;
    config.target_ready_slots = 2;

    let summary = reconciler.reconcile_config(&config, &snapshot).await?;
    assert_eq!(
        (summary.deleted_unhealthy_node_slots, summary.created_slots),
        (0, 1)
    );
    let open = p.open_ids().await?;
    assert!(open.contains(&ready_slot.id) && open.len() == 2);

    let mut cfg2 = seeded_pool_config(&store, p2.config_id).await;
    cfg2.target_ready_slots = 1;
    let sum2 = reconciler.reconcile_config(&cfg2, &snapshot).await?;
    assert_eq!((sum2.deleted_missing_pods, sum2.created_slots), (1, 1));
    for pod in created_pods.lock().unwrap().iter() {
        assert!(!has_services_affinity(pod) && has_required_expr(pod, &env_key, "In", usable));
    }
    Ok(())
}

fn mk_ng_placement(grp: &str, name: TemplateName) -> NodeGroupPlacement {
    let tmpl = TemplateCompatSpec {
        name,
        org_id: None,
        visibility: TemplateVisibility::Generic,
    };
    let ng = NodeGroup {
        id: NodeGroupId::new(),
        name: NodeGroupName::parse(grp).unwrap(),
        policy: NodeGroupPolicy::Generic { is_default: true },
        template_allowlist: BTreeSet::new(),
    };
    NodeGroupPlacement::for_caller(None, &tmpl, &[ng]).unwrap()
}

/// A worker that publishes the egress forward-rules label.
fn forward_rules_labeled(mut node: Node) -> Node {
    node.metadata.labels.get_or_insert_default().insert(
        pplx_space_sandbox_pod::EGRESS_FORWARD_RULES_NODE_LABEL.into(),
        pplx_space_sandbox_pod::EGRESS_FORWARD_RULES_NODE_LABEL_VALUE.into(),
    );
    node
}

/// A config whose template policy has egress forward rules budgets only the
/// workers that publish the label, and an unbound warming pod that requires
/// the label is charged to those workers. Without forward rules every worker
/// counts as before.
#[test]
fn the_forward_rules_slot_budget_counts_only_labeled_workers() {
    let mut cfg = pool_pod_config();
    cfg.node_services_ready_affinity = true;
    let nodes = || {
        [
            forward_rules_labeled(wnode_slots("w-labeled", false, true, OK, Some("2"))),
            wnode_slots("w-plain", false, true, OK, Some("5")),
        ]
    };
    let snap = cap(nodes(), &cfg);
    assert_eq!(
        snap.reserve_slot_budget(0, &cfg, None, None, true),
        (0, Some(2))
    );
    assert_eq!(
        snap.reserve_slot_budget(0, &cfg, None, None, false),
        (0, Some(7))
    );
    assert_eq!(
        snap.reserve_slot_budget(3, &cfg, None, None, true),
        (2, Some(2))
    );
    assert_eq!(
        snap.reserve_slot_budget(1, &cfg, None, None, true),
        (0, Some(0))
    );
    assert_eq!(
        snap.reserve_slot_budget(0, &cfg, None, None, false),
        (0, Some(5))
    );

    // The freest worker is the unlabeled one, so only the pod's requirement
    // puts its charge on the labeled worker.
    for requires_egress_forward_rules in [true, false] {
        let snap = cap(nodes(), &cfg);
        snap.charge_unbound_warming_pods(
            &[UnboundWarmingSlot {
                pod_name: "unbound-forward-rules".into(),
                requested_slots: 1,
                required_environment: None,
                requires_node_services_ready: true,
                unscoped: false,
                requires_egress_forward_rules,
            }],
            None,
        );
        assert_eq!(
            snap.reserve_slot_budget(0, &cfg, None, None, true),
            (0, Some(if requires_egress_forward_rules { 1 } else { 2 })),
            "requires {requires_egress_forward_rules}"
        );
        assert_eq!(
            snap.reserve_slot_budget(0, &cfg, None, None, false),
            (0, Some(6)),
            "requires {requires_egress_forward_rules}"
        );
    }
}

/// With the SSD headroom affinity on, a labeled worker that is SSD
/// placement-blocked leaves a forward-rules config's scope, so its budget is
/// empty; with the affinity off the same worker counts.
#[test]
fn the_forward_rules_slot_budget_skips_a_placement_blocked_worker_under_the_ssd_affinity() {
    let blocked = || {
        let mut node = forward_rules_labeled(wnode_slots("w-labeled", false, true, OK, Some("2")));
        node.metadata.labels.get_or_insert_default().insert(
            pplx_space_sandbox_pod::SSD_PLACEMENT_BLOCKED_LABEL.into(),
            pplx_space_sandbox_pod::SSD_PLACEMENT_BLOCKED_VALUE.into(),
        );
        [node, wnode_slots("w-plain", false, true, OK, Some("5"))]
    };
    for ssd_affinity in [true, false] {
        let mut cfg = pool_pod_config();
        cfg.ssd_headroom_tier_affinity = ssd_affinity;
        let snap = cap(blocked(), &cfg);
        assert_eq!(
            snap.reserve_slot_budget(1, &cfg, None, None, true),
            if ssd_affinity {
                (0, Some(0))
            } else {
                (1, Some(2))
            },
            "ssd affinity {ssd_affinity}"
        );
    }
}

/// The node-services-ready share a forward-rules config trusts is the share
/// among labeled workers: a fleet that trusts the signal still fails open for
/// a config whose labeled workers are mostly not ready.
#[test]
fn the_forward_rules_services_signal_counts_only_labeled_workers() {
    let mut cfg = pool_pod_config();
    cfg.node_services_ready_affinity = true;
    let snap = cap(
        [
            forward_rules_labeled(wnode_slots("w-labeled", false, true, NR, Some("2"))),
            wnode_slots("w-plain-1", false, true, OK, Some("2")),
            wnode_slots("w-plain-2", false, true, OK, Some("2")),
            wnode_slots("w-plain-3", false, true, OK, Some("2")),
        ],
        &cfg,
    );
    assert!(
        snap.effective_pool_pod_config(&cfg, None, None, false)
            .node_services_ready_affinity
    );
    assert!(
        !snap
            .effective_pool_pod_config(&cfg, None, None, true)
            .node_services_ready_affinity
    );
}

#[test]
fn node_health_snapshot_subtracts_per_node_network_slot_headroom() {
    // Full Kubernetes Quantity syntax coverage lives in `pplx-space-substrate-kubernetes`
    // (`sandbox_pod_view::tests`).
    let mut cfg = pool_pod_config();
    cfg.node_services_ready_affinity = true;
    let cfg_id = Uuid::now_v7();
    let wn = |name: &str, ok: Option<&str>, s: &str| wnode_slots(name, false, true, ok, Some(s));
    let to_qmap = |kv: &[(&str, &str)]| {
        kv.iter()
            .map(|(k, v)| ((*k).into(), Quantity((*v).into())))
            .collect()
    };
    let node_res = |name: &str, alloc: &[(&str, &str)], cap_m: &[(&str, &str)]| {
        let mut n = wnode(name, false, true, OK);
        let st = n.status.get_or_insert_default();
        (st.allocatable, st.capacity) = (Some(to_qmap(alloc)), Some(to_qmap(cap_m)));
        n
    };
    let (cpu, s4, s0) = (
        [("cpu", "4")],
        [(SANDBOX_NETWORK_SLOTS_RESOURCE, "4")],
        [(SANDBOX_NETWORK_SLOTS_RESOURCE, "0")],
    );
    let no_res = cap([node_res("w-no-res", &cpu, &cpu)], &cfg);
    assert_eq!(
        no_res.reserve_slot_budget(5, &cfg, None, None, false),
        (5, None)
    );
    let omit = cap([node_res("w-omit", &cpu, &s4)], &cfg);
    let mut no_alloc_n = node_res("w-no-alloc", &cpu, &s4);
    no_alloc_n.status.as_mut().unwrap().allocatable = None;
    let no_alloc = cap([no_alloc_n], &cfg);
    let z_alloc = cap([node_res("w-zero", &s0, &s4)], &cfg);
    let mixed_ns = [
        wn("w-0", OK, "0"),
        wn("w-f", OK, "500m"),
        wn("w-b", OK, "x"),
        wn("w-k", OK, "1k"),
    ];
    let mixed = cap(mixed_ns, &cfg);
    let av = |s: &NodeHealthSnapshot, pl| s.available_network_slots(&cfg, pl, None);
    let got = (
        av(&omit, None),
        av(&no_alloc, None),
        av(&z_alloc, None),
        av(&mixed, None),
    );
    assert_eq!(got, (Some(0), Some(4), Some(0), Some(1_000)));

    let with_grp = |mut n: Node, g: &str| {
        let lbls = n.metadata.labels.get_or_insert_default();
        lbls.insert(SANDBOX_NODE_GROUP_LABEL.into(), g.into());
        n
    };
    let mut multi_pod = wpod_state("run-multi", cfg_id, Some("w-grp-b"), "Running");
    let reqs = k8s_openapi::api::core::v1::ResourceRequirements {
        requests: Some(to_qmap(&[(SANDBOX_NETWORK_SLOTS_RESOURCE, "2")])),
        ..Default::default()
    };
    let ctr = k8s_openapi::api::core::v1::Container {
        name: "sandbox".into(),
        resources: Some(reqs),
        ..Default::default()
    };
    multi_pod.spec.get_or_insert_default().containers.push(ctr);
    let mut term_pod = wpod_state("term-1", cfg_id, Some("w-grp-b"), "Running");
    let epoch = k8s_openapi::jiff::Timestamp::UNIX_EPOCH;
    term_pod.metadata.deletion_timestamp =
        Some(k8s_openapi::apimachinery::pkg::apis::meta::v1::Time(epoch));
    let pods = pod_cache_from([
        wpod_state("run-1", cfg_id, Some("w-grp-a"), "Running"),
        wpod_state("pend-sched", cfg_id, Some("w-grp-a"), "Pending"),
        wpod_state("done-1", cfg_id, Some("w-grp-a"), "Succeeded"),
        wpod_state("fail-1", cfg_id, Some("w-grp-a"), "Failed"),
        multi_pod,
        term_pod,
        wpod_state("pend-unbound", cfg_id, None, "Pending"),
    ]);
    let ga = with_grp(wn("w-grp-a", OK, "3"), "grp-a");
    let gb = with_grp(wn("w-grp-b", OK, "5"), "grp-b");
    let nodes_ab = node_store_from([ga, gb, wn("w-deg", NR, "10")]);
    let snap = NodeHealthSnapshot::capture(&nodes_ab, &pods.store, &cfg);
    let pl_a = mk_ng_placement("grp-a", TemplateName::parse("app-runtime").unwrap());
    let ubs = |name: &str, unscoped| UnboundWarmingSlot {
        pod_name: name.into(),
        requested_slots: 1,
        required_environment: None,
        requires_node_services_ready: true,
        unscoped,
        requires_egress_forward_rules: false,
    };
    let u0 = [
        ubs("pend-unbound", false),
        ubs("pend-unbound", false),
        ubs("run-1", false),
    ];
    snap.charge_unbound_warming_pods(&u0, None);
    assert_eq!(
        (av(&snap, None), av(&snap, Some(&pl_a))),
        (Some(2), Some(1))
    );
    let snap2 = NodeHealthSnapshot::capture(&nodes_ab, &pods.store, &cfg);
    snap2.charge_unbound_warming_pods(&u0, None);
    snap2.charge_unbound_warming_pods(&[ubs("pend-grp-a", false)], Some(&pl_a));
    assert_eq!(av(&snap2, Some(&pl_a)), Some(0));
    assert_eq!(
        snap2.reserve_slot_budget(3, &cfg, None, None, false),
        (1, Some(1))
    );
    assert_eq!(
        snap2.reserve_slot_budget(1, &cfg, None, None, false),
        (0, Some(0))
    );

    // Replay sorts narrowest-scope unbound bookings (`{w-grp-a}`) ahead of broader ones (`{w-grp-a, w-grp-b}`).
    let ord_ns = node_store_from([
        with_grp(wn("w-grp-a", OK, "1"), "grp-a"),
        with_grp(wn("w-grp-b", OK, "1"), "grp-b"),
    ]);
    let ord_pc = pod_cache_from([
        wpod_state("ub-broad", cfg_id, None, "Pending"),
        wpod_state("ub-narrow", cfg_id, None, "Pending"),
    ]);
    let ord = NodeHealthSnapshot::capture(&ord_ns, &ord_pc.store, &cfg);
    ord.charge_unbound_warming_pods(&[ubs("ub-broad", false)], None);
    ord.charge_unbound_warming_pods(&[ubs("ub-narrow", false)], Some(&pl_a));
    assert_eq!(
        ord.reserve_slot_budget(1, &cfg, None, None, false),
        (0, Some(0))
    );

    // > 50% `node-services-ready=false` fails open; unscoped unbound slots reserve 1 slot per worker.
    let fo_nodes = || {
        [
            wn("fo-1", NR, "2"),
            wn("fo-2", NR, "3"),
            wn("fo-ok", OK, "1"),
        ]
    };
    assert_eq!(av(&cap(fo_nodes(), &cfg), None), Some(6));
    let fo = cap(fo_nodes(), &cfg);
    fo.charge_unbound_warming_pods(&[ubs("unscoped-1", true)], None);
    assert_eq!(av(&fo, None), Some(3));
}

#[tokio::test]
async fn reconcile_once_rotates_configs_and_caps_creates_to_per_node_headroom() -> TestResult {
    let db = pg_test_db().await?;
    let pool_a = SeededPool::new(&db.pool, 0x91).await?;
    let pool_b = SeededPool::new(&db.pool, 0x92).await?;
    let (store, cfg_a, cfg_b) = (pool_a.store.clone(), pool_a.config_id, pool_b.config_id);
    pool_a.set_target_ready(2).await?;
    let resident_slot = pool_a.warming("alpha-resident").await?.id;

    let (kube, _, _) = mock_kube();
    let node_store = node_store_from([wnode_slots("w-tight", false, true, OK, Some("2"))]);
    let res_pod = wpod_state("alpha-resident", cfg_a, Some("w-tight"), "Pending");
    let pod_cache = pod_cache_from([res_pod]);
    let base_rec = |pc, mc| Reconciler {
        node_store: node_store.clone(),
        pod_cache: pc,
        max_concurrent_configs: mc,
        ..reconcile_test_reconciler(kube.clone(), store.clone(), db.pool.clone())
    };
    let cold_once = base_rec(cold_pod_cache(&pod_cache), 8)
        .reconcile_once()
        .await?;
    assert!(cold_once.created_slots == 0 && cold_once.completed_required_operations());
    let reconciler = base_rec(pod_cache, 1);
    for (exp_c, exp_w, clr_p) in [(1, (2, 0), 1), (1, (1, 1), 0), (0, (1, 1), 2)] {
        assert_eq!(reconciler.reconcile_once().await?.created_slots, exp_c);
        let wa = store.slot_counts(cfg_a).await?.warming;
        let wb = store.slot_counts(cfg_b).await?.warming;
        assert_eq!((wa, wb), exp_w);
        match clr_p {
            1 => pool_a.clear_open_except(Some(resident_slot)).await?,
            2 => pool_b.clear_open_except(Some(resident_slot)).await?,
            _ => {}
        }
    }

    // An unobserved warming pod created before `e1` is published still reserves non-`e1` headroom.
    let e1 = "sha256:1111111111111111111111111111111111111111111111111111111111111111";
    pool_a.clear_open().await?;
    pool_b.clear_open().await?;
    pool_a.set_target_ready(1).await?;
    let _ = pool_a.warming("alpha-pre-env").await?;
    let e1_meta = serde_json::json!({"environment": e1});
    fill_execution_metadata(&db.pool, pool_a.rel_id, &e1_meta).await?;
    let mut w_e1 = wnode_slots("w-e1", false, true, OK, Some("0"));
    let lbls = w_e1.metadata.labels.get_or_insert_default();
    lbls.insert(
        environment_label_key(&e1.parse()?),
        ENVIRONMENT_USABLE_LABEL_VALUE.into(),
    );
    let gate = DirectSubstrate::new(db.pool.clone())
        .with_environment_placement_gate(EnvironmentPlacementGate::On);
    let env_rec = Reconciler {
        node_store: node_store_from([w_e1, wnode_slots("w-plain", false, true, OK, Some("1"))]),
        pod_cache: pod_cache_from([]),
        substrate: Arc::new(Substrate::from_direct(gate)),
        ..reconciler
    };
    assert_eq!(env_rec.reconcile_once().await?.created_slots, 0);
    assert_eq!(store.slot_counts(cfg_b).await?.warming, 0);
    Ok(())
}

#[tokio::test]
async fn reconcile_once_isolates_failed_config_and_conflict_so_healthy_peer_refills() -> TestResult
{
    let db = pg_test_db().await?;
    let pool_a = SeededPool::new(&db.pool, 0x95).await?;
    let pool_b = SeededPool::new(&db.pool, 0x96).await?;
    let (store, cfg_a, cfg_b) = (pool_a.store.clone(), pool_a.config_id, pool_b.config_id);
    pool_b.set_target_ready(2).await?;
    let a_warming = pool_a.warming("alpha-unsched").await?;
    pool_a.age_slot(a_warming.id, 35.0).await?;

    let faults = Arc::new(MockKubeFaults {
        conflict_delete_once: AtomicBool::new(true),
        ..Default::default()
    });
    let (kube, _, _) = mock_kube_faults(Some(Arc::clone(&faults)));
    let node_store = node_store_from([wnode_slots("w-shared", false, true, OK, Some("2"))]);
    let rec = Reconciler {
        node_store: node_store.clone(),
        pod_cache: pod_cache_from([wpod_unsched("alpha-unsched", cfg_a)]),
        unscheduled_warming_slot_timeout: Some(Duration::from_secs(30)),
        ..reconcile_test_reconciler(kube, store.clone(), db.pool.clone())
    };
    let check_warming = || async {
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>((
            store.slot_counts(cfg_a).await?.warming,
            store.slot_counts(cfg_b).await?.warming,
        ))
    };

    // 1. `409 Conflict` on `cfg_a` keeps its 1 warming slot charged without blocking `cfg_b`.
    let c_pass = rec.reconcile_once().await?;
    assert_eq!(
        (c_pass.created_slots, c_pass.deferred_refill_configs),
        (1, 0)
    );
    assert_eq!(check_warming().await?, (1, 1));
    pool_b.clear_open().await?;

    // 2. A panic/error in `cfg_a` skips only `cfg_a`, charges its 1 warming slot, and lets `cfg_b` refill 1.
    faults.panic_delete_once.store(true, Ordering::SeqCst);
    let p_pass = rec.reconcile_once().await?;
    assert_eq!(rec.take_pass_report().failed_configs, 1);
    assert_eq!(
        (p_pass.created_slots, p_pass.deferred_refill_configs),
        (1, 0)
    );
    assert_eq!(check_warming().await?, (1, 1));
    pool_b.clear_open().await?;

    // 3. Only when fallback `slot_counts` also fails (DB outage) does `finalize_pass_creates` block refills.
    let (obs_a, obs_b) = (
        seeded_pool_config(&store, cfg_a).await,
        seeded_pool_config(&store, cfg_b).await,
    );
    sqlx::query(sql!("ALTER TABLE kubernetes_pool_slots DROP COLUMN state"))
        .execute(&db.pool)
        .await?;
    let db_nh = NodeHealthSnapshot::capture(&node_store, &rec.pod_cache.store, &rec.pod_config);
    let def_b = slot_lifecycle::DeferredConfigRefill {
        counts_before_create: PoolSlotCounts::default(),
        desired_creates: 1,
        retire: Vec::new(),
        placement: None,
        environment_read_warned: false,
        override_now: None,
    };
    let mk_res = |rotated_order, config, result, deferred| telemetry::ConfigReconcileResult {
        rotated_order,
        config,
        result,
        deferred,
    };
    let mut results = [
        mk_res(
            0,
            obs_a,
            Err(WarmPoolError::WorkerPanicked("slot-counts".into())),
            None,
        ),
        mk_res(1, obs_b, Ok(ReconcileSummary::default()), Some(def_b)),
    ];
    let deferred = rec.finalize_pass_creates(&mut results, &db_nh).await?;
    assert!(db_nh.is_budget_incomplete() && deferred == 1);
    Ok(())
}

#[tokio::test]
async fn reconcile_once_runs_admitted_creates_concurrently_and_aborts_on_shutdown() -> TestResult {
    let db = pg_test_db().await?;
    let pool_a = SeededPool::new(&db.pool, 0x97).await?;
    let pool_b = SeededPool::new(&db.pool, 0x98).await?;
    let (store, cfg_a, cfg_b) = (pool_a.store.clone(), pool_a.config_id, pool_b.config_id);
    pool_a.set_target_ready(2).await?;
    let resident_slot = pool_a.warming("alpha-resident").await?.id;
    let res_pod = wpod_state("alpha-resident", cfg_a, Some("w-wide"), "Pending");

    let sync = Arc::new((
        std::sync::atomic::AtomicU8::new(0),
        tokio::sync::Barrier::new(2),
        AtomicBool::new(false),
        tokio::sync::Notify::new(),
    ));
    let m_sync = Arc::clone(&sync);
    let svc = tower::service_fn(move |req: Request<KubeBody>| {
        let sync = Arc::clone(&m_sync);
        async move {
            match (req.method().clone(), req.uri().path()) {
                (Method::GET, "/api/v1/nodes") => {
                    kubernetes_json_response(StatusCode::OK, &empty_node_list())
                }
                (Method::POST, "/api/v1/namespaces/space/pods") => {
                    let pod: Pod = req_json(req).await?;
                    let labels = pod.metadata.labels.as_ref();
                    let is_a = labels.and_then(|l| l.get(SANDBOX_POOL_CONFIG_ID_KEY))
                        == Some(&cfg_a.to_string());
                    match (sync.0.load(Ordering::SeqCst), is_a) {
                        (1, _) if sync.1.wait().await.is_leader() => {
                            sync.2.store(true, Ordering::SeqCst);
                        }
                        (2, true) => panic!("simulated deferred refill panic"),
                        (3, true) => {
                            sync.3.notify_one();
                            return std::future::pending().await;
                        }
                        _ => {}
                    }
                    kubernetes_json_response(StatusCode::CREATED, &pod)
                }
                (m, p) => Err(format!("unexpected K8s call: {m} {p}").into()),
            }
        }
    });
    let mux_kube = ClientBuilder::new(svc, "space").build();
    let wide_ns = node_store_from([wnode_slots("w-wide", false, true, OK, Some("3"))]);
    let wide_rec = Reconciler {
        node_store: wide_ns.clone(),
        pod_cache: pod_cache_from([res_pod.clone()]),
        max_concurrent_configs: 2,
        ..reconcile_test_reconciler(mux_kube.clone(), store.clone(), db.pool.clone())
    };
    let clear_created = || async {
        pool_a.clear_open_except(Some(resident_slot)).await?;
        pool_b.clear_open().await
    };

    sync.0.store(1, Ordering::SeqCst);
    let conc = tokio::time::timeout(Duration::from_secs(5), wide_rec.reconcile_once()).await??;
    assert!(conc.created_slots == 2 && sync.2.load(Ordering::SeqCst));
    clear_created().await?;

    sync.0.store(2, Ordering::SeqCst);
    assert_eq!(wide_rec.reconcile_once().await?.created_slots, 1);
    assert_eq!(wide_rec.take_pass_report().failed_configs, 1);
    clear_created().await?;

    sync.0.store(3, Ordering::SeqCst);
    let shut_tok = CancellationToken::new();
    let shut_rec = Reconciler {
        create_permits: Arc::new(Semaphore::new(1)),
        shutdown_grace: Some(Duration::from_millis(25)),
        shutdown_token: shut_tok.clone(),
        ..wide_rec
    };
    let shut_fut = shut_rec.reconcile_once();
    tokio::pin!(shut_fut);
    tokio::select! {
        res = &mut shut_fut => panic!("pass finished before cfg_a POST started: {res:?}"),
        () = sync.3.notified() => shut_tok.cancel(),
    }
    assert!(shut_fut.await.unwrap_err().is_shutdown());
    assert_eq!(store.slot_counts(cfg_a).await?.warming, 1);
    assert_eq!(store.slot_counts(cfg_b).await?.warming, 0);
    Ok(())
}

#[test]
fn unscheduled_warming_timeout_parses_bounds_and_distinguishes_pending_pods() {
    let parse = |val: Option<&str>| {
        let mut env = pplx_space_test_env::TestEnv::default();
        if let Some(v) = val {
            env.set(UNSCHEDULED_WARMING_TIMEOUT_ENV, v);
        }
        unscheduled_warming_slot_timeout_from(&EnvConfig(&env))
    };
    for v in [None, Some("0"), Some("bad")] {
        assert_eq!(parse(v), None);
    }
    for (v, s) in [("3", 10), ("45", 45), ("9999", 600)] {
        assert_eq!(parse(Some(v)), Some(Duration::from_secs(s)));
    }
    let cfg_id = Uuid::now_v7();
    let (wt, ut) = (Duration::from_secs(600), Duration::from_secs(30));
    let unsched = SandboxPodView::from(wpod_unsched("p-unsched", cfg_id));
    let queued = SandboxPodView::from(wpod_state("p-queued", cfg_id, None, "Pending"));
    let sched = SandboxPodView::from(wpod_state("p-sched", cfg_id, Some("w-1"), "Pending"));
    let run = SandboxPodView::from(wpod_state("p-run", cfg_id, None, "Running"));
    assert!(pod_is_scheduler_unschedulable(&unsched) && !pod_is_scheduler_unschedulable(&queued));
    assert_eq!(effective_warming_slot_timeout(&unsched, wt, None), wt);
    let eff_t = |p| effective_warming_slot_timeout(p, wt, Some(ut));
    let effs = (eff_t(&unsched), eff_t(&queued), eff_t(&sched), eff_t(&run));
    assert_eq!(effs, (ut, wt, wt, wt));

    let slot_35s = pool_slot_created_at(OffsetDateTime::now_utc() - TimeDuration::seconds(35));
    let slot_5s = pool_slot_created_at(OffsetDateTime::now_utc() - TimeDuration::seconds(5));
    let (p5, p35) = (
        SandboxPodView::from(wpod_unsched_aged("p-ts", cfg_id, 5, None)),
        SandboxPodView::from(wpod_unsched_aged("p-ts", cfg_id, 35, None)),
    );
    let ut_out = slot_lifecycle::unscheduled_pod_timed_out;
    assert!(ut_out(&p35, &slot_35s, ut) && !ut_out(&p5, &slot_35s, ut));
    assert!(!ut_out(&p35, &slot_5s, ut));
    assert!(!should_delete_unready_warming_pod(
        &sched,
        &slot_35s,
        eff_t(&sched)
    ));
}

fn wpod_unsched_aged(name: &str, cfg_id: Uuid, age_s: i64, rv: Option<&str>) -> Pod {
    let mut pod = wpod_unsched(name, cfg_id);
    let ts =
        k8s_openapi::jiff::Timestamp::now() - k8s_openapi::jiff::SignedDuration::from_secs(age_s);
    pod.metadata.creation_timestamp =
        Some(k8s_openapi::apimachinery::pkg::apis::meta::v1::Time(ts));
    pod.metadata.resource_version = rv.map(Into::into);
    pod
}

#[tokio::test]
async fn reconcile_config_reaps_unschedulable_slots_recovers_fail_open_and_backs_off_churn()
-> TestResult {
    let db = pg_test_db().await?;
    let p = SeededPool::new(&db.pool, 0x93).await?;
    let (config_id, store) = (p.config_id, p.store.clone());
    let unsched_slot = p.warming("space-sbx-stuck-unsched").await?;
    p.age_slot(unsched_slot.id, 35.0).await?;
    let pname = unsched_slot.pod_name.clone();

    let mut pod_config = pool_pod_config();
    pod_config.node_services_ready_affinity = true;
    let nr_w = |n| wnode_slots(n, false, true, NR, Some("4"));
    let node_store = node_store_from([nr_w("w-nr-1"), nr_w("w-nr-2")]);
    let faults = Arc::new(MockKubeFaults {
        conflict_delete_once: AtomicBool::new(true),
        ..Default::default()
    });
    let (kube, deleted, created) = mock_kube_faults(Some(Arc::clone(&faults)));
    let aged = |s| wpod_unsched_aged(&pname, config_id, s, Some("rv-unsched-7"));
    let mut rec = Reconciler {
        pod_cache: pod_cache_from([aged(5)]),
        node_store,
        pod_config,
        unscheduled_warming_slot_timeout: Some(Duration::from_secs(30)),
        warming_slot_timeout: Duration::from_secs(90),
        ..reconcile_test_reconciler(kube, store.clone(), db.pool.clone())
    };
    let mut config = seeded_pool_config(&store, config_id).await;
    let t0 = Instant::now();
    let add_s = |base: Instant, s| base + Duration::from_secs(s);
    let run_at = async |r: &Reconciler, c: &PoolConfig, at: Instant| {
        let snap = NodeHealthSnapshot::capture(&r.node_store, &r.pod_cache.store, &r.pod_config);
        r.reconcile_config_at(c, &snap, at).await
    };

    // A young (`5s`) `Unschedulable` pod on an old (`35s`) row sends zero DELETEs; once the pod is
    // `35s` old, `409 Conflict` keeps the row `warming` with `completed_required_operations()`.
    let y_sum = run_at(&rec, &config, t0).await?;
    assert!(y_sum.completed_required_operations() && deleted.lock().unwrap().is_empty());
    assert_eq!(
        store.open_slots(config_id).await?[0].state,
        PoolSlotState::Warming
    );
    rec.pod_cache = pod_cache_from([aged(35)]);
    let c_snap =
        NodeHealthSnapshot::capture(&rec.node_store, &rec.pod_cache.store, &rec.pod_config);
    let c_sum = rec.reconcile_config_at(&config, &c_snap, t0).await?;
    assert!(
        !c_snap.is_budget_incomplete()
            && c_sum.completed_required_operations()
            && (c_sum.deleted_unready_pods, c_sum.created_slots) == (0, 0)
    );
    assert_eq!(
        store.open_slots(config_id).await?[0].state,
        PoolSlotState::Warming
    );

    // 1st reap skips refill in that exact pass, then immediately refills on the next `+5s` pass.
    let reap1 = run_at(&rec, &config, add_s(t0, 5)).await?;
    assert_eq!((reap1.deleted_unready_pods, reap1.created_slots), (1, 0));
    assert_eq!(
        deleted.lock().unwrap().as_slice(),
        [pname.as_str(), pname.as_str()]
    );
    rec.pod_cache = pod_cache_from([]);
    assert_eq!(run_at(&rec, &config, add_s(t0, 10)).await?.created_slots, 1);
    assert!(!has_services_affinity(&created.lock().unwrap()[0]));

    // Persistent `Unschedulable` churn steps cooldown through `30s -> 60s -> 90s` (capped at `90s`).
    let mut cursor = add_s(t0, 10);
    for cd in [30_u64, 60, 90] {
        let open = store.open_slots(config_id).await?;
        assert_eq!(open.len(), 1);
        p.age_slot(open[0].id, 35.0).await?;
        rec.pod_cache = pod_cache_from([wpod_unsched(&open[0].pod_name, config_id)]);
        cursor = add_s(cursor, 35);
        let reap = run_at(&rec, &config, cursor).await?;
        assert_eq!((reap.deleted_unready_pods, reap.created_slots), (1, 0));
        rec.pod_cache = pod_cache_from([]);
        let pre = run_at(&rec, &config, add_s(cursor, cd - 1)).await?;
        cursor = add_s(cursor, cd);
        let post = run_at(&rec, &config, cursor).await?;
        assert_eq!((pre.created_slots, post.created_slots), (0, 1));
    }

    // A pre-existing bound pod (`sk`) keeps cooldown armed (even across incomplete observations)
    // until a newly bound pod (`nb`) shows scheduling progress.
    let su = store.open_slots(config_id).await?[0].clone();
    p.age_slot(su.id, 35.0).await?;
    let sk = p.warming("space-sbx-already-bound").await?;
    let sk_pod = wpod_state(&sk.pod_name, config_id, Some("w-nr-1"), "Pending");
    rec.pod_cache = pod_cache_from([sk_pod.clone(), wpod_unsched(&su.pod_name, config_id)]);
    (config.target_ready_slots, config.max_warming_slots) = (3, 3);
    cursor = add_s(cursor, 35);
    let mixed = run_at(&rec, &config, cursor).await?;
    assert_eq!((mixed.deleted_unready_pods, mixed.created_slots), (1, 0));

    rec.pod_cache = cold_pod_cache(&rec.pod_cache);
    let c2 = run_at(&rec, &config, add_s(cursor, 2)).await?;
    rec.pod_cache = pod_cache_from([sk_pod.clone()]);
    let c5 = run_at(&rec, &config, add_s(cursor, 5)).await?;
    let nb = p.warming("space-sbx-newly-bound").await?;
    let nb_pod = wpod_state(&nb.pod_name, config_id, Some("w-nr-2"), "Pending");
    rec.pod_cache = pod_cache_from([sk_pod, nb_pod]);
    let c10 = run_at(&rec, &config, add_s(cursor, 10)).await?;
    assert_eq!(
        (c2.created_slots, c5.created_slots, c10.created_slots),
        (0, 0, 1)
    );

    // Reaching `ready >= target_ready_slots` on a clean pass clears active cooldown; then an
    // ambiguous `500` POST on an active backoff entry records `created_since_last_reap` so
    // reaping its retained row via `404 NotFound` DELETE steps into `30s` cooldown.
    p.clear_open().await?;
    (config.target_ready_slots, config.max_warming_slots) = (1, 1);
    let one_reap = slot_lifecycle::ObserveWarmingOutcome {
        reaped_unscheduled_slots: 1,
        ..Default::default()
    };
    rec.record_unscheduled_reaps(&config, &one_reap, true, add_s(cursor, 15));
    rec.note_warming_slots_created(config_id);
    rec.record_unscheduled_reaps(&config, &one_reap, true, add_s(cursor, 20));
    let rslot = p.ready("space-sbx-ready-reset", "w-nr-1").await?;
    rec.pod_cache = pod_cache_from([wpod(&rslot.pod_name, config_id, "w-nr-1", true)]);
    let _ = run_at(&rec, &config, add_s(cursor, 25)).await?;
    store.delete_open_slot(rslot.id).await?;
    rec.pod_cache = pod_cache_from([]);
    let s26 = run_at(&rec, &config, add_s(cursor, 26)).await?;
    assert_eq!(s26.created_slots, 1);
    p.clear_open().await?;

    rec.record_unscheduled_reaps(&config, &one_reap, true, add_s(cursor, 28));
    faults.ambiguous_post_once.store(true, Ordering::SeqCst);
    let ambig = run_at(&rec, &config, add_s(cursor, 30)).await?;
    assert_eq!(
        (ambig.created_slots, ambig.failed_required_operations),
        (0, 1)
    );
    let retained = store.open_slots(config_id).await?[0].clone();
    p.age_slot(retained.id, 35.0).await?;
    rec.pod_cache = pod_cache_from([wpod_unsched(&retained.pod_name, config_id)]);
    faults.not_found_delete_once.store(true, Ordering::SeqCst);
    let d404 = run_at(&rec, &config, add_s(cursor, 65)).await?;
    assert_eq!((d404.deleted_unready_pods, d404.created_slots), (1, 0));
    rec.pod_cache = pod_cache_from([]);
    let (s70, s95) = (
        run_at(&rec, &config, add_s(cursor, 70)).await?,
        run_at(&rec, &config, add_s(cursor, 95)).await?,
    );
    assert_eq!((s70.created_slots, s95.created_slots), (0, 1));

    let recorded_opts = faults.delete_opts.lock().unwrap();
    assert!(!recorded_opts.is_empty());
    for (idx, opt) in recorded_opts.iter().enumerate() {
        let pre = &opt["preconditions"];
        assert!(
            pre["uid"].as_str().is_some() && pre["resourceVersion"].as_str().is_some(),
            "missing preconditions at delete {idx}"
        );
    }
    for opt in &recorded_opts[..2] {
        assert_eq!(
            opt["preconditions"]["resourceVersion"].as_str(),
            Some("rv-unsched-7")
        );
    }
    Ok(())
}

#[tokio::test]
async fn queued_unobserved_and_scheduled_warming_slots_wait_for_full_warming_timeout() -> TestResult
{
    let db = pg_test_db().await?;
    let p = SeededPool::new(&db.pool, 0x94).await?;
    let (config_id, store) = (p.config_id, p.store.clone());
    let faults = Arc::new(MockKubeFaults::default());
    let (kube, _, _) = mock_kube_faults(Some(Arc::clone(&faults)));
    let node_store = node_store_from([wnode_slots("w-ok", false, true, OK, Some("4"))]);
    let mut rec = Reconciler {
        node_store,
        unscheduled_warming_slot_timeout: Some(Duration::from_secs(30)),
        warming_slot_timeout: Duration::from_secs(90),
        ..reconcile_test_reconciler(kube, store.clone(), db.pool.clone())
    };
    let config = seeded_pool_config(&store, config_id).await;
    let snap = |r: &Reconciler| {
        NodeHealthSnapshot::capture(&r.node_store, &r.pod_cache.store, &r.pod_config)
    };

    // 1. A Pending pod merely waiting in `kube-scheduler`'s queue (`unschedulable_message().is_none()`)
    // keeps the full `90s` `warming_slot_timeout` and still uses preconditions when reaped at `90s`.
    let q = p.warming("space-sbx-queued-pending").await?;
    p.age_slot(q.id, 45.0).await?;
    let mut q_pod = wpod_state(&q.pod_name, config_id, None, "Pending");
    q_pod.metadata.resource_version = Some("rv-queued-3".into());
    rec.pod_cache = pod_cache_from([q_pod]);
    let sq = rec.reconcile_config(&config, &snap(&rec)).await?;
    assert_eq!((sq.deleted_unready_pods, sq.created_slots), (0, 0));
    assert_eq!(p.open_ids().await?, BTreeSet::from([q.id]));

    p.age_slot(q.id, 95.0).await?;
    let sq_exp = rec.reconcile_config(&config, &snap(&rec)).await?;
    assert_eq!((sq_exp.deleted_unready_pods, sq_exp.created_slots), (1, 1));
    {
        let opts = faults.delete_opts.lock().unwrap();
        assert_eq!(opts.len(), 1);
        let pre = &opts[0]["preconditions"];
        assert_eq!(
            pre["uid"].as_str(),
            Some(format!("uid-{}", q.pod_name).as_str())
        );
        assert_eq!(pre["resourceVersion"].as_str(), Some("rv-queued-3"));
    }
    p.clear_open().await?;

    // 2. Scheduled Pending pods and reflector-lagged pods wait for `warming_slot_timeout` with 0 live GETs.
    let s = p.warming("space-sbx-scheduled-booting").await?;
    p.age_slot(s.id, 45.0).await?;
    rec.pod_cache = pod_cache_from([wpod_state(&s.pod_name, config_id, Some("w-ok"), "Pending")]);
    let ss = rec.reconcile_config(&config, &snap(&rec)).await?;
    assert!(ss.completed_required_operations());
    assert_eq!((ss.deleted_missing_pods, ss.deleted_unready_pods), (0, 0));
    assert_eq!(p.open_ids().await?, BTreeSet::from([s.id]));

    rec.pod_cache = pod_cache_from([]);
    let snap_e = snap(&rec);
    let sl = rec.reconcile_config(&config, &snap_e).await?;
    let sl_counts = (
        sl.deleted_missing_pods,
        sl.deleted_unready_pods,
        sl.created_slots,
    );
    assert!(sl.completed_required_operations() && sl_counts == (0, 0, 0));
    assert!(faults.pod_gets.lock().unwrap().is_empty());
    assert_eq!(p.open_ids().await?, BTreeSet::from([s.id]));

    p.age_slot(s.id, 95.0).await?;
    let se = rec.reconcile_config(&config, &snap_e).await?;
    assert!(se.completed_required_operations());
    assert_eq!((se.deleted_missing_pods, se.created_slots), (1, 1));
    assert!(faults.pod_gets.lock().unwrap().is_empty() && !p.open_ids().await?.contains(&s.id));
    Ok(())
}

/// A snapshot of `nodes` and `pods` after two passes
/// [`FORWARD_RULES_LABEL_ABSENCE_WAIT`] apart, so a worker without the
/// forward-rules label on both counts as long unlabeled.
fn long_unlabeled_snapshot_with_pods(
    nodes: impl Fn() -> Vec<Node>,
    pods: impl Fn() -> Vec<Pod>,
    cfg: &SandboxPodConfigValues,
) -> NodeHealthSnapshot {
    let capture = || {
        NodeHealthSnapshot::capture(
            &node_store_from(nodes()),
            &pod_cache_from(pods()).store,
            cfg,
        )
    };
    let mut absence = ForwardRulesLabelAbsence::default();
    let start = Instant::now();
    capture().record_forward_rules_label_absence(&mut absence, cfg, start);
    let mut snapshot = capture();
    snapshot.record_forward_rules_label_absence(
        &mut absence,
        cfg,
        start + FORWARD_RULES_LABEL_ABSENCE_WAIT,
    );
    snapshot
}

fn long_unlabeled_snapshot(
    nodes: impl Fn() -> Vec<Node>,
    cfg: &SandboxPodConfigValues,
) -> NodeHealthSnapshot {
    long_unlabeled_snapshot_with_pods(nodes, Vec::new, cfg)
}

fn forward_rules_scope(node_health: &NodeHealthSnapshot) -> NodeEvictionScope<'_> {
    NodeEvictionScope {
        node_health,
        allow_not_ready_eviction: true,
        placement: None,
        required_environment: None,
        egress_forward_rules: true,
        allow_unlabeled_retirement: true,
    }
}

/// A worker counts as long unlabeled once every pass for
/// [`FORWARD_RULES_LABEL_ABSENCE_WAIT`] has seen it without the label. The
/// wait restarts when a pass sees the label, does not see the node, or sees a
/// new node under the same name, and a new tracker (a restarted controller)
/// starts it over.
#[test]
fn a_worker_is_long_unlabeled_only_after_the_full_wait_without_the_label() {
    let cfg = pool_pod_config();
    let worker = |uid: &str, labeled: bool| {
        let mut node = wnode("w", false, true, OK);
        node.metadata.uid = Some(uid.into());
        if labeled {
            forward_rules_labeled(node)
        } else {
            node
        }
    };
    let other = || forward_rules_labeled(wnode("l", false, true, OK));
    let pass = |absence: &mut ForwardRulesLabelAbsence, nodes: Vec<Node>, at: Instant| {
        let mut snapshot = cap(nodes, &cfg);
        snapshot.record_forward_rules_label_absence(absence, &cfg, at);
        snapshot.is_long_unlabeled_worker("w")
    };
    let wait = FORWARD_RULES_LABEL_ABSENCE_WAIT;
    let sec = std::time::Duration::from_secs(1);
    let t0 = Instant::now();
    let mut absence = ForwardRulesLabelAbsence::default();

    assert!(!pass(&mut absence, vec![worker("u1", false), other()], t0));
    assert!(!pass(
        &mut absence,
        vec![worker("u1", false), other()],
        t0 + wait - sec
    ));
    assert!(pass(
        &mut absence,
        vec![worker("u1", false), other()],
        t0 + wait
    ));

    let t1 = t0 + wait + sec;
    assert!(!pass(&mut absence, vec![worker("u1", true), other()], t1));
    assert!(!pass(&mut absence, vec![worker("u1", false)], t1 + sec));
    assert!(!pass(&mut absence, vec![worker("u1", false)], t1 + wait));
    assert!(pass(
        &mut absence,
        vec![worker("u1", false)],
        t1 + sec + wait
    ));

    let t2 = t1 + sec + wait;
    assert!(!pass(&mut absence, vec![worker("u2", false)], t2 + sec));
    assert!(!pass(&mut absence, vec![other()], t2 + wait + sec));
    assert!(!pass(
        &mut absence,
        vec![worker("u2", false)],
        t2 + 2 * wait
    ));
    assert!(pass(&mut absence, vec![worker("u2", false)], t2 + 3 * wait));

    let mut restarted = ForwardRulesLabelAbsence::default();
    assert!(!pass(
        &mut restarted,
        vec![worker("u2", false)],
        t2 + 3 * wait
    ));
}

/// For a config with forward rules, the NotReady fail-open share counts only
/// labeled workers: with half the fleet not ready the slot is evicted, but
/// when every labeled worker is not ready the config fails open.
#[test]
fn not_ready_eviction_for_forward_rules_counts_only_labeled_workers() {
    let mut cfg = pool_pod_config();
    cfg.node_services_ready_affinity = true;
    let snapshot = cap(
        [
            forward_rules_labeled(wnode("bad", false, true, NR)),
            forward_rules_labeled(wnode("labeled-nr", false, true, NR)),
            wnode("plain-1", false, true, OK),
            wnode("plain-2", false, true, OK),
        ],
        &cfg,
    );
    assert_eq!(
        snapshot.eviction_reason("bad", &cfg, true, None, None, false),
        Some(NotReady)
    );
    assert_eq!(
        snapshot.eviction_reason("bad", &cfg, true, None, None, true),
        None
    );
}

/// Retirement is considered only with a ready, schedulable worker in the
/// config's node group, environment and SSD scope that publishes the label,
/// and only after the wait has passed. How many slots it retires is left to
/// the slot budget.
#[test]
fn retirement_needs_a_ready_labeled_worker_in_scope() {
    let env_a: EnvironmentReference = format!("sha256:{}", "a".repeat(64)).parse().unwrap();
    let pl_a = mk_ng_placement("group-a", TemplateName::parse("app-runtime").unwrap());
    let scoped = |mut node: Node, group: &str, env: bool| {
        let labels = node.metadata.labels.get_or_insert_default();
        labels.insert(SANDBOX_NODE_GROUP_LABEL.into(), group.into());
        if env {
            labels.insert(
                environment_label_key(&env_a),
                ENVIRONMENT_USABLE_LABEL_VALUE.into(),
            );
        }
        node
    };
    let ssd_blocked = |mut node: Node| {
        node.metadata.labels.get_or_insert_default().insert(
            pplx_space_sandbox_pod::SSD_PLACEMENT_BLOCKED_LABEL.into(),
            pplx_space_sandbox_pod::SSD_PLACEMENT_BLOCKED_VALUE.into(),
        );
        node
    };
    let old = || scoped(wnode("old", false, true, OK), "group-a", true);
    let new = |cord: bool, ready: bool| {
        forward_rules_labeled(scoped(wnode("new", cord, ready, OK), "group-a", true))
    };
    let cfg = pool_pod_config();
    let mut ssd_cfg = pool_pod_config();
    ssd_cfg.ssd_headroom_tier_affinity = true;

    type Nodes<'a> = Box<dyn Fn() -> Vec<Node> + 'a>;
    let cases: Vec<(&str, Nodes, &SandboxPodConfigValues, bool)> = vec![
        (
            "ready labeled worker",
            Box::new(|| vec![old(), new(false, true)]),
            &cfg,
            true,
        ),
        ("no labeled worker", Box::new(|| vec![old()]), &cfg, false),
        (
            "labeled worker cordoned",
            Box::new(|| vec![old(), new(true, true)]),
            &cfg,
            false,
        ),
        (
            "labeled worker not ready",
            Box::new(|| vec![old(), new(false, false)]),
            &cfg,
            false,
        ),
        (
            "labeled worker in another group",
            Box::new(|| {
                vec![
                    old(),
                    forward_rules_labeled(scoped(wnode("new", false, true, OK), "group-b", true)),
                ]
            }),
            &cfg,
            false,
        ),
        (
            "labeled worker without the environment",
            Box::new(|| {
                vec![
                    old(),
                    forward_rules_labeled(scoped(wnode("new", false, true, OK), "group-a", false)),
                ]
            }),
            &cfg,
            false,
        ),
        (
            "labeled worker placement-blocked under the SSD affinity",
            Box::new(|| vec![old(), ssd_blocked(new(false, true))]),
            &ssd_cfg,
            false,
        ),
    ];
    for (name, nodes, cfg, expected) in cases {
        let snapshot = long_unlabeled_snapshot(&nodes, cfg);
        let scope = NodeEvictionScope {
            placement: Some(&pl_a),
            required_environment: Some(&env_a),
            ..forward_rules_scope(&snapshot)
        };
        assert!(scope.is_long_unlabeled("old"), "{name}");
        assert_eq!(scope.has_ready_labeled_worker(), expected, "{name}");
        if expected {
            let recent = NodeHealthSnapshot::capture(
                &node_store_from(nodes()),
                &pod_cache_from([]).store,
                cfg,
            );
            assert!(
                !recent.has_unlabeled_retirement_candidates(),
                "{name}: before the wait"
            );
        }
    }
}

/// The retirement room is at most two, and only what the config's refill
/// limits would create for the open inventory left after the retirements on
/// top of the creates it already wants.
#[test]
fn retirement_room_stays_within_the_refill_limits() {
    let config = |target: i32, refill: i32, max_warming: i32, enabled: bool| PoolConfig {
        enabled,
        ..super::tests::pool_config(target, refill, max_warming)
    };
    let counts = |warming: i64, ready: i64| PoolSlotCounts { warming, ready };
    let cases = [
        (
            "full pool, room for two",
            config(3, 3, 3, true),
            counts(0, 3),
            0,
            2,
        ),
        (
            "full pool, refill of one",
            config(3, 1, 3, true),
            counts(0, 3),
            0,
            1,
        ),
        (
            "full pool, one warming left",
            config(3, 3, 1, true),
            counts(0, 3),
            0,
            1,
        ),
        (
            "refill already spent",
            config(3, 1, 3, true),
            counts(0, 2),
            1,
            0,
        ),
        (
            "warming limit already reached",
            config(3, 3, 1, true),
            counts(1, 2),
            0,
            0,
        ),
        (
            "disabled config",
            config(3, 3, 3, false),
            counts(0, 3),
            0,
            0,
        ),
        ("large pool", config(10, 10, 10, true), counts(0, 10), 0, 2),
    ];
    for (name, config, counts, wanted, expected) in cases {
        assert_eq!(retirement_room(&config, counts, wanted), expected, "{name}");
    }
}

/// Retirement candidates are open slots on a long-unlabeled worker, up to the
/// count asked for; a claimed slot on it and the slot on the labeled worker
/// are not. Without forward rules there are none.
#[tokio::test]
async fn retirement_candidates_are_open_slots_on_long_unlabeled_workers() -> TestResult {
    let db = pg_test_db().await?;
    let p = SeededPool::new(&db.pool, 0x63).await?;
    let store = p.store.clone();
    let mut old = BTreeSet::new();
    for n in 0..3 {
        old.insert(p.ready(&format!("space-sbx-old-{n}"), "w-old").await?.id);
    }
    let claimed = p.ready("space-sbx-old-claimed", "w-old").await?;
    sqlx::query(sql!(
        "UPDATE kubernetes_pool_slots
         SET state = 'claimed', claimed_at = NOW()
         WHERE id = $1"
    ))
    .bind(claimed.id)
    .execute(&db.pool)
    .await?;
    p.ready("space-sbx-new", "w-new").await?;
    let cfg = pool_pod_config();
    let nodes = || {
        vec![
            wnode("w-old", false, true, OK),
            forward_rules_labeled(wnode("w-new", false, true, OK)),
        ]
    };
    let snapshot = long_unlabeled_snapshot(nodes, &cfg);
    let (kube, _, _) = mock_kube();
    let config = seeded_pool_config(&store, p.config_id).await;
    let reconciler = Reconciler {
        pod_cache: pod_cache_from([]),
        pod_config: cfg,
        ..reconcile_test_reconciler(kube, store.clone(), db.pool.clone())
    };
    let ids = |candidates: Vec<RetirementCandidate>| {
        candidates
            .into_iter()
            .map(|c| {
                assert_eq!(c.node, "w-old");
                c.slot.id
            })
            .collect::<BTreeSet<_>>()
    };

    let without = NodeEvictionScope {
        egress_forward_rules: false,
        allow_unlabeled_retirement: false,
        ..forward_rules_scope(&snapshot)
    };
    let none = reconciler
        .unlabeled_retirement_candidates(&config, without, 2)
        .await?;
    assert!(none.is_empty());

    let two = ids(reconciler
        .unlabeled_retirement_candidates(&config, forward_rules_scope(&snapshot), 2)
        .await?);
    assert_eq!(two.len(), 2);
    assert!(two.is_subset(&old));
    let all = ids(reconciler
        .unlabeled_retirement_candidates(&config, forward_rules_scope(&snapshot), 5)
        .await?);
    assert_eq!(all, old);
    Ok(())
}

/// Sets the template's policy to one with forward rules, or none, at
/// generation 3.
async fn set_seeded_template_policy(p: &SeededPool, forward_rules: bool) -> TestResult {
    let policy = if forward_rules {
        super::seeded_slot_tests::forward_rule_policy()
    } else {
        pplx_space_net_common::NetworkPolicyV1::deny_all()
    };
    sqlx::query(sql!(
        "UPDATE templates
         SET network_policy_json = $2, network_policy_generation = 3
         WHERE name = $1"
    ))
    .bind(p.tname.as_str())
    .bind(serde_json::to_value(&policy)?)
    .execute(&p.pool)
    .await?;
    Ok(())
}

/// Claims a ready slot of `p`'s shape, from slots on `nodes` when given, as
/// the substrate's claim does.
async fn claim_on(p: &SeededPool, nodes: Option<&[String]>) -> TestResult<Option<String>> {
    let mut tx = p.pool.begin().await?;
    let claimed = WarmPoolStore::claim_ready_slot_on_nodes(
        &mut *tx,
        p.rel_id,
        VcpuCount::try_from_u32(2)?,
        MemorySize::mib(1024)?,
        "space",
        Uuid::now_v7(),
        false,
        nodes,
    )
    .await?;
    tx.commit().await?;
    Ok(claimed.map(|slot| slot.pod_name))
}

/// A pass reads the template's policy: with forward rules the slot on a
/// long-unlabeled worker is retired and rebuilt, without them it stays.
#[tokio::test]
async fn a_reconcile_retires_off_a_long_unlabeled_worker_only_for_forward_rules() -> TestResult {
    for (fill, forward_rules) in [(0x64, true), (0x65, false)] {
        let db = pg_test_db().await?;
        let p = SeededPool::new(&db.pool, fill).await?;
        set_seeded_template_policy(&p, forward_rules).await?;
        let slot = p.ready("space-sbx-old", "w-old").await?;
        let cfg = pool_pod_config();
        let nodes = || {
            vec![
                wnode("w-old", false, true, OK),
                forward_rules_labeled(wnode_slots("w-new", false, true, OK, Some("8"))),
            ]
        };
        let snapshot = long_unlabeled_snapshot(nodes, &cfg);
        let (kube, deleted_pods, _) = mock_kube();
        let reconciler = Reconciler {
            pod_cache: pod_cache_from([wpod(&slot.pod_name, p.config_id, "w-old", true)]),
            node_store: node_store_from(nodes()),
            pod_config: cfg,
            ..reconcile_test_reconciler(kube, p.store.clone(), db.pool.clone())
        };
        let config = seeded_pool_config(&p.store, p.config_id).await;

        let summary = reconciler.reconcile_config(&config, &snapshot).await?;

        assert_eq!(
            summary.deleted_unlabeled_node_slots,
            usize::from(forward_rules),
            "forward rules {forward_rules}"
        );
        assert_eq!(
            deleted_pods.lock().unwrap().contains(&slot.pod_name),
            forward_rules,
            "forward rules {forward_rules}"
        );
    }
    Ok(())
}

/// When the only labeled worker is not ready, a reconcile keeps the slot on
/// the long-unlabeled worker.
#[tokio::test]
async fn a_reconcile_without_a_ready_labeled_worker_retires_nothing() -> TestResult {
    let db = pg_test_db().await?;
    let p = SeededPool::new(&db.pool, 0x82).await?;
    set_seeded_template_policy(&p, true).await?;
    let slot = p.ready("space-sbx-old", "w-old").await?;
    let cfg = pool_pod_config();
    let nodes = || {
        vec![
            wnode("w-old", false, true, OK),
            wnode("w-a", false, true, OK),
            wnode("w-b", false, true, OK),
            wnode("w-c", false, true, OK),
            forward_rules_labeled(wnode("w-new", false, false, OK)),
        ]
    };
    let snapshot = long_unlabeled_snapshot(nodes, &cfg);
    assert!(snapshot.has_unlabeled_retirement_candidates());
    let (kube, deleted_pods, _) = mock_kube();
    let reconciler = Reconciler {
        pod_cache: pod_cache_from([wpod(&slot.pod_name, p.config_id, "w-old", true)]),
        node_store: node_store_from(nodes()),
        pod_config: cfg,
        ..reconcile_test_reconciler(kube, p.store.clone(), db.pool.clone())
    };
    let config = seeded_pool_config(&p.store, p.config_id).await;

    let summary = reconciler.reconcile_config(&config, &snapshot).await?;

    assert_eq!(summary.deleted_unlabeled_node_slots, 0);
    assert!(deleted_pods.lock().unwrap().is_empty());
    assert!(p.open_ids().await?.contains(&slot.id));
    Ok(())
}

/// A forward-rules template whose full target of ready slots sits on a
/// worker without the label, with one labeled worker. A claim with forward
/// rules finds no slot. After the wait each pass retires up to two old slots
/// and the refill builds their replacements on the labeled worker, so a
/// forward-rules claim then gets a new slot there. When the labeled worker
/// has no free network slots, the old slots stay and nothing is built; a
/// claim without forward rules can still take one.
#[tokio::test]
async fn a_full_pool_on_an_unlabeled_worker_moves_to_the_labeled_worker() -> TestResult {
    for (fill, labeled_slots) in [(0x66, "4"), (0x67, "0")] {
        let db = pg_test_db().await?;
        let p = SeededPool::new(&db.pool, fill).await?;
        set_seeded_template_policy(&p, true).await?;
        p.set_target_ready(3).await?;
        let mut old_pods = Vec::new();
        for n in 0..3 {
            let slot = p.ready(&format!("space-sbx-old-{n}"), "w-old").await?;
            old_pods.push(slot.pod_name);
        }
        let labeled = vec!["w-new".to_string()];
        assert_eq!(claim_on(&p, Some(&labeled)).await?, None, "{labeled_slots}");

        let cfg = pool_pod_config();
        let nodes = || {
            vec![
                wnode_slots("w-old", false, true, OK, Some("8")),
                forward_rules_labeled(wnode_slots("w-new", false, true, OK, Some(labeled_slots))),
            ]
        };
        let pods = || {
            old_pods
                .iter()
                .map(|name| wpod(name, p.config_id, "w-old", true))
                .collect::<Vec<_>>()
        };
        let (kube, deleted_pods, created_pods) = mock_kube();
        let reconciler = Reconciler {
            pod_cache: pod_cache_from(pods()),
            node_store: node_store_from(nodes()),
            pod_config: cfg.clone(),
            ..reconcile_test_reconciler(kube, p.store.clone(), db.pool.clone())
        };
        let config = seeded_pool_config(&p.store, p.config_id).await;

        let first = reconciler
            .reconcile_config(
                &config,
                &long_unlabeled_snapshot_with_pods(nodes, pods, &cfg),
            )
            .await?;

        if labeled_slots == "0" {
            assert_eq!(first.deleted_unlabeled_node_slots, 0);
            assert_eq!(first.created_slots, 0);
            assert!(deleted_pods.lock().unwrap().is_empty());
            assert_eq!(p.open_ids().await?.len(), 3);
            assert!(
                claim_on(&p, None)
                    .await?
                    .is_some_and(|pod| old_pods.contains(&pod))
            );
            continue;
        }
        assert_eq!(first.deleted_unlabeled_node_slots, 2);
        assert_eq!(first.created_slots, 2);
        let created = created_pods.lock().unwrap().clone();
        assert!(created.iter().all(|pod| has_required_expr(
            pod,
            pplx_space_sandbox_pod::EGRESS_FORWARD_RULES_NODE_LABEL,
            "In",
            pplx_space_sandbox_pod::EGRESS_FORWARD_RULES_NODE_LABEL_VALUE,
        )));

        // The scheduler binds the new Pods to the labeled worker and they
        // turn ready.
        for slot in p.store.open_slots(p.config_id).await? {
            if slot.k8s_node_name.is_none() {
                p.store
                    .mark_slot_ready(
                        slot.id,
                        &format!("uid-{}", slot.pod_name),
                        "127.0.0.1",
                        "w-new",
                    )
                    .await?;
            }
        }
        let open: Vec<(String, String)> = p
            .store
            .open_slots(p.config_id)
            .await?
            .into_iter()
            .filter_map(|slot| slot.k8s_node_name.map(|node| (slot.pod_name, node)))
            .collect();
        assert_eq!(open.iter().filter(|(_, node)| node == "w-old").count(), 1);
        assert_eq!(open.iter().filter(|(_, node)| node == "w-new").count(), 2);
        let second_pods = || {
            open.iter()
                .map(|(name, node)| wpod(name, p.config_id, node, true))
                .collect::<Vec<_>>()
        };
        let second = Reconciler {
            pod_cache: pod_cache_from(second_pods()),
            ..reconciler
        }
        .reconcile_config(
            &config,
            &long_unlabeled_snapshot_with_pods(nodes, second_pods, &cfg),
        )
        .await?;
        assert_eq!(second.deleted_unlabeled_node_slots, 1);
        assert_eq!(second.created_slots, 1);

        let claimed = claim_on(&p, Some(&labeled)).await?;
        assert!(
            claimed.is_some_and(|pod| !old_pods.contains(&pod)),
            "a forward-rules claim takes a new slot on the labeled worker"
        );
    }
    Ok(())
}

/// Unlabeled retirement is considered only when a worker has gone without the
/// forward-rules label for the wait and some eligible worker publishes it. A
/// fleet with no labeled worker, or whose only labeled worker has a taint
/// the pool does not tolerate, has nothing to consider.
#[test]
fn unlabeled_retirement_is_considered_only_with_an_eligible_labeled_worker() {
    let cfg = pool_pod_config();
    let old = || wnode("old", false, true, OK);
    let cases: [(&str, Vec<Node>, bool); 3] = [
        (
            "no labeled worker",
            vec![old(), wnode("other", false, true, OK)],
            false,
        ),
        (
            "only a tainted labeled worker",
            vec![
                old(),
                tainted(
                    forward_rules_labeled(wnode("new", false, true, OK)),
                    "example.com/untolerated",
                ),
            ],
            false,
        ),
        (
            "an eligible labeled worker",
            vec![old(), forward_rules_labeled(wnode("new", false, true, OK))],
            true,
        ),
    ];
    for (name, nodes, expected) in cases {
        let snapshot = long_unlabeled_snapshot(|| nodes.clone(), &cfg);
        assert!(snapshot.is_long_unlabeled_worker("old"), "{name}");
        assert_eq!(
            snapshot.has_unlabeled_retirement_candidates(),
            expected,
            "{name}"
        );
        let scope = forward_rules_scope(&snapshot);
        assert!(!scope.has_evictable_nodes(&cfg), "{name}");
        assert_eq!(scope.has_ready_labeled_worker(), expected, "{name}");
    }
}

/// With no labeled worker, a pass after the wait evicts nothing off the
/// unlabeled workers and still evicts off a cordoned worker, even though
/// the template's policy cannot be read.
#[tokio::test]
async fn without_a_labeled_worker_a_pass_evicts_as_before() -> TestResult {
    let db = pg_test_db().await?;
    let p = SeededPool::new(&db.pool, 0x68).await?;
    set_seeded_template_policy(&p, true).await?;
    let old = p.ready("space-sbx-old", "w-old").await?;
    let cordoned = p.ready("space-sbx-cord", "w-cord").await?;
    sqlx::query(sql!(
        "ALTER TABLE templates RENAME COLUMN network_policy_json TO network_policy_json_unread"
    ))
    .execute(&db.pool)
    .await?;
    let cfg = pool_pod_config();
    let nodes = || {
        vec![
            wnode("w-old", false, true, OK),
            wnode("w-cord", true, true, OK),
            wnode("w-other", false, true, OK),
        ]
    };
    let snapshot = long_unlabeled_snapshot(nodes, &cfg);
    assert!(snapshot.is_long_unlabeled_worker("w-old"));
    let (kube, deleted_pods, _) = mock_kube();
    let reconciler = Reconciler {
        pod_cache: pod_cache_from([
            wpod(&old.pod_name, p.config_id, "w-old", true),
            wpod(&cordoned.pod_name, p.config_id, "w-cord", true),
        ]),
        node_store: node_store_from(nodes()),
        pod_config: cfg,
        ..reconcile_test_reconciler(kube, p.store.clone(), db.pool.clone())
    };
    let config = seeded_pool_config(&p.store, p.config_id).await;

    let summary = reconciler.reconcile_config(&config, &snapshot).await?;

    assert_eq!(summary.deleted_unlabeled_node_slots, 0);
    assert_eq!(summary.deleted_cordoned_slots, 1);
    assert_eq!(
        *deleted_pods.lock().unwrap(),
        vec![cordoned.pod_name.clone()]
    );
    assert!(p.open_ids().await?.contains(&old.id));
    Ok(())
}

/// Runs one pass over `configs`, in this rotated order: each config's
/// reconcile, then the pass's refill.
async fn reconcile_pass(
    reconciler: &Reconciler,
    configs: &[&PoolConfig],
    nh: &NodeHealthSnapshot,
) -> TestResult<Vec<ReconcileSummary>> {
    let mut results = Vec::new();
    for (rotated_order, config) in configs.iter().enumerate() {
        let (summary, deferred) = reconciler
            .reconcile_config_deferred(config, nh, None)
            .await?;
        results.push(telemetry::ConfigReconcileResult {
            rotated_order,
            config: (*config).clone(),
            result: Ok(summary),
            deferred,
        });
    }
    reconciler.finalize_pass_creates(&mut results, nh).await?;
    let mut summaries = Vec::new();
    for entry in results {
        summaries.push(entry.result?);
    }
    Ok(summaries)
}

/// Two forward-rules configs in one pass, each with a full pool on a
/// long-unlabeled worker and one free slot on the labeled worker between
/// them: one slot is retired and rebuilt.
#[tokio::test]
async fn two_configs_retire_one_slot_for_one_free_labeled_slot() -> TestResult {
    let db = pg_test_db().await?;
    let a = SeededPool::new(&db.pool, 0x71).await?;
    let b = SeededPool::new(&db.pool, 0x72).await?;
    set_seeded_template_policy(&a, true).await?;
    set_seeded_template_policy(&b, true).await?;
    a.ready("space-sbx-a-old", "w-old").await?;
    b.ready("space-sbx-b-old", "w-old").await?;
    let cfg = pool_pod_config();
    let nodes = || {
        vec![
            wnode("w-old", false, true, OK),
            forward_rules_labeled(wnode_slots("w-new", false, true, OK, Some("1"))),
        ]
    };
    let snapshot = long_unlabeled_snapshot(nodes, &cfg);
    let (kube, deleted_pods, created_pods) = mock_kube();
    let config_a = seeded_pool_config(&a.store, a.config_id).await;
    let config_b = seeded_pool_config(&b.store, b.config_id).await;
    let reconciler = Reconciler {
        pod_cache: pod_cache_from([
            wpod("space-sbx-a-old", a.config_id, "w-old", true),
            wpod("space-sbx-b-old", b.config_id, "w-old", true),
        ]),
        node_store: node_store_from(nodes()),
        pod_config: cfg,
        ..reconcile_test_reconciler(kube, a.store.clone(), db.pool.clone())
    };

    let summaries = reconcile_pass(&reconciler, &[&config_a, &config_b], &snapshot).await?;

    let retired: usize = summaries
        .iter()
        .map(|s| s.deleted_unlabeled_node_slots)
        .sum();
    let created: usize = summaries.iter().map(|s| s.created_slots).sum();
    assert_eq!((retired, created), (1, 1), "slots retired and built");
    assert_eq!(deleted_pods.lock().unwrap().len(), 1, "Pods deleted");
    assert_eq!(created_pods.lock().unwrap().len(), 1, "Pods created");
    assert_eq!(
        a.open_ids().await?.len() + b.open_ids().await?.len(),
        2,
        "open slots across both configs"
    );
    Ok(())
}

/// Before the pod reflector is ready, a slot whose node Postgres records on
/// a long-unlabeled worker stays, while a slot on a cordoned worker is still
/// evicted; once the reflector is ready the first slot is retired.
#[tokio::test]
async fn an_unready_pod_reflector_keeps_slots_on_unlabeled_workers() -> TestResult {
    let db = pg_test_db().await?;
    let p = SeededPool::new(&db.pool, 0x73).await?;
    set_seeded_template_policy(&p, true).await?;
    let old = p.ready("space-sbx-old", "w-old").await?;
    p.ready("space-sbx-cordoned", "w-cordoned").await?;
    let cfg = pool_pod_config();
    let nodes = || {
        vec![
            wnode("w-old", false, true, OK),
            wnode("w-cordoned", true, true, OK),
            forward_rules_labeled(wnode_slots("w-new", false, true, OK, Some("8"))),
        ]
    };
    let snapshot = long_unlabeled_snapshot(nodes, &cfg);
    let (kube, _, _) = mock_kube();
    let config = seeded_pool_config(&p.store, p.config_id).await;
    let ready_cache = pod_cache_from([
        wpod("space-sbx-old", p.config_id, "w-old", true),
        wpod("space-sbx-cordoned", p.config_id, "w-cordoned", true),
    ]);
    let reconciler = Reconciler {
        pod_cache: cold_pod_cache(&ready_cache),
        node_store: node_store_from(nodes()),
        pod_config: cfg,
        ..reconcile_test_reconciler(kube, p.store.clone(), db.pool.clone())
    };

    let cold = reconciler.reconcile_config(&config, &snapshot).await?;
    assert_eq!(
        (
            cold.deleted_cordoned_slots,
            cold.deleted_unlabeled_node_slots,
            p.open_ids().await?
        ),
        (1, 0, BTreeSet::from([old.id])),
        "evictions and open slots with the reflector not ready"
    );

    let reconciler = Reconciler {
        pod_cache: ready_cache,
        ..reconciler
    };
    let ready = reconciler.reconcile_config(&config, &snapshot).await?;
    assert_eq!(
        (ready.deleted_unlabeled_node_slots, ready.created_slots),
        (1, 1),
        "retirements and creates with the reflector ready"
    );
    assert!(!p.open_ids().await?.contains(&old.id));
    Ok(())
}

/// For a forward-rules config, a NotReady labeled host is judged against the
/// labeled workers in scope and a NotReady unlabeled host against the whole
/// scope, as without forward rules.
#[test]
fn not_ready_eviction_judges_an_unlabeled_host_against_the_whole_scope() {
    let mut cfg = pool_pod_config();
    cfg.node_services_ready_affinity = true;
    let snapshot = cap(
        [
            forward_rules_labeled(wnode("labeled-nr-1", false, true, NR)),
            forward_rules_labeled(wnode("labeled-nr-2", false, true, NR)),
            forward_rules_labeled(wnode("labeled-ok", false, true, OK)),
            wnode("plain-nr", false, true, NR),
            wnode("plain-ok-1", false, true, OK),
            wnode("plain-ok-2", false, true, OK),
            wnode("plain-ok-3", false, true, OK),
        ],
        &cfg,
    );
    let reason = |node: &str, forward_rules: bool| {
        snapshot.eviction_reason(node, &cfg, true, None, None, forward_rules)
    };
    assert_eq!(reason("plain-nr", true), Some(NotReady), "unlabeled host");
    assert_eq!(reason("labeled-nr-1", true), None, "labeled host");
    assert_eq!(
        (reason("plain-nr", false), reason("labeled-nr-1", false)),
        (Some(NotReady), Some(NotReady)),
        "hosts without forward rules"
    );
}

/// A config with one slot on a long-unlabeled worker that also wants two
/// creates. When its retirement fences the slot, it builds three. When
/// another transaction holds the slot, the fence takes nothing and it builds
/// the two it wanted. When the Pod DELETE fails after the fence, the slot
/// has left open inventory, it builds the two and reports the slot counts
/// read from the store; the next pass replaces the fenced slot.
#[tokio::test]
async fn a_retirement_that_fences_nothing_builds_no_replacement() -> TestResult {
    let cfg = pool_pod_config();
    let nodes = || {
        vec![
            wnode("w-old", false, true, OK),
            forward_rules_labeled(wnode_slots("w-new", false, true, OK, Some("8"))),
        ]
    };
    for (fill, held, delete_fails, retired, created, open, ready) in [
        (0x74, false, false, 1, 3, false, 0),
        (0x75, true, false, 0, 2, true, 1),
        (0x76, false, true, 0, 2, false, 0),
    ] {
        let case = format!("held {held}, delete fails {delete_fails}");
        let db = pg_test_db().await?;
        let p = SeededPool::new(&db.pool, fill).await?;
        set_seeded_template_policy(&p, true).await?;
        p.set_target_ready(3).await?;
        let slot = p.ready("space-sbx-old", "w-old").await?;
        let snapshot = long_unlabeled_snapshot(nodes, &cfg);
        let faults = Arc::new(MockKubeFaults::default());
        faults
            .conflict_delete_once
            .store(delete_fails, Ordering::SeqCst);
        let (kube, _, created_pods) = mock_kube_faults(Some(Arc::clone(&faults)));
        let config = seeded_pool_config(&p.store, p.config_id).await;
        let reconciler = Reconciler {
            pod_cache: pod_cache_from([wpod("space-sbx-old", p.config_id, "w-old", true)]),
            node_store: node_store_from(nodes()),
            pod_config: cfg.clone(),
            ..reconcile_test_reconciler(kube, p.store.clone(), db.pool.clone())
        };

        let mut holder = db.pool.begin().await?;
        if held {
            sqlx::query(sql!(
                "SELECT id FROM kubernetes_pool_slots WHERE id = $1 FOR UPDATE"
            ))
            .bind(slot.id)
            .execute(&mut *holder)
            .await?;
        }
        let (summary, deferred) = reconciler
            .reconcile_config_deferred(&config, &snapshot, None)
            .await?;
        let mut results = [telemetry::ConfigReconcileResult {
            rotated_order: 0,
            config: config.clone(),
            result: Ok(summary),
            deferred,
        }];
        reconciler
            .finalize_pass_creates(&mut results, &snapshot)
            .await?;
        holder.rollback().await?;
        let [entry] = results;
        let summary = entry.result?;
        let pods_created = created_pods.lock().unwrap().len();

        assert_eq!(
            (
                summary.deleted_unlabeled_node_slots,
                summary.created_slots,
                pods_created,
                p.open_ids().await?.contains(&slot.id),
            ),
            (retired, created, created, open),
            "{case}: retired, created, Pods created, old slot open"
        );
        assert_eq!(
            summary.reconciled_slot_counts,
            Some(PoolSlotCounts {
                warming: i64::try_from(created)?,
                ready,
            }),
            "{case}: slot counts"
        );
    }
    Ok(())
}

/// A NotReady labeled host of a forward-rules config keeps its slot while
/// most of the config's scope is NotReady, even with the labeled workers and
/// the fleet within the cap: the whole-scope check still applies.
#[test]
fn not_ready_eviction_for_forward_rules_also_needs_the_whole_scope_within_the_cap() {
    let mut cfg = pool_pod_config();
    cfg.node_services_ready_affinity = true;
    let pl_a = mk_ng_placement("group-a", TemplateName::parse("app-runtime").unwrap());
    let grouped = |mut node: Node, group: &str| {
        node.metadata
            .labels
            .get_or_insert_default()
            .insert(SANDBOX_NODE_GROUP_LABEL.into(), group.into());
        node
    };
    let mut nodes = vec![
        forward_rules_labeled(grouped(wnode("labeled-nr", false, true, NR), "group-a")),
        forward_rules_labeled(grouped(wnode("labeled-ok-1", false, true, OK), "group-a")),
        forward_rules_labeled(grouped(wnode("labeled-ok-2", false, true, OK), "group-a")),
    ];
    for n in 0..3 {
        nodes.push(grouped(
            wnode(&format!("plain-nr-{n}"), false, true, NR),
            "group-a",
        ));
    }
    for n in 0..6 {
        nodes.push(grouped(
            wnode(&format!("other-ok-{n}"), false, true, OK),
            "group-b",
        ));
    }
    let snapshot = cap(nodes, &cfg);
    for forward_rules in [true, false] {
        assert_eq!(
            snapshot.eviction_reason("labeled-nr", &cfg, true, Some(&pl_a), None, forward_rules),
            None,
            "forward rules {forward_rules}"
        );
    }
}

/// When the template's policy can't be read, NotReady eviction runs as for
/// a policy without forward rules and nothing is retired for a missing
/// label.
#[tokio::test]
async fn an_unread_policy_keeps_not_ready_eviction_and_skips_unlabeled_eviction() -> TestResult {
    let db = pg_test_db().await?;
    let p = SeededPool::new(&db.pool, 0x78).await?;
    set_seeded_template_policy(&p, true).await?;
    let old = p.ready("space-sbx-old", "w-old").await?;
    let not_ready = p.ready("space-sbx-nr", "w-nr").await?;
    sqlx::query(sql!(
        "ALTER TABLE templates RENAME COLUMN network_policy_json TO network_policy_json_unread"
    ))
    .execute(&db.pool)
    .await?;
    let mut cfg = pool_pod_config();
    cfg.node_services_ready_affinity = true;
    let nodes = || {
        vec![
            wnode("w-old", false, true, OK),
            wnode("w-nr", false, true, NR),
            forward_rules_labeled(wnode("w-new", false, true, OK)),
            wnode("w-other", false, true, OK),
        ]
    };
    let snapshot = long_unlabeled_snapshot(nodes, &cfg);
    assert!(snapshot.is_long_unlabeled_worker("w-old"));
    let (kube, deleted_pods, _) = mock_kube();
    let reconciler = Reconciler {
        pod_cache: pod_cache_from([
            wpod(&old.pod_name, p.config_id, "w-old", true),
            wpod(&not_ready.pod_name, p.config_id, "w-nr", true),
        ]),
        node_store: node_store_from(nodes()),
        pod_config: cfg,
        ..reconcile_test_reconciler(kube, p.store.clone(), db.pool.clone())
    };
    let config = seeded_pool_config(&p.store, p.config_id).await;

    let summary = reconciler.reconcile_config(&config, &snapshot).await?;

    assert_eq!(
        (
            summary.deleted_unhealthy_node_slots,
            summary.deleted_unlabeled_node_slots
        ),
        (1, 0),
        "NotReady and unlabeled-node evictions"
    );
    assert!(deleted_pods.lock().unwrap().contains(&not_ready.pod_name));
    assert!(p.open_ids().await?.contains(&old.id));
    Ok(())
}

/// With the pass's pod cache marked cold or its worker slot budget marked
/// incomplete, the refill builds nothing this pass, so a slot on a
/// long-unlabeled worker stays while a slot on a cordoned worker is still
/// evicted.
#[tokio::test]
async fn a_pass_that_cannot_refill_keeps_slots_on_unlabeled_workers() -> TestResult {
    let cfg = pool_pod_config();
    let nodes = || {
        vec![
            wnode("w-old", false, true, OK),
            wnode("w-cordoned", true, true, OK),
            forward_rules_labeled(wnode_slots("w-new", false, true, OK, Some("8"))),
        ]
    };
    type Mark = fn(&NodeHealthSnapshot);
    let cases: [(&str, u8, Mark, usize); 3] = [
        ("no marker", 0x7a, |_| {}, 1),
        (
            "pod cache cold",
            0x7b,
            NodeHealthSnapshot::mark_pod_cache_cold,
            0,
        ),
        (
            "budget incomplete",
            0x7c,
            NodeHealthSnapshot::mark_budget_incomplete,
            0,
        ),
    ];
    for (case, fill, mark, unlabeled) in cases {
        let db = pg_test_db().await?;
        let p = SeededPool::new(&db.pool, fill).await?;
        set_seeded_template_policy(&p, true).await?;
        let old = p.ready("space-sbx-old", "w-old").await?;
        p.ready("space-sbx-cordoned", "w-cordoned").await?;
        let snapshot = long_unlabeled_snapshot(nodes, &cfg);
        mark(&snapshot);
        let (kube, _, _) = mock_kube();
        let config = seeded_pool_config(&p.store, p.config_id).await;
        let reconciler = Reconciler {
            pod_cache: pod_cache_from([
                wpod("space-sbx-old", p.config_id, "w-old", true),
                wpod("space-sbx-cordoned", p.config_id, "w-cordoned", true),
            ]),
            node_store: node_store_from(nodes()),
            pod_config: cfg.clone(),
            ..reconcile_test_reconciler(kube, p.store.clone(), db.pool.clone())
        };

        let summary = reconciler.reconcile_config(&config, &snapshot).await?;

        assert_eq!(
            (
                summary.deleted_cordoned_slots,
                summary.deleted_unlabeled_node_slots,
                summary.created_slots,
                p.open_ids().await?.contains(&old.id),
            ),
            (1, unlabeled, unlabeled, unlabeled == 0),
            "{case}: cordoned evictions, retirements, creates, and whether the unlabeled slot stays"
        );
    }
    Ok(())
}

/// With the pass's slot budget incomplete, a config with a slot to retire
/// retires nothing and creates nothing.
#[tokio::test]
async fn an_incomplete_slot_budget_retires_nothing() -> TestResult {
    let db = pg_test_db().await?;
    let p = SeededPool::new(&db.pool, 0x83).await?;
    set_seeded_template_policy(&p, true).await?;
    let old = p.ready("space-sbx-old", "w-old").await?;
    let cfg = pool_pod_config();
    let nodes = || {
        vec![
            wnode_slots("w-old", false, true, OK, Some("4")),
            forward_rules_labeled(wnode_slots("w-new", false, true, OK, Some("4"))),
        ]
    };
    let snapshot = long_unlabeled_snapshot(nodes, &cfg);
    let (kube, deleted_pods, created_pods) = mock_kube();
    let config = seeded_pool_config(&p.store, p.config_id).await;
    let reconciler = Reconciler {
        pod_cache: pod_cache_from([wpod("space-sbx-old", p.config_id, "w-old", true)]),
        node_store: node_store_from(nodes()),
        pod_config: cfg,
        ..reconcile_test_reconciler(kube, p.store.clone(), db.pool.clone())
    };
    let (summary, deferred) = reconciler
        .reconcile_config_deferred(&config, &snapshot, None)
        .await?;
    assert!(
        deferred.as_ref().is_some_and(|d| d.retire.len() == 1),
        "the config pass finds the slot"
    );
    snapshot.mark_budget_incomplete();
    let mut results = [telemetry::ConfigReconcileResult {
        rotated_order: 0,
        config,
        result: Ok(summary),
        deferred,
    }];

    reconciler
        .finalize_pass_creates(&mut results, &snapshot)
        .await?;

    let [entry] = results;
    let summary = entry.result?;
    assert_eq!(
        (summary.deleted_unlabeled_node_slots, summary.created_slots),
        (0, 0)
    );
    assert!(deleted_pods.lock().unwrap().is_empty());
    assert!(created_pods.lock().unwrap().is_empty());
    assert!(p.open_ids().await?.contains(&old.id));
    Ok(())
}

/// A peer config's reconcile fails and its slot count can't be read again in
/// the refill, so the pass's slot budget is incomplete: the other config,
/// whose own slot reads and fence still work, retires nothing.
#[tokio::test]
async fn a_peer_whose_count_cannot_be_read_blocks_retirement() -> TestResult {
    let db = pg_test_db().await?;
    let a = SeededPool::new(&db.pool, 0x7d).await?;
    let b = SeededPool::new(&db.pool, 0x7e).await?;
    set_seeded_template_policy(&b, true).await?;
    a.ready("space-sbx-a", "w-new").await?;
    let b_old = b.ready("space-sbx-b-old", "w-old").await?;
    let cfg = pool_pod_config();
    let nodes = || {
        vec![
            wnode_slots("w-old", false, true, OK, Some("4")),
            forward_rules_labeled(wnode_slots("w-new", false, true, OK, Some("4"))),
        ]
    };
    let snapshot = long_unlabeled_snapshot(nodes, &cfg);
    let (kube, deleted_pods, created_pods) = mock_kube();
    let config_a = seeded_pool_config(&a.store, a.config_id).await;
    let config_b = seeded_pool_config(&b.store, b.config_id).await;
    let reconciler = Reconciler {
        pod_cache: pod_cache_from([wpod("space-sbx-b-old", b.config_id, "w-old", true)]),
        node_store: node_store_from(nodes()),
        pod_config: cfg,
        ..reconcile_test_reconciler(kube, b.store.clone(), db.pool.clone())
    };
    let (summary_b, deferred_b) = reconciler
        .reconcile_config_deferred(&config_b, &snapshot, None)
        .await?;
    assert!(
        deferred_b.as_ref().is_some_and(|d| d.retire.len() == 1),
        "the config pass finds the slot"
    );
    fail_slot_reads_for_config(&db.pool, a.config_id).await?;
    let mut results = [
        telemetry::ConfigReconcileResult {
            rotated_order: 0,
            config: config_a,
            result: Err(WarmPoolError::WorkerPanicked("slot-counts".into())),
            deferred: None,
        },
        telemetry::ConfigReconcileResult {
            rotated_order: 1,
            config: config_b,
            result: Ok(summary_b),
            deferred: deferred_b,
        },
    ];

    reconciler
        .finalize_pass_creates(&mut results, &snapshot)
        .await?;

    assert!(snapshot.is_budget_incomplete());
    let [_, entry_b] = results;
    let summary_b = entry_b.result?;
    assert_eq!(
        (
            summary_b.deleted_unlabeled_node_slots,
            summary_b.created_slots
        ),
        (0, 0)
    );
    assert!(deleted_pods.lock().unwrap().is_empty());
    assert!(created_pods.lock().unwrap().is_empty());
    assert!(b.open_ids().await?.contains(&b_old.id));
    Ok(())
}

/// Puts `kubernetes_pool_slots` behind a view of the same name that fails
/// any read reaching a row of `config_id`; reads and writes of other
/// configs' rows by their config or slot id still work.
async fn fail_slot_reads_for_config(pool: &sqlx::PgPool, config_id: Uuid) -> TestResult {
    for statement in [
        "ALTER TABLE kubernetes_pool_slots RENAME TO kubernetes_pool_slots_rows".to_owned(),
        format!(
            "CREATE FUNCTION slot_row_readable(row_config_id uuid) RETURNS boolean
             LANGUAGE plpgsql COST 10000 AS $$
             BEGIN
                 IF row_config_id = '{config_id}' THEN
                     RAISE EXCEPTION 'slot rows of config {config_id} are unreadable';
                 END IF;
                 RETURN true;
             END $$"
        ),
        "CREATE VIEW kubernetes_pool_slots AS SELECT * FROM kubernetes_pool_slots_rows
         WHERE slot_row_readable(config_id)"
            .to_owned(),
    ] {
        sqlx::query(sqlx::AssertSqlSafe(statement))
            .execute(pool)
            .await?;
    }
    Ok(())
}

/// While the config's refill is in its unschedulable-reap cooldown, its slot
/// on a long-unlabeled worker stays.
#[tokio::test]
async fn an_active_refill_cooldown_retires_nothing() -> TestResult {
    let db = pg_test_db().await?;
    let p = SeededPool::new(&db.pool, 0x7f).await?;
    set_seeded_template_policy(&p, true).await?;
    // Below target, so the pass keeps the cooldown.
    p.set_target_ready(3).await?;
    let old = p.ready("space-sbx-old", "w-old").await?;
    let cfg = pool_pod_config();
    let nodes = || {
        vec![
            wnode("w-old", false, true, OK),
            forward_rules_labeled(wnode_slots("w-new", false, true, OK, Some("8"))),
        ]
    };
    let snapshot = long_unlabeled_snapshot(nodes, &cfg);
    let (kube, deleted_pods, _) = mock_kube();
    let config = seeded_pool_config(&p.store, p.config_id).await;
    let reconciler = Reconciler {
        pod_cache: pod_cache_from([wpod("space-sbx-old", p.config_id, "w-old", true)]),
        node_store: node_store_from(nodes()),
        pod_config: cfg,
        unscheduled_warming_slot_timeout: Some(Duration::from_secs(30)),
        ..reconcile_test_reconciler(kube, p.store.clone(), db.pool.clone())
    };
    let now = Instant::now();
    let reaped = slot_lifecycle::ObserveWarmingOutcome {
        reaped_unscheduled_slots: 1,
        ..Default::default()
    };
    reconciler.record_unscheduled_reaps(&config, &reaped, true, now);
    reconciler.note_warming_slots_created(config.id);
    reconciler.record_unscheduled_reaps(&config, &reaped, true, now);

    let summary = reconciler
        .reconcile_config_at(&config, &snapshot, now)
        .await?;

    assert_eq!(
        (summary.deleted_unlabeled_node_slots, summary.created_slots),
        (0, 0)
    );
    assert!(deleted_pods.lock().unwrap().is_empty());
    assert!(p.open_ids().await?.contains(&old.id));

    let after = reconciler
        .reconcile_config_at(&config, &snapshot, now + Duration::from_secs(60))
        .await?;
    assert_eq!(
        (after.deleted_unlabeled_node_slots, after.created_slots),
        // Two creates reach the target of 3 and one replaces the retired slot.
        (1, 3),
        "after the cooldown"
    );
    Ok(())
}

/// One free labeled slot in a pass: a config that wants a create gets it
/// even when a config ahead of it in rotated order has a slot to retire.
#[tokio::test]
async fn desired_creates_win_the_last_free_slot_over_retirements() -> TestResult {
    let db = pg_test_db().await?;
    let a = SeededPool::new(&db.pool, 0x80).await?;
    let b = SeededPool::new(&db.pool, 0x81).await?;
    set_seeded_template_policy(&a, true).await?;
    set_seeded_template_policy(&b, true).await?;
    let a_old = a.ready("space-sbx-a-old", "w-old").await?;
    let cfg = pool_pod_config();
    let nodes = || {
        vec![
            wnode("w-old", false, true, OK),
            forward_rules_labeled(wnode_slots("w-new", false, true, OK, Some("1"))),
        ]
    };
    let snapshot = long_unlabeled_snapshot(nodes, &cfg);
    let (kube, deleted_pods, _) = mock_kube();
    let config_a = seeded_pool_config(&a.store, a.config_id).await;
    let config_b = seeded_pool_config(&b.store, b.config_id).await;
    let reconciler = Reconciler {
        pod_cache: pod_cache_from([wpod("space-sbx-a-old", a.config_id, "w-old", true)]),
        node_store: node_store_from(nodes()),
        pod_config: cfg,
        ..reconcile_test_reconciler(kube, a.store.clone(), db.pool.clone())
    };

    let summaries = reconcile_pass(&reconciler, &[&config_a, &config_b], &snapshot).await?;

    assert_eq!(
        (
            summaries[0].deleted_unlabeled_node_slots,
            summaries[0].created_slots
        ),
        (0, 0),
        "config with a slot to retire"
    );
    assert_eq!(summaries[1].created_slots, 1, "config that wants a create");
    assert!(deleted_pods.lock().unwrap().is_empty());
    assert!(a.open_ids().await?.contains(&a_old.id));
    Ok(())
}

/// The template's policy loses its forward rules after the config pass found
/// a slot to retire: the refill reads the policy again and retires nothing.
#[tokio::test]
async fn a_policy_that_loses_its_forward_rules_before_the_refill_retires_nothing() -> TestResult {
    let db = pg_test_db().await?;
    let p = SeededPool::new(&db.pool, 0x82).await?;
    set_seeded_template_policy(&p, true).await?;
    let old = p.ready("space-sbx-old", "w-old").await?;
    let cfg = pool_pod_config();
    let nodes = || {
        vec![
            wnode("w-old", false, true, OK),
            forward_rules_labeled(wnode_slots("w-new", false, true, OK, Some("8"))),
        ]
    };
    let snapshot = long_unlabeled_snapshot(nodes, &cfg);
    let (kube, deleted_pods, created_pods) = mock_kube();
    let config = seeded_pool_config(&p.store, p.config_id).await;
    let reconciler = Reconciler {
        pod_cache: pod_cache_from([wpod("space-sbx-old", p.config_id, "w-old", true)]),
        node_store: node_store_from(nodes()),
        pod_config: cfg,
        ..reconcile_test_reconciler(kube, p.store.clone(), db.pool.clone())
    };
    let (summary, deferred) = reconciler
        .reconcile_config_deferred(&config, &snapshot, None)
        .await?;
    assert!(
        deferred.as_ref().is_some_and(|d| d.retire.len() == 1),
        "the config pass finds the slot"
    );
    set_seeded_template_policy(&p, false).await?;
    let mut results = [telemetry::ConfigReconcileResult {
        rotated_order: 0,
        config: config.clone(),
        result: Ok(summary),
        deferred,
    }];

    reconciler
        .finalize_pass_creates(&mut results, &snapshot)
        .await?;

    let [entry] = results;
    let summary = entry.result?;
    assert_eq!(
        (summary.deleted_unlabeled_node_slots, summary.created_slots),
        (0, 0)
    );
    assert!(deleted_pods.lock().unwrap().is_empty());
    assert!(created_pods.lock().unwrap().is_empty());
    assert!(p.open_ids().await?.contains(&old.id));
    Ok(())
}

/// No worker advertises its network slots, so the labeled room is unknown:
/// the refill retires nothing, while the config's create is still made.
#[tokio::test]
async fn unknown_free_network_slots_retire_nothing_but_keep_creates() -> TestResult {
    let db = pg_test_db().await?;
    let p = SeededPool::new(&db.pool, 0x84).await?;
    set_seeded_template_policy(&p, true).await?;
    p.set_target_ready(2).await?;
    let old = p.ready("space-sbx-old", "w-old").await?;
    let cfg = pool_pod_config();
    let nodes = || {
        vec![
            wnode("w-old", false, true, OK),
            forward_rules_labeled(wnode("w-new", false, true, OK)),
        ]
    };
    let snapshot = long_unlabeled_snapshot(nodes, &cfg);
    let (kube, deleted_pods, created_pods) = mock_kube();
    let config = seeded_pool_config(&p.store, p.config_id).await;
    let reconciler = Reconciler {
        pod_cache: pod_cache_from([wpod("space-sbx-old", p.config_id, "w-old", true)]),
        node_store: node_store_from(nodes()),
        pod_config: cfg,
        ..reconcile_test_reconciler(kube, p.store.clone(), db.pool.clone())
    };

    let summaries = reconcile_pass(&reconciler, &[&config], &snapshot).await?;

    assert_eq!(
        (
            summaries[0].deleted_unlabeled_node_slots,
            summaries[0].created_slots
        ),
        (0, 1),
        "retired, created"
    );
    assert!(deleted_pods.lock().unwrap().is_empty());
    assert_eq!(created_pods.lock().unwrap().len(), 1);
    assert!(p.open_ids().await?.contains(&old.id));
    Ok(())
}

/// One free labeled network slot and an unbound Pod waiting for a node: an
/// on-demand Pod holds the slot back from a retirement, and a warm-pool Pod,
/// which the budget charges through its warming slot, doesn't.
#[tokio::test]
async fn an_unbound_on_demand_pod_holds_back_a_retirement() -> TestResult {
    let cfg = pool_pod_config();
    let nodes = || {
        vec![
            wnode("w-old", false, true, OK),
            forward_rules_labeled(wnode_slots("w-new", false, true, OK, Some("1"))),
        ]
    };
    for (fill, warm, retired) in [(0x85, false, 0), (0x86, true, 1)] {
        let case = if warm {
            "warm-pool Pod"
        } else {
            "on-demand Pod"
        };
        let db = pg_test_db().await?;
        let p = SeededPool::new(&db.pool, fill).await?;
        set_seeded_template_policy(&p, true).await?;
        p.set_target_ready(1).await?;
        let old = p.ready("space-sbx-old", "w-old").await?;
        let config_id = p.config_id;
        let pods = move || {
            let mut waiting = wpod_state("space-sbx-waiting", config_id, None, "Pending");
            if !warm {
                waiting.metadata.labels = None;
            }
            vec![wpod("space-sbx-old", config_id, "w-old", true), waiting]
        };
        let snapshot = long_unlabeled_snapshot_with_pods(nodes, pods, &cfg);
        let (kube, deleted_pods, _) = mock_kube();
        let config = seeded_pool_config(&p.store, p.config_id).await;
        let reconciler = Reconciler {
            pod_cache: pod_cache_from(pods()),
            node_store: node_store_from(nodes()),
            pod_config: cfg.clone(),
            ..reconcile_test_reconciler(kube, p.store.clone(), db.pool.clone())
        };

        let summaries = reconcile_pass(&reconciler, &[&config], &snapshot).await?;

        assert_eq!(
            summaries[0].deleted_unlabeled_node_slots, retired,
            "{case}: retired"
        );
        assert_eq!(
            deleted_pods.lock().unwrap().len(),
            retired,
            "{case}: Pods deleted"
        );
        assert_eq!(
            p.open_ids().await?.contains(&old.id),
            retired == 0,
            "{case}: old slot open"
        );
    }
    Ok(())
}
