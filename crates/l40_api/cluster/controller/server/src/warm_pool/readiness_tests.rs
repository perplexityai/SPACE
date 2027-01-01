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
    SANDBOX_POOL_SLOT_ID_KEY, environment_label_key,
};
use pplx_space_sql_locator::sql;
use pplx_space_template_model::{TemplateName, TemplateVisibility};
use time::{Duration as TimeDuration, OffsetDateTime};
use tonic::codegen::http::{Method, Request, StatusCode};

use crate::env_config::EnvConfig;

use super::node_health::{
    FORWARD_RULES_LABEL_WAIT, NodeEvictionScope, NodeHealthSnapshot, UnboundWarmingSlot,
    UnhealthyNodeReason::{self, Cordoned, NotReady},
};
use super::probe::{SbxManagerWarmSlotReadyProbe, WARM_SLOT_STARTED_PROBE_TIMEOUT};
use super::sweeps::{MoveSlot, next_move_delete};
use super::tests::{
    SPACED_WAIT_READY, TestResult, TestWorkerApi, fill_execution_metadata,
    kubernetes_json_response, pool_pod_config, pool_slot_created_at, reconcile_test_reconciler,
    running_ready_pod, seed_pool_config, seeded_pool_config, set_pool_max_warming,
};
use super::*;

pub(super) const NR: Option<&str> = Some(NODE_SERVICES_NOT_READY_VALUE);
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
    reject_posts: AtomicBool,
    /// The UID every Pod name now has: a delete for another UID conflicts.
    live_pod_uid: Mutex<Option<String>>,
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
                        if let Some(uid) = f.live_pod_uid.lock().unwrap().clone() {
                            let mut pod = Pod::default();
                            pod.metadata.uid = Some(uid);
                            return kubernetes_json_response(StatusCode::OK, &pod);
                        }
                    }
                    Err(format!("unexpected pod GET: {p}").into())
                }
                (Method::DELETE, p) if p.starts_with("/api/v1/namespaces/space/pods/") => {
                    let name: String = p.rsplit('/').next().unwrap().into();
                    del_s.lock().unwrap().push(name);
                    if let Some(f) = &faults {
                        let opts: serde_json::Value = req_json(req).await?;
                        let uid = opts["preconditions"]["uid"].as_str().map(str::to_owned);
                        f.delete_opts.lock().unwrap().push(opts);
                        let live = f.live_pod_uid.lock().unwrap().clone();
                        if live.is_some() && uid.is_some() && live != uid {
                            return kube_err(StatusCode::CONFLICT, "Conflict");
                        }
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
                    if let Some(f) = &faults
                        && f.reject_posts.load(Ordering::SeqCst)
                    {
                        let _ = req_json::<Pod>(req).await?;
                        return kube_err(StatusCode::FORBIDDEN, "Forbidden");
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
                required_node_names: None,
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

/// A forward-rules config keeps a slot on a not-ready labeled worker while
/// most labeled workers are not ready, as its refill then builds there. The
/// whole-scope share still applies, so a scope that is mostly not ready keeps
/// its slots whatever the labeled share is. Unlabeled and cordoned workers
/// are judged as they are without forward rules.
#[test]
fn not_ready_eviction_for_forward_rules_also_checks_the_labeled_share() {
    let mut cfg = pool_pod_config();
    cfg.node_services_ready_affinity = true;
    let snap = cap(
        [
            forward_rules_labeled(wnode("w-labeled", false, true, NR)),
            forward_rules_labeled(wnode("w-cordoned", true, true, OK)),
            wnode("w-plain-nr", false, true, NR),
            wnode("w-plain-1", false, true, OK),
            wnode("w-plain-2", false, true, OK),
        ],
        &cfg,
    );
    let reason = |node, rules| snap.eviction_reason(node, &cfg, true, None, None, rules);
    assert_eq!(reason("w-labeled", true), None);
    assert_eq!(reason("w-labeled", false), Some(NotReady));
    for rules in [true, false] {
        assert_eq!(reason("w-plain-nr", rules), Some(NotReady));
        assert_eq!(reason("w-cordoned", rules), Some(Cordoned));
    }

    let grouped = |mut node: Node, group: &str| {
        node.metadata
            .labels
            .get_or_insert_default()
            .insert(SANDBOX_NODE_GROUP_LABEL.into(), group.into());
        node
    };
    let scoped = cap(
        [
            grouped(
                forward_rules_labeled(wnode("a-1", false, true, NR)),
                "group-a",
            ),
            grouped(
                forward_rules_labeled(wnode("a-2", false, true, OK)),
                "group-a",
            ),
            grouped(wnode("a-3", false, true, NR), "group-a"),
            grouped(wnode("a-4", false, true, NR), "group-a"),
            grouped(wnode("b-1", false, true, OK), "group-b"),
            grouped(wnode("b-2", false, true, OK), "group-b"),
        ],
        &cfg,
    );
    let placement = mk_ng_placement("group-a", TemplateName::parse("app-runtime").unwrap());
    for rules in [true, false] {
        assert_eq!(
            scoped.eviction_reason("a-1", &cfg, true, Some(&placement), None, rules),
            None,
            "forward rules {rules}"
        );
    }
}

/// A config whose template's network policy can't be read builds no slot that
/// pass and is counted as a failed operation. Another config in the same pass
/// builds its slot.
#[tokio::test]
async fn an_unreadable_template_policy_skips_only_its_own_refill() -> TestResult {
    let db = pg_test_db().await?;
    let unreadable = SeededPool::new(&db.pool, 0x71).await?;
    let readable = SeededPool::new(&db.pool, 0x72).await?;
    for pool in [&unreadable, &readable] {
        pool.set_target_ready(1).await?;
    }
    sqlx::query(sql!(
        "UPDATE templates SET network_policy_json = '{\"version\": \"unknown\"}' WHERE name = $1"
    ))
    .bind(unreadable.tname.as_str())
    .execute(&db.pool)
    .await?;
    let (kube, _, created) = mock_kube();
    let reconciler = Reconciler {
        node_store: node_store_from([wnode_slots("w", false, true, OK, Some("4"))]),
        pod_cache: pod_cache_from([]),
        ..reconcile_test_reconciler(kube, readable.store.clone(), db.pool.clone())
    };

    let summary = reconciler.reconcile_once().await?;

    assert_eq!(summary.created_slots, 1);
    assert_eq!(created.lock().unwrap().len(), 1);
    assert_eq!(summary.failed_required_operations, 1);
    assert_eq!(unreadable.open_ids().await?.len(), 0);
    assert_eq!(readable.open_ids().await?.len(), 1);
    Ok(())
}

/// While a config's network policy can't be read, NotReady eviction keeps its
/// slot on a labeled worker when most labeled workers are not ready. Its slots
/// on unlabeled NotReady workers and on cordoned workers are evicted.
#[tokio::test]
async fn an_unreadable_template_policy_keeps_a_slot_on_a_not_ready_labeled_worker() -> TestResult {
    let db = pg_test_db().await?;
    let p = SeededPool::new(&db.pool, 0x73).await?;
    sqlx::query(sql!(
        "UPDATE templates SET network_policy_json = '{\"version\": \"unknown\"}' WHERE name = $1"
    ))
    .bind(p.tname.as_str())
    .execute(&db.pool)
    .await?;
    let labeled = p.warming("space-sbx-labeled").await?;
    let plain = p.warming("space-sbx-plain").await?;
    let cordoned = p.warming("space-sbx-cordoned").await?;
    let pod_cache = pod_cache_from([
        wpod(&labeled.pod_name, p.config_id, "w-labeled", false),
        wpod(&plain.pod_name, p.config_id, "w-plain-nr", false),
        wpod(&cordoned.pod_name, p.config_id, "w-cordoned", false),
    ]);
    let node_store = node_store_from([
        forward_rules_labeled(wnode("w-labeled", false, true, NR)),
        forward_rules_labeled(wnode("w-cordoned", true, true, OK)),
        wnode("w-plain-nr", false, true, NR),
        wnode("w-plain-1", false, true, OK),
        wnode("w-plain-2", false, true, OK),
    ]);
    let mut pod_config = pool_pod_config();
    pod_config.node_services_ready_affinity = true;
    let snapshot = NodeHealthSnapshot::capture(&node_store, &pod_cache.store, &pod_config);
    let (kube, _, _) = mock_kube();
    let reconciler = Reconciler {
        pod_cache,
        node_store,
        pod_config,
        ..reconcile_test_reconciler(kube, p.store.clone(), db.pool.clone())
    };
    p.set_target_ready(1).await?;
    let config = seeded_pool_config(&p.store, p.config_id).await;

    let summary = reconciler.reconcile_config(&config, &snapshot).await?;

    assert_eq!(p.open_ids().await?, BTreeSet::from([labeled.id]));
    assert_eq!(summary.deleted_unhealthy_node_slots, 1);
    assert_eq!(summary.deleted_cordoned_slots, 1);
    Ok(())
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
        required_node_names: None,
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
        move_creates: 0,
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

    // Production shutdown budgets: the fence that follows the abandoned POST is
    // a real Postgres transaction, which a tighter cap can cut on a loaded machine.
    sync.0.store(3, Ordering::SeqCst);
    let shut_tok = CancellationToken::new();
    let shut_rec = Reconciler {
        create_permits: Arc::new(Semaphore::new(1)),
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

/// The sweep deletes the pod of a slot whose adoption failed, then the slot
/// and its sandbox row. While the apiserver refuses the pod's delete, both
/// rows stay for the next sweep.
#[tokio::test]
async fn cleanup_pending_sweep_deletes_the_pod_before_the_slot_and_sandbox() -> TestResult {
    use pplx_space_control_plane::controllers::substrate::kubernetes::test_fixtures::{
        kube_status, scripted_kube_client, substrate_with_store_and_client,
    };
    use pplx_space_sandbox_store::k8s_executions::pool_claim::insert_first_generation;

    let db = pg_test_db().await?;
    let p = SeededPool::new(&db.pool, 0x5a).await?;
    let slot = p.ready("space-sbx-refused-g1", "w-ok").await?;
    let sandbox_id = slot.reserved_sandbox_id;
    let claim_id = Uuid::now_v7();
    let tx_db = Db::from(db.pool.clone());
    let mut tx = tx_db.begin().await?;
    WarmPoolStore::claim_ready_slot(
        &mut tx,
        p.rel_id,
        VcpuCount::try_from_u32(2)?,
        MemorySize::mib(1024)?,
        "space",
        claim_id,
        false,
    )
    .await?
    .ok_or("the ready slot is claimable")?;
    pplx_space_sandbox_test_fixtures::seed_sandbox(
        &mut tx,
        pplx_space_sandbox_test_fixtures::SandboxSeed {
            id: sandbox_id,
            managed_by: pplx_space_node_model::SubstrateKind::Kubernetes,
            ..Default::default()
        },
    )
    .await?;
    assert!(WarmPoolStore::bind_claimed_slot(&mut tx, claim_id, sandbox_id).await?);
    let mut source = WarmPoolStore::bind_source(&mut tx, claim_id, sandbox_id)
        .await?
        .ok_or("the bound slot has a pod")?;
    // Without an address the teardown has no worker to call, only the pod.
    source.pod_ip = None;
    insert_first_generation(&mut tx, sandbox_id, &source, slot.id).await?;
    assert!(WarmPoolStore::mark_claimed_slot_cleanup_pending(&mut tx, claim_id, sandbox_id).await?);
    tx.commit().await?;

    let refuse = Arc::new(AtomicBool::new(true));
    let refused = Arc::clone(&refuse);
    let (client, requests) = scripted_kube_client(move |request| {
        if request.method != Method::DELETE {
            kube_status(StatusCode::NOT_FOUND, "NotFound")
        } else if refused.load(Ordering::SeqCst) {
            kube_status(StatusCode::FORBIDDEN, "Forbidden")
        } else {
            kube_status(StatusCode::OK, "Success")
        }
    });
    let mut rec = reconcile_test_reconciler(client.clone(), p.store.clone(), db.pool.clone());
    rec.substrate = Arc::new(Substrate::from_kubernetes(substrate_with_store_and_client(
        db.pool.clone(),
        client,
    )));
    let pod_deletes = || {
        requests
            .lock()
            .unwrap()
            .iter()
            .filter(|request| {
                request.method == Method::DELETE && request.path.ends_with(&slot.pod_name)
            })
            .count()
    };
    let rows = async || -> TestResult<(usize, i64)> {
        let sandboxes = sqlx::query_scalar(sql!("SELECT COUNT(*) FROM sandboxes WHERE id = $1"))
            .bind(sandbox_id)
            .fetch_one(&db.pool)
            .await?;
        Ok((p.store.cleanup_pending_slots(10).await?.len(), sandboxes))
    };

    let summary = rec.delete_cleanup_pending_slots().await?;
    assert_eq!(summary.deleted_cleanup_pending_slots, 0);
    let refused_deletes = pod_deletes();
    assert!(refused_deletes > 0);
    assert_eq!(rows().await?, (1, 1));

    refuse.store(false, Ordering::SeqCst);
    let summary = rec.delete_cleanup_pending_slots().await?;
    assert_eq!(summary.deleted_cleanup_pending_slots, 1);
    assert!(pod_deletes() > refused_deletes);
    assert_eq!(rows().await?, (0, 0));
    Ok(())
}

/// Sets the template's policy to one with forward rules, or none, at
/// `generation`.
async fn set_seeded_template_policy(
    p: &SeededPool,
    forward_rules: bool,
    generation: i64,
) -> TestResult {
    let policy = if forward_rules {
        super::slot_policy_tests::forward_rule_policy()
    } else {
        pplx_space_net_common::NetworkPolicyV1::deny_all()
    };
    sqlx::query(sql!(
        "UPDATE templates
         SET network_policy_json = $2, network_policy_generation = $3
         WHERE name = $1"
    ))
    .bind(p.tname.as_str())
    .bind(serde_json::to_value(&policy)?)
    .bind(generation)
    .execute(&p.pool)
    .await?;
    Ok(())
}

/// Claims a ready slot of `p`'s shape on `nodes`, as the substrate does.
async fn claim_on(p: &SeededPool, nodes: &[&str]) -> TestResult<Option<String>> {
    let nodes: Vec<String> = nodes.iter().map(|node| (*node).to_owned()).collect();
    let mut tx = p.pool.begin().await?;
    let claimed = WarmPoolStore::claim_ready_slot_on_nodes(
        &mut *tx,
        p.rel_id,
        VcpuCount::try_from_u32(2)?,
        MemorySize::mib(1024)?,
        "space",
        Uuid::now_v7(),
        false,
        Some(&nodes),
    )
    .await?;
    tx.commit().await?;
    Ok(claimed.map(|slot| slot.pod_name))
}

/// Makes every read of a template's network policy fail until
/// [`make_policies_readable`].
async fn make_policies_unreadable(pool: &sqlx::PgPool) -> TestResult {
    sqlx::query(sql!(
        "ALTER TABLE templates RENAME COLUMN network_policy_json TO unread_policy"
    ))
    .execute(pool)
    .await?;
    Ok(())
}

async fn make_policies_readable(pool: &sqlx::PgPool) -> TestResult {
    sqlx::query(sql!(
        "ALTER TABLE templates RENAME COLUMN unread_policy TO network_policy_json"
    ))
    .execute(pool)
    .await?;
    Ok(())
}

/// Runs one pass over `configs` in order: each config's pass, then the
/// refills.
async fn reconcile_pass(
    reconciler: &Reconciler,
    configs: &[&PoolConfig],
    nh: &NodeHealthSnapshot,
    now: Instant,
) -> TestResult<Vec<ReconcileSummary>> {
    let mut results = Vec::new();
    for (rotated_order, config) in configs.iter().enumerate() {
        let (summary, deferred) = reconciler
            .reconcile_config_deferred(config, nh, Some(now))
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

/// One pool on `w-old` and `w-new` that a test reconciles pass by pass. The
/// Pod cache is rebuilt from the open rows before each pass, and warming rows
/// become ready only through [`Self::promote`].
struct MoveSim {
    p: SeededPool,
    target: usize,
    /// Whether `w-old` and `w-new` publish the label.
    labeled: (bool, bool),
    new_slots: &'static str,
    /// Nodes of warming slots' Pods; one not listed has no node.
    placed: BTreeMap<String, &'static str>,
    unschedulable: bool,
    /// Whether the Pods of warming slots have failed on `w-new`.
    failing: bool,
    now: Instant,
    reconciler: Reconciler,
    faults: Arc<MockKubeFaults>,
    deleted: SharedVec<String>,
}

/// What one pass deleted and created.
#[derive(Debug, PartialEq, Eq)]
struct SimPass {
    deleted: Vec<String>,
    created: usize,
    failed: usize,
}

impl MoveSim {
    /// `target` ready slots on `w-old`, forward rules in the policy, and
    /// `w-new` labeled for the whole wait.
    async fn new(pool: &sqlx::PgPool, fill: u8, target: usize) -> TestResult<Self> {
        let p = SeededPool::new(pool, fill).await?;
        set_seeded_template_policy(&p, true, 3).await?;
        p.set_target_ready(i32::try_from(target)?).await?;
        set_pool_max_warming(pool, p.config_id, 10).await?;
        for n in 0..target {
            p.ready(&format!("space-sbx-old-{n}"), "w-old").await?;
        }
        let faults = Arc::new(MockKubeFaults::default());
        let (kube, deleted, _) = mock_kube_faults(Some(Arc::clone(&faults)));
        let mut sim = Self {
            target,
            labeled: (false, true),
            new_slots: "8",
            placed: BTreeMap::new(),
            unschedulable: false,
            failing: false,
            now: Instant::now(),
            reconciler: Reconciler {
                unscheduled_warming_slot_timeout: Some(Duration::from_secs(30)),
                ..reconcile_test_reconciler(kube, p.store.clone(), pool.clone())
            },
            p,
            faults,
            deleted,
        };
        sim.snapshot(Vec::new());
        sim.now += FORWARD_RULES_LABEL_WAIT;
        Ok(sim)
    }

    fn snapshot(&self, pods: Vec<Pod>) -> NodeHealthSnapshot {
        let worker = |name: &str, labeled: bool, slots: &str| {
            let node = wnode_slots(name, false, true, OK, Some(slots));
            if labeled {
                forward_rules_labeled(node)
            } else {
                node
            }
        };
        let cfg = &self.reconciler.pod_config;
        let mut snapshot = NodeHealthSnapshot::capture(
            &node_store_from([
                worker("w-old", self.labeled.0, "8"),
                worker("w-new", self.labeled.1, self.new_slots),
            ]),
            &pod_cache_from(pods).store,
            cfg,
        );
        snapshot.record_forward_rules_labels(
            &mut self.reconciler.forward_rules_label_ages.lock().unwrap(),
            cfg,
            self.now,
        );
        snapshot
    }

    async fn open(&self) -> TestResult<Vec<PoolSlot>> {
        Ok(self.p.store.open_slots(self.p.config_id).await?)
    }

    async fn ready_count(&self) -> TestResult<usize> {
        let open = self.open().await?;
        Ok(open
            .iter()
            .filter(|slot| slot.state == PoolSlotState::Ready)
            .count())
    }

    async fn pods(&self) -> TestResult<Vec<Pod>> {
        let id = self.p.config_id;
        Ok(self
            .open()
            .await?
            .iter()
            .map(|slot| {
                let name = &slot.pod_name;
                let mut pod = match (&slot.k8s_node_name, self.placed.get(name)) {
                    (Some(node), _) => wpod(name, id, node, true),
                    (None, Some(node)) => wpod_state(name, id, Some(node), "Pending"),
                    (None, None) if self.failing => wpod_state(name, id, Some("w-new"), "Failed"),
                    (None, None) if self.unschedulable => wpod_unsched(name, id),
                    (None, None) => wpod_state(name, id, None, "Pending"),
                };
                pod.metadata
                    .annotations
                    .get_or_insert_default()
                    .insert(SANDBOX_POOL_SLOT_ID_KEY.into(), slot.id.to_string());
                pod
            })
            .collect())
    }

    /// Runs one pass, ten seconds after the last, and checks that it left at
    /// least `min(target, ready before it)` slots ready and at most two open
    /// beyond the target or what was open before.
    async fn pass(&mut self) -> TestResult<SimPass> {
        self.now += Duration::from_secs(10);
        let (open_before, ready_before) = (self.open().await?.len(), self.ready_count().await?);
        let pods = self.pods().await?;
        let snapshot = self.snapshot(pods.clone());
        self.reconciler.pod_cache = pod_cache_from(pods);
        self.deleted.lock().unwrap().clear();
        let config = seeded_pool_config(&self.p.store, self.p.config_id).await;
        let summaries = reconcile_pass(&self.reconciler, &[&config], &snapshot, self.now).await?;
        let (open, ready) = (self.open().await?.len(), self.ready_count().await?);
        assert!(
            ready >= self.target.min(ready_before),
            "{ready} ready of {ready_before}"
        );
        assert!(
            open <= (self.target + 2).max(open_before),
            "{open} open for target {}",
            self.target
        );
        Ok(SimPass {
            deleted: self.deleted.lock().unwrap().clone(),
            created: summaries[0].created_slots,
            failed: summaries[0].failed_required_operations,
        })
    }

    /// Makes up to `most` warming slots ready on `w-new`.
    async fn promote(&self, most: usize) -> TestResult {
        for slot in self
            .p
            .store
            .warming_slots(self.p.config_id)
            .await?
            .iter()
            .take(most)
        {
            let uid = format!("uid-{}", slot.pod_name);
            self.p
                .store
                .mark_slot_ready(slot.id, &uid, "127.0.0.1", "w-new")
                .await?;
        }
        Ok(())
    }

    async fn ready_on(&self, node: &str) -> TestResult<usize> {
        let open = self.open().await?;
        Ok(open
            .iter()
            .filter(|slot| slot.k8s_node_name.as_deref() == Some(node))
            .count())
    }
}

/// The slots of a forward-rules pool on an unlabeled worker move to the
/// labeled one: each pass builds up to two slots beyond the target first and
/// deletes an old slot once a replacement is ready. The pool ends with its
/// target of slots on the labeled worker and then stays as it is.
#[tokio::test]
async fn a_pool_moves_to_the_labeled_worker_replacements_first() -> TestResult {
    for (fill, target) in [(0x80, 1), (0x81, 2), (0x82, 5)] {
        let db = pg_test_db().await?;
        let mut sim = MoveSim::new(&db.pool, fill, target).await?;

        let first = sim.pass().await?;
        assert_eq!((first.deleted.len(), first.created), (0, target.min(2)));

        let mut deleted = BTreeSet::new();
        for _ in 0..3 * target {
            sim.promote(1).await?;
            deleted.extend(sim.pass().await?.deleted);
        }

        let old: BTreeSet<_> = (0..target).map(|n| format!("space-sbx-old-{n}")).collect();
        assert_eq!(deleted, old, "target {target}: only old slots are deleted");
        assert_eq!(sim.ready_on("w-new").await?, target);
        let settled = sim.pass().await?;
        assert_eq!((settled.deleted.len(), settled.created), (0, 0));
    }
    Ok(())
}

/// While no replacement can be made, no old slot is deleted: the API server
/// rejects the slot Pods, or the policy can't name the reference its Pods
/// carry. When replacements can be made again, the pool moves.
#[tokio::test]
async fn a_pool_keeps_its_slots_while_no_replacement_is_made() -> TestResult {
    for (fill, rejected) in [(0x83, true), (0x84, false)] {
        let db = pg_test_db().await?;
        let mut sim = MoveSim::new(&db.pool, fill, 2).await?;
        sim.faults.reject_posts.store(rejected, Ordering::SeqCst);
        if !rejected {
            set_seeded_template_policy(&sim.p, true, 0).await?;
        }
        for _ in 0..4 {
            let pass = sim.pass().await?;
            assert_eq!((pass.deleted.len(), pass.created), (0, 0));
            assert_eq!(sim.ready_on("w-old").await?, 2);
        }

        sim.faults.reject_posts.store(false, Ordering::SeqCst);
        set_seeded_template_policy(&sim.p, true, 3).await?;
        assert_eq!(sim.pass().await?.created, 2, "rejected {rejected}");
    }
    Ok(())
}

/// Replacements that stay unschedulable are reaped and the old slots stay.
/// Old slots, ready or warming, don't end the refill's cooldown, so
/// replacements are built again only after it.
#[tokio::test]
async fn unschedulable_replacements_are_reaped_and_keep_the_cooldown() -> TestResult {
    let db = pg_test_db().await?;
    let mut sim = MoveSim::new(&db.pool, 0x85, 2).await?;
    sim.unschedulable = true;
    for _ in 0..2 {
        assert_eq!(sim.pass().await?.created, 2);
        for slot in sim.p.store.warming_slots(sim.p.config_id).await? {
            sim.p.age_slot(slot.id, 60.0).await?;
        }
        let reap = sim.pass().await?;
        assert_eq!((reap.deleted.len(), reap.created), (2, 0));
        assert_eq!(sim.ready_on("w-old").await?, 2);
    }

    assert_eq!(sim.pass().await?.created, 0, "in the cooldown");
    let old_warming = sim.p.warming("space-sbx-old-warming").await?;
    sim.placed.insert(old_warming.pod_name, "w-old");
    let pass = sim.pass().await?;
    assert_eq!((pass.deleted.len(), pass.created), (1, 0));
    assert_eq!(sim.pass().await?.created, 2, "after the cooldown");
    Ok(())
}

/// Replacements whose Pods fail are deleted and the old slots stay. The first
/// replacements are built again on the next pass, later ones after a wait
/// that doubles up to the warming timeout.
#[tokio::test]
async fn failing_replacements_are_built_again_after_a_growing_wait() -> TestResult {
    let db = pg_test_db().await?;
    let mut sim = MoveSim::new(&db.pool, 0x91, 2).await?;
    sim.failing = true;
    let mut built_at = Vec::new();
    for pass_no in 0..60 {
        let pass = sim.pass().await?;
        assert_eq!(sim.ready_on("w-old").await?, 2);
        if pass.created > 0 {
            built_at.push(pass_no);
        }
    }
    // Passes are ten seconds apart and the first wait is thirty seconds.
    let gaps: Vec<_> = built_at.windows(2).map(|w| w[1] - w[0]).collect();
    assert_eq!(gaps, [1, 4, 7, 13, 25]);

    sim.failing = false;
    sim.now += sim.reconciler.warming_slot_timeout;
    sim.pass().await?;
    sim.promote(2).await?;
    assert_eq!(sim.pass().await?.deleted.len(), 2);
    assert_eq!(sim.ready_on("w-new").await?, 2);
    Ok(())
}

/// A slot that becomes ready ends the wait after failed replacements.
#[test]
fn a_ready_replacement_ends_the_wait_after_failed_ones() {
    let (base, cap) = (Duration::from_secs(30), Duration::from_secs(100));
    let mut backoff = super::slot_lifecycle::MoveBackoff::default();
    let now = Instant::now();
    assert!(backoff.observe(0, 1, now, base, cap));
    assert!(!backoff.observe(0, 2, now, base, cap));
    assert!(!backoff.observe(0, 0, now + base / 2, base, cap));
    assert!(backoff.observe(1, 1, now + base / 2, base, cap));
    assert!(backoff.observe(0, 1, now + base / 2, base, cap));
}

/// A forward-rules claim takes each replacement as soon as it is ready. The
/// old slots stay ready and another replacement is built.
#[tokio::test]
async fn a_claimed_replacement_leaves_the_old_slots() -> TestResult {
    let db = pg_test_db().await?;
    let mut sim = MoveSim::new(&db.pool, 0x86, 2).await?;
    assert_eq!(sim.pass().await?.created, 2);
    for _ in 0..4 {
        sim.promote(1).await?;
        assert!(claim_on(&sim.p, &["w-new"]).await?.is_some());
        let pass = sim.pass().await?;
        assert_eq!((pass.deleted.len(), pass.created), (0, 1));
        assert_eq!(sim.ready_on("w-old").await?, 2);
    }
    Ok(())
}

/// When the policy can't be read, a pool that is over its target while its
/// slots move deletes and builds nothing, and the pass counts a failed
/// operation. The move goes on once the policy reads again.
#[tokio::test]
async fn an_unreadable_policy_pauses_the_move() -> TestResult {
    let db = pg_test_db().await?;
    let mut sim = MoveSim::new(&db.pool, 0x87, 2).await?;
    assert_eq!(sim.pass().await?.created, 2);
    sim.promote(2).await?;
    make_policies_unreadable(&db.pool).await?;
    for _ in 0..2 {
        assert_eq!(
            sim.pass().await?,
            SimPass {
                deleted: Vec::new(),
                created: 0,
                failed: 1
            }
        );
    }

    make_policies_readable(&db.pool).await?;
    let pass = sim.pass().await?;
    assert_eq!((pass.deleted.len(), pass.failed), (2, 0));
    assert_eq!(sim.ready_on("w-new").await?, 2);
    Ok(())
}

/// Replacements are warming when either every worker has the label or none
/// does. The pool goes back to its target and builds nothing more. With the
/// labels changing on every pass after that, it neither builds nor deletes.
#[tokio::test]
async fn a_pool_settles_at_its_target_when_the_labels_change() -> TestResult {
    for (fill, labeled) in [(0x88, (true, true)), (0x89, (false, false))] {
        let db = pg_test_db().await?;
        let mut sim = MoveSim::new(&db.pool, fill, 2).await?;
        assert_eq!(sim.pass().await?.created, 2);
        for slot in sim.open().await? {
            if slot.state == PoolSlotState::Warming {
                sim.placed.insert(slot.pod_name, "w-new");
            }
        }

        sim.labeled = labeled;
        let trim = sim.pass().await?;
        assert_eq!((trim.deleted.len(), trim.created), (2, 0), "{labeled:?}");
        assert_eq!(sim.ready_on("w-old").await?, 2);

        for on in [true, false].into_iter().cycle().take(80) {
            sim.labeled = if labeled.0 { (on, true) } else { (false, on) };
            let pass = sim.pass().await?;
            assert_eq!((pass.deleted.len(), pass.created), (0, 0), "{labeled:?}");
        }
    }
    Ok(())
}

/// With no labeled worker left, a forward-rules pool over its target deletes
/// its warming slots before a ready one, though the ready one is newer.
#[tokio::test]
async fn an_unlabeled_pool_deletes_warming_slots_before_ready_ones() -> TestResult {
    let db = pg_test_db().await?;
    let mut sim = MoveSim::new(&db.pool, 0x8a, 2).await?;
    sim.pass().await?;
    sim.promote(1).await?;
    assert_eq!(sim.pass().await?.deleted.len(), 1);
    assert_eq!((sim.open().await?.len(), sim.ready_count().await?), (3, 2));

    for slot in sim.p.store.warming_slots(sim.p.config_id).await? {
        sim.placed.insert(slot.pod_name, "w-new");
    }
    sim.labeled = (false, false);
    assert_eq!(sim.pass().await?.deleted.len(), 1);
    assert_eq!(sim.ready_count().await?, 2);
    Ok(())
}

/// A config with no forward rules, or with no slot on an unlabeled worker,
/// deletes its warming slots and then its newest ready ones, and builds
/// nothing. The second doesn't read the policy for it. A pool at its target
/// ends its refill cooldown.
#[tokio::test]
async fn a_pool_that_does_not_move_keeps_its_sweep_order_and_cooldown() -> TestResult {
    for (fill, forward_rules, labeled) in [(0x8b, false, (false, true)), (0x8c, true, (true, true))]
    {
        let db = pg_test_db().await?;
        let mut sim = MoveSim::new(&db.pool, fill, 2).await?;
        set_seeded_template_policy(&sim.p, forward_rules, 3).await?;
        sim.labeled = labeled;
        for (name, node) in [("space-sbx-a", "w-new"), ("space-sbx-b", "w-old")] {
            sim.p.ready(name, node).await?;
        }
        let warming = sim.p.warming("space-sbx-c").await?;
        sim.placed.insert(warming.pod_name, "w-new");
        let config = seeded_pool_config(&sim.p.store, sim.p.config_id).await;
        let reaped = slot_lifecycle::ObserveWarmingOutcome {
            reaped_unscheduled_slots: 1,
            ..Default::default()
        };
        sim.reconciler
            .record_unscheduled_reaps(&config, &reaped, true, sim.now);
        sim.reconciler.note_warming_slots_created(config.id);
        sim.reconciler
            .record_unscheduled_reaps(&config, &reaped, true, sim.now);

        if forward_rules {
            make_policies_unreadable(&db.pool).await?;
        }
        let pass = sim.pass().await?;
        if forward_rules {
            make_policies_readable(&db.pool).await?;
        }

        assert_eq!(
            pass,
            SimPass {
                deleted: ["space-sbx-c", "space-sbx-b", "space-sbx-a"]
                    .map(str::to_owned)
                    .to_vec(),
                created: 0,
                failed: 0
            },
            "forward rules {forward_rules}"
        );
        sim.p.clear_open().await?;
        assert_eq!(sim.pass().await?.created, 2, "the cooldown ended");
    }
    Ok(())
}

/// Replacements take only network slots left after every config's creates, on
/// workers whose free slots are known: a config ahead in the order builds
/// none when the next one needs the last free slot, or when the workers don't
/// report their slots.
#[tokio::test]
async fn creates_to_the_target_come_before_replacements() -> TestResult {
    for (fill, slots, expected) in [
        (0x8d, Some("1"), (0, 1)),
        (0x8f, Some("2"), (1, 1)),
        (0x91, None, (0, 1)),
    ] {
        let db = pg_test_db().await?;
        let sim = MoveSim::new(&db.pool, fill, 1).await?;
        let other = SeededPool::new(&db.pool, fill + 1).await?;
        set_seeded_template_policy(&other, true, 3).await?;
        other.set_target_ready(1).await?;
        let nodes = [
            wnode("w-old", false, true, OK),
            forward_rules_labeled(wnode_slots("w-new", false, true, OK, slots)),
        ];
        let pods = pod_cache_from(sim.pods().await?);
        let cfg = &sim.reconciler.pod_config;
        let mut snapshot = NodeHealthSnapshot::capture(&node_store_from(nodes), &pods.store, cfg);
        snapshot.record_forward_rules_labels(
            &mut sim.reconciler.forward_rules_label_ages.lock().unwrap(),
            cfg,
            sim.now,
        );
        let reconciler = Reconciler {
            pod_cache: pods,
            ..sim.reconciler
        };
        let moving = seeded_pool_config(&sim.p.store, sim.p.config_id).await;
        let filling = seeded_pool_config(&other.store, other.config_id).await;

        let summaries =
            reconcile_pass(&reconciler, &[&moving, &filling], &snapshot, sim.now).await?;

        assert_eq!(
            (summaries[0].created_slots, summaries[1].created_slots),
            expected,
            "{slots:?} free slots"
        );
    }
    Ok(())
}

/// The policy loses its forward rules between the config's pass and the
/// refill, which then builds no replacement.
#[tokio::test]
async fn a_policy_without_forward_rules_at_the_refill_builds_no_replacement() -> TestResult {
    let db = pg_test_db().await?;
    let mut sim = MoveSim::new(&db.pool, 0x93, 1).await?;
    let pods = sim.pods().await?;
    let snapshot = sim.snapshot(pods.clone());
    sim.reconciler.pod_cache = pod_cache_from(pods);
    let config = seeded_pool_config(&sim.p.store, sim.p.config_id).await;
    let (summary, deferred) = sim
        .reconciler
        .reconcile_config_deferred(&config, &snapshot, None)
        .await?;
    assert!(deferred.as_ref().is_some_and(|d| d.move_creates == 1));
    set_seeded_template_policy(&sim.p, false, 4).await?;
    let mut results = [telemetry::ConfigReconcileResult {
        rotated_order: 0,
        config,
        result: Ok(summary),
        deferred,
    }];

    sim.reconciler
        .finalize_pass_creates(&mut results, &snapshot)
        .await?;

    let [entry] = results;
    assert_eq!(entry.result?.created_slots, 0);
    Ok(())
}

/// The slots held back from replacements cover a Pod outside the warm pool
/// that had no node when the budget was initialized, whether or not it has
/// one now, and one created since. A Pod with a node at that time, and a
/// warm-pool Pod, hold nothing back.
#[test]
fn replacements_leave_room_for_pods_outside_the_warm_pool() {
    let cfg = pool_pod_config();
    let config_id = Uuid::now_v7();
    let other = |name: &str, node: Option<&str>| {
        let mut pod = wpod_state(name, config_id, node, "Pending");
        pod.metadata.labels = None;
        pod
    };
    type Change = (&'static str, Vec<Pod>, Vec<Pod>, usize);
    let cases: Vec<Change> = vec![
        ("no Pods", vec![], vec![], 3),
        ("no node", vec![other("a", None)], vec![], 2),
        (
            "gained a node since",
            vec![other("a", None)],
            vec![other("a", Some("w"))],
            2,
        ),
        ("created since", vec![], vec![other("a", None)], 2),
        (
            "created with a node since",
            vec![],
            vec![other("a", Some("w"))],
            2,
        ),
        (
            "one of each",
            vec![other("a", None)],
            vec![other("a", Some("w")), other("b", None)],
            1,
        ),
        (
            "had a node",
            vec![other("a", Some("w"))],
            vec![other("a", Some("w"))],
            2,
        ),
        (
            "warm-pool Pod",
            vec![wpod_state("a", config_id, None, "Pending")],
            vec![],
            3,
        ),
    ];
    for (case, at_first, since, expected) in cases {
        let (store, mut writer) = reflector::store::<SandboxPodView>();
        writer.apply_watcher_event(&Event::Init);
        for pod in at_first {
            writer.apply_watcher_event(&Event::InitApply(SandboxPodView::from(pod)));
        }
        writer.apply_watcher_event(&Event::InitDone);
        let mut ages = ForwardRulesLabelAges::default();
        let start = Instant::now();
        let nodes = || {
            node_store_from([forward_rules_labeled(wnode_slots(
                "w",
                false,
                true,
                OK,
                Some("3"),
            ))])
        };
        NodeHealthSnapshot::capture(&nodes(), &store, &cfg)
            .record_forward_rules_labels(&mut ages, &cfg, start);
        let mut snapshot = NodeHealthSnapshot::capture(&nodes(), &store, &cfg);
        snapshot.record_forward_rules_labels(&mut ages, &cfg, start + FORWARD_RULES_LABEL_WAIT);
        snapshot.reserve_slot_budget(0, &cfg, None, None, true);
        for pod in since {
            writer.apply_watcher_event(&Event::Apply(SandboxPodView::from(pod)));
        }

        assert_eq!(
            snapshot.reserve_move_budget(5, &cfg, None, None).granted,
            expected,
            "{case}"
        );
    }
}

/// The Pod's name was taken by a Pod with another UID before the sweep's
/// delete. The delete asks for the slot's UID, so the other Pod stays, and
/// the slot's row is removed.
#[tokio::test]
async fn the_move_deletes_only_the_slots_own_pod() -> TestResult {
    let db = pg_test_db().await?;
    let mut sim = MoveSim::new(&db.pool, 0x94, 1).await?;
    sim.pass().await?;
    sim.promote(1).await?;
    *sim.faults.live_pod_uid.lock().unwrap() = Some("uid-other".into());

    let pass = sim.pass().await?;

    assert_eq!((pass.deleted.len(), pass.failed), (1, 0));
    assert_eq!(
        sim.faults.delete_opts.lock().unwrap()[0]["preconditions"]["uid"],
        "uid-space-sbx-old-0"
    );
    assert_eq!(sim.faults.pod_gets.lock().unwrap().len(), 1);
    let rows: i64 = sqlx::query_scalar(sql!(
        "SELECT COUNT(*) FROM kubernetes_pool_slots WHERE pod_name = $1"
    ))
    .bind("space-sbx-old-0")
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(rows, 0);
    Ok(())
}

/// The pool's open slots as the sweep reads them, with `w-old` unlabeled.
async fn move_slots(sim: &MoveSim) -> TestResult<Vec<MoveSlot>> {
    Ok(sim
        .open()
        .await?
        .into_iter()
        .map(|slot| MoveSlot {
            old: slot.k8s_node_name.as_deref() == Some("w-old"),
            long_old: false,
            uid: slot.pod_uid.clone(),
            pod_slot_id_mismatch: false,
            slot,
        })
        .collect())
}

/// A slot claimed after the sweep read the open slots keeps its row and Pod,
/// and counts as gone: the sweep deletes no other ready slot in its place.
#[tokio::test]
async fn a_slot_claimed_before_the_fence_is_not_deleted() -> TestResult {
    let db = pg_test_db().await?;
    let mut sim = MoveSim::new(&db.pool, 0x95, 2).await?;
    sim.pass().await?;
    sim.promote(1).await?;
    let slots = move_slots(&sim).await?;
    let (picked, _) = next_move_delete(&slots, 2, true).expect("one slot is spare");
    let picked = slots[picked].slot.clone();
    sqlx::query(sql!(
        "UPDATE kubernetes_pool_slots
         SET state = 'claimed', claim_id = $2, claimed_at = NOW()
         WHERE id = $1"
    ))
    .bind(picked.id)
    .bind(Uuid::now_v7())
    .execute(&db.pool)
    .await?;
    let config = seeded_pool_config(&sim.p.store, sim.p.config_id).await;

    let summary = sim
        .reconciler
        .delete_excess_in_move(&config, slots, 2, true)
        .await?;

    assert_eq!(summary.deleted_excess_slots, 0);
    assert!(sim.deleted.lock().unwrap().is_empty());
    assert_eq!(sim.ready_count().await?, 2);
    Ok(())
}

/// The policy is read again before each delete after the first, and the sweep
/// stops when it no longer has forward rules.
#[tokio::test]
async fn the_move_stops_deleting_when_the_policy_loses_its_forward_rules() -> TestResult {
    let db = pg_test_db().await?;
    let mut sim = MoveSim::new(&db.pool, 0x97, 2).await?;
    sim.pass().await?;
    sim.promote(2).await?;
    let config = seeded_pool_config(&sim.p.store, sim.p.config_id).await;
    let slots = move_slots(&sim).await?;
    set_seeded_template_policy(&sim.p, false, 4).await?;

    let summary = sim
        .reconciler
        .delete_excess_in_move(&config, slots, 2, true)
        .await?;

    assert_eq!(summary.deleted_excess_slots, 1);
    assert_eq!(sim.ready_count().await?, 3);
    Ok(())
}

/// A delete that fails counts as a failed operation, and its slot is no
/// longer open. The next passes finish the move without going below the
/// target.
#[tokio::test]
async fn the_move_goes_on_after_a_failed_delete() -> TestResult {
    let db = pg_test_db().await?;
    let mut sim = MoveSim::new(&db.pool, 0x96, 2).await?;
    sim.pass().await?;
    sim.promote(2).await?;
    *sim.faults.live_pod_uid.lock().unwrap() = Some("uid-space-sbx-old-1".into());
    sim.faults
        .conflict_delete_once
        .store(true, Ordering::SeqCst);

    let failed = sim.pass().await?;
    assert_eq!((failed.deleted.len(), failed.failed), (1, 1));
    assert_eq!(sim.ready_count().await?, 3);

    *sim.faults.live_pod_uid.lock().unwrap() = None;
    let second = sim.pass().await?;
    assert_eq!((second.deleted.len(), second.failed), (1, 0));
    assert_eq!(sim.ready_on("w-new").await?, 2);
    Ok(())
}

/// The order the move deletes in, by which slots are old and ready. Slots are
/// listed oldest first; `-` marks one whose Pod UID isn't known.
#[test]
fn the_move_deletes_old_and_warming_slots_first() {
    let slots = |spec: &str| -> Vec<MoveSlot> {
        spec.split_whitespace()
            .map(|kind| {
                let mut slot = pool_slot_created_at(OffsetDateTime::now_utc());
                slot.state = if kind.contains('r') {
                    PoolSlotState::Ready
                } else {
                    PoolSlotState::Warming
                };
                MoveSlot {
                    slot,
                    old: kind.starts_with('o'),
                    long_old: false,
                    uid: (!kind.ends_with('-')).then(|| "uid".to_owned()),
                    pod_slot_id_mismatch: false,
                }
            })
            .collect()
    };
    for (spec, target, labeled, expected) in [
        ("or or nw nw", 2, true, None),
        ("or or nw nw nw", 2, true, Some(4)),
        ("or or nr nw", 2, true, Some(1)),
        ("or nr nw nw", 2, true, Some(3)),
        ("or nr ow nw", 2, true, Some(2)),
        ("or ow ow nr", 2, true, Some(2)),
        ("or ow ow- nr", 2, true, Some(1)),
        ("ow ow-", 1, true, None),
        ("or nr nr", 2, true, Some(0)),
        ("nr nr nr", 2, true, Some(2)),
        ("or or nw nw", 2, false, Some(3)),
        ("or or", 2, true, None),
    ] {
        assert_eq!(
            next_move_delete(&slots(spec), target, labeled).map(|(idx, _)| idx),
            expected,
            "{spec}, target {target}, labeled worker {labeled}"
        );
    }
}

/// The wait for a worker with or without the label starts over when the label
/// changes, when a pass does not see the node, and when the node has a new
/// UID.
#[test]
fn the_label_wait_starts_over_when_the_worker_changes() {
    let cfg = pool_pod_config();
    let wait = FORWARD_RULES_LABEL_WAIT;
    let worker = |uid: &str, labeled: bool| {
        let mut node = wnode("w", false, true, OK);
        node.metadata.uid = Some(uid.into());
        if labeled {
            forward_rules_labeled(node)
        } else {
            node
        }
    };
    type Between = fn(&dyn Fn(&str, bool) -> Node) -> Vec<Node>;
    let cases: [(&str, Between, bool); 4] = [
        (
            "seen on every pass",
            |worker| vec![worker("u1", false)],
            true,
        ),
        ("labeled between", |worker| vec![worker("u1", true)], false),
        ("not seen between", |_| vec![], false),
        (
            "another UID between",
            |worker| vec![worker("u2", false)],
            false,
        ),
    ];
    for (case, between, expected) in cases {
        let start = Instant::now();
        let mut ages = ForwardRulesLabelAges::default();
        let mut long = |nodes: Vec<Node>, at: Instant| {
            let mut snapshot = cap(nodes, &cfg);
            snapshot.record_forward_rules_labels(&mut ages, &cfg, at);
            snapshot.is_long_unlabeled_worker("w")
        };
        assert!(!long(vec![worker("u1", false)], start));
        assert!(!long(between(&worker), start + wait / 2));
        assert_eq!(
            long(vec![worker("u1", false)], start + wait),
            expected,
            "{case}"
        );
        assert!(long(vec![worker("u1", false)], start + 2 * wait), "{case}");
    }
}

/// A concurrent claim or `FOR UPDATE` lock on another ready slot prevents
/// `delete_excess_in_move` from fencing a ready slot and dropping below the
/// ready floor, even when the sweep's snapshot saw spare ready capacity.
#[tokio::test]
async fn concurrent_claim_or_lock_prevents_move_delete_below_ready_floor() -> TestResult {
    let db = pg_test_db().await?;
    let mut sim = MoveSim::new(&db.pool, 0x98, 2).await?;
    sim.pass().await?;
    sim.promote(1).await?;
    let slots = move_slots(&sim).await?;
    let (picked_idx, _) = next_move_delete(&slots, 2, true).expect("one spare ready slot");
    let picked_id = slots[picked_idx].slot.id;
    let other_ready_id = slots
        .iter()
        .find(|slot| slot.slot.state == PoolSlotState::Ready && slot.slot.id != picked_id)
        .expect("another ready slot")
        .slot
        .id;
    let config = seeded_pool_config(&sim.p.store, sim.p.config_id).await;

    // Hold a `FOR UPDATE` lock on another ready slot (simulating an in-flight
    // claim) so only one unlocked other ready slot remains (< target 2).
    let mut lock_tx = db.pool.begin().await?;
    let locked: Uuid = sqlx::query_scalar(sql!(
        "SELECT id FROM kubernetes_pool_slots WHERE id = $1 FOR UPDATE"
    ))
    .bind(other_ready_id)
    .fetch_one(&mut *lock_tx)
    .await?;
    assert_eq!(locked, other_ready_id);

    let summary_locked = sim
        .reconciler
        .delete_excess_in_move(&config, slots.clone(), 2, true)
        .await?;
    assert_eq!(summary_locked.deleted_excess_slots, 0);
    assert!(sim.deleted.lock().unwrap().is_empty());
    lock_tx.rollback().await?;
    assert_eq!(sim.ready_count().await?, 3);

    // Now commit a concurrent claim on `other_ready_id` so only two ready rows
    // remain in Postgres while the stale snapshot still lists three.
    sqlx::query(sql!(
        "UPDATE kubernetes_pool_slots
         SET state = 'claimed', claim_id = $2, claimed_at = NOW()
         WHERE id = $1"
    ))
    .bind(other_ready_id)
    .bind(Uuid::now_v7())
    .execute(&db.pool)
    .await?;

    let summary_claimed = sim
        .reconciler
        .delete_excess_in_move(&config, slots, 2, true)
        .await?;
    assert_eq!(summary_claimed.deleted_excess_slots, 0);
    assert!(sim.deleted.lock().unwrap().is_empty());
    assert_eq!(sim.ready_count().await?, 2);
    Ok(())
}

/// A warming slot's cached Pod lookup matches `PoolSlotId`, so a Pod with a
/// mismatched `PoolSlotId` is neither matched nor fenced. When `PoolSlotId`
/// matches, fencing persists the Pod UID atomically on the slot row so a
/// subsequent stale-claim reap still deletes with that UID precondition.
#[tokio::test]
async fn warming_move_delete_checks_pool_slot_id_and_persists_uid_atomically() -> TestResult {
    let db = pg_test_db().await?;
    let p = SeededPool::new(&db.pool, 0x99).await?;
    set_seeded_template_policy(&p, true, 3).await?;
    p.set_target_ready(1).await?;
    let ready = p.ready("space-sbx-ready-0", "w-old").await?;
    let warming = p.warming("space-sbx-warming-0").await?;
    let config = seeded_pool_config(&p.store, p.config_id).await;

    let faults = Arc::new(MockKubeFaults::default());
    let (kube, deleted, _) = mock_kube_faults(Some(Arc::clone(&faults)));
    let mut reconciler = reconcile_test_reconciler(kube, p.store.clone(), db.pool.clone());

    let cfg = &reconciler.pod_config;
    let nodes = node_store_from([
        wnode_slots("w-old", false, true, OK, Some("8")),
        forward_rules_labeled(wnode_slots("w-new", false, true, OK, Some("8"))),
    ]);

    let make_pods = |warming_slot_id: Uuid, warming_uid: &str| {
        let mut ready_pod = wpod(&ready.pod_name, p.config_id, "w-old", true);
        ready_pod
            .metadata
            .annotations
            .get_or_insert_default()
            .insert(SANDBOX_POOL_SLOT_ID_KEY.into(), ready.id.to_string());
        let mut warming_pod = wpod_state(&warming.pod_name, p.config_id, Some("w-old"), "Pending");
        warming_pod.metadata.uid = Some(warming_uid.into());
        warming_pod
            .metadata
            .annotations
            .get_or_insert_default()
            .insert(SANDBOX_POOL_SLOT_ID_KEY.into(), warming_slot_id.to_string());
        vec![ready_pod, warming_pod]
    };

    let now = Instant::now();
    // Part A: Pod has the right name/config/role but a mismatched PoolSlotId.
    let mismatched_pods = make_pods(Uuid::now_v7(), "uid-mismatched-slot");
    reconciler.pod_cache = pod_cache_from(mismatched_pods.clone());
    let mut snapshot = NodeHealthSnapshot::capture(&nodes, &reconciler.pod_cache.store, cfg);
    snapshot.record_forward_rules_labels(
        &mut reconciler.forward_rules_label_ages.lock().unwrap(),
        cfg,
        now,
    );
    let mut moving = false;
    let summary = reconciler
        .delete_excess_open_slots(&config, Some(None), &snapshot, &mut moving)
        .await?;
    assert_eq!(summary.deleted_excess_slots, 0);
    assert!(deleted.lock().unwrap().is_empty());
    let (state, pod_uid): (String, Option<String>) = sqlx::query_as(sql!(
        "SELECT state, pod_uid FROM kubernetes_pool_slots WHERE id = $1"
    ))
    .bind(warming.id)
    .fetch_one(&db.pool)
    .await?;
    assert_eq!((state.as_str(), pod_uid.as_deref()), ("warming", None));

    // Part B: Pod has the matching PoolSlotId. Make DELETE fail with a 409
    // while the same UID is still live so the slot stays fenced in `claimed`
    // and we can inspect the persisted `pod_uid`.
    let matching_pods = make_pods(warming.id, "uid-matching-warming");
    reconciler.pod_cache = pod_cache_from(matching_pods.clone());
    let mut snapshot = NodeHealthSnapshot::capture(&nodes, &reconciler.pod_cache.store, cfg);
    snapshot.record_forward_rules_labels(
        &mut reconciler.forward_rules_label_ages.lock().unwrap(),
        cfg,
        now,
    );
    *faults.live_pod_uid.lock().unwrap() = Some("uid-matching-warming".into());
    faults.conflict_delete_once.store(true, Ordering::SeqCst);

    let err = reconciler
        .delete_excess_open_slots(&config, Some(None), &snapshot, &mut moving)
        .await;
    assert!(err.is_err(), "expected failed delete to leave slot fenced");

    let (state, pod_uid): (String, Option<String>) = sqlx::query_as(sql!(
        "SELECT state, pod_uid FROM kubernetes_pool_slots WHERE id = $1"
    ))
    .bind(warming.id)
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(
        (state.as_str(), pod_uid.as_deref()),
        ("claimed", Some("uid-matching-warming"))
    );
    Ok(())
}

/// Move-created Pods must carry required `matchFields` on `metadata.name`
/// (one ORed `NodeSelectorTerm` per settled worker, each preserving existing
/// `match_expressions` and excluding newly-labeled unsettled workers), while
/// ordinary refill Pods keep normal placement.
#[tokio::test]
async fn move_created_slots_require_settled_workers() -> TestResult {
    let db = pg_test_db().await?;
    let p = SeededPool::new(&db.pool, 0x9a).await?;
    set_seeded_template_policy(&p, true, 3).await?;
    p.set_target_ready(2).await?;
    set_pool_max_warming(&db.pool, p.config_id, 10).await?;
    p.ready("space-sbx-old-0", "w-old").await?;
    p.ready("space-sbx-old-1", "w-old").await?;

    let (kube, _, created) = mock_kube();
    let mut reconciler = reconcile_test_reconciler(kube, p.store.clone(), db.pool.clone());
    let cfg = &reconciler.pod_config;
    let start = Instant::now();

    // First pass at `start`: `w-settled-a` and `w-settled-b` are labeled,
    // `w-fresh` is not yet labeled.
    let initial_nodes = node_store_from([
        wnode_slots("w-old", false, true, OK, Some("8")),
        forward_rules_labeled(wnode_slots("w-settled-a", false, true, OK, Some("4"))),
        forward_rules_labeled(wnode_slots("w-settled-b", false, true, OK, Some("4"))),
        wnode_slots("w-fresh", false, true, OK, Some("4")),
    ]);
    NodeHealthSnapshot::capture(&initial_nodes, &reconciler.pod_cache.store, cfg)
        .record_forward_rules_labels(
            &mut reconciler.forward_rules_label_ages.lock().unwrap(),
            cfg,
            start,
        );

    // After `FORWARD_RULES_LABEL_WAIT`: `w-settled-a` and `w-settled-b` are
    // settled and `w-fresh` has just been labeled (unsettled).
    let now = start + FORWARD_RULES_LABEL_WAIT;
    let later_nodes = node_store_from([
        wnode_slots("w-old", false, true, OK, Some("8")),
        forward_rules_labeled(wnode_slots("w-settled-a", false, true, OK, Some("4"))),
        forward_rules_labeled(wnode_slots("w-settled-b", false, true, OK, Some("4"))),
        forward_rules_labeled(wnode_slots("w-fresh", false, true, OK, Some("4"))),
    ]);
    let open = p.store.open_slots(p.config_id).await?;
    let pods: Vec<Pod> = open
        .iter()
        .map(|slot| {
            let mut pod = wpod(&slot.pod_name, p.config_id, "w-old", true);
            pod.metadata
                .annotations
                .get_or_insert_default()
                .insert(SANDBOX_POOL_SLOT_ID_KEY.into(), slot.id.to_string());
            pod
        })
        .collect();
    reconciler.pod_cache = pod_cache_from(pods);
    let mut snapshot = NodeHealthSnapshot::capture(&later_nodes, &reconciler.pod_cache.store, cfg);
    snapshot.record_forward_rules_labels(
        &mut reconciler.forward_rules_label_ages.lock().unwrap(),
        cfg,
        now,
    );

    let config = seeded_pool_config(&p.store, p.config_id).await;
    let summaries = reconcile_pass(&reconciler, &[&config], &snapshot, now).await?;
    assert_eq!(summaries[0].created_slots, 2);

    fn required_terms(pod: &Pod) -> &[k8s_openapi::api::core::v1::NodeSelectorTerm] {
        pod.spec
            .as_ref()
            .and_then(|s| s.affinity.as_ref())
            .and_then(|a| a.node_affinity.as_ref())
            .and_then(|na| {
                na.required_during_scheduling_ignored_during_execution
                    .as_ref()
            })
            .map(|req| req.node_selector_terms.as_slice())
            .unwrap_or(&[])
    }
    let metadata_name_terms = |pod: &Pod| -> Vec<Vec<String>> {
        required_terms(pod)
            .iter()
            .map(|term| {
                term.match_fields
                    .iter()
                    .flatten()
                    .filter(|expr| expr.key == "metadata.name" && expr.operator == "In")
                    .flat_map(|expr| expr.values.iter().flatten().cloned())
                    .collect()
            })
            .collect()
    };

    let move_pods = created.lock().unwrap().clone();
    assert_eq!(move_pods.len(), 2);
    for pod in &move_pods {
        let terms = required_terms(pod);
        assert_eq!(
            metadata_name_terms(pod),
            vec![
                vec!["w-settled-a".to_string()],
                vec!["w-settled-b".to_string()],
            ],
            "move-created Pod must emit one ORed metadata.name matchFields term per settled worker"
        );
        for term in terms {
            let exprs = term.match_expressions.as_deref().unwrap_or(&[]);
            assert!(
                !exprs.is_empty(),
                "each ORed term must preserve existing match_expressions"
            );
            assert!(
                exprs.iter().all(|e| e.key != "kubernetes.io/hostname"),
                "move-created Pod should match metadata.name via matchFields, not kubernetes.io/hostname"
            );
        }
        assert_eq!(
            terms[0].match_expressions, terms[1].match_expressions,
            "all ORed settled-worker terms must preserve identical match_expressions"
        );
    }

    // Mixed pass (target raised to 5 while 4 open and 2 old): creates 1
    // ordinary refill Pod (no metadata.name matchFields restriction) and 2 move
    // Pods (restricted to `w-settled-a` and `w-settled-b`).
    created.lock().unwrap().clear();
    p.set_target_ready(5).await?;
    let config = seeded_pool_config(&p.store, p.config_id).await;
    let mut snapshot = NodeHealthSnapshot::capture(&later_nodes, &reconciler.pod_cache.store, cfg);
    snapshot.record_forward_rules_labels(
        &mut reconciler.forward_rules_label_ages.lock().unwrap(),
        cfg,
        now + Duration::from_secs(10),
    );
    let summaries = reconcile_pass(
        &reconciler,
        &[&config],
        &snapshot,
        now + Duration::from_secs(10),
    )
    .await?;
    assert_eq!(summaries[0].created_slots, 3);
    let mixed_pods = created.lock().unwrap().clone();
    assert_eq!(mixed_pods.len(), 3);
    let unrestricted: Vec<&Pod> = mixed_pods
        .iter()
        .filter(|pod| metadata_name_terms(pod) == vec![Vec::<String>::new()])
        .collect();
    let settled_only: Vec<&Pod> = mixed_pods
        .iter()
        .filter(|pod| {
            metadata_name_terms(pod)
                == vec![
                    vec!["w-settled-a".to_string()],
                    vec!["w-settled-b".to_string()],
                ]
        })
        .collect();
    assert_eq!(
        (unrestricted.len(), settled_only.len()),
        (1, 2),
        "ordinary refill keeps normal placement while move creates stay restricted to settled workers"
    );
    assert_eq!(
        required_terms(unrestricted[0])[0].match_expressions,
        required_terms(settled_only[0])[0].match_expressions,
        "move-created terms must preserve the exact match_expressions of ordinary refill Pods"
    );
    Ok(())
}

/// When placement resolution fails with `NoCompatibleNodeGroup`, a shrinking
/// forward-rules pool still trims excess slots with UID-safe deletes while
/// building no new slots.
#[tokio::test]
async fn no_compatible_node_group_trims_excess_slots_without_building() -> TestResult {
    let db = pg_test_db().await?;
    let mut sim = MoveSim::new(&db.pool, 0x9b, 3).await?;
    pplx_space_template_store::templates::update_visibility(
        &db.pool,
        sim.p.tname.as_str(),
        TemplateVisibility::OrgSpecific,
        None,
    )
    .await?;
    sim.target = 2;
    sim.p.set_target_ready(2).await?;
    sim.reconciler.node_group_placement =
        super::NodeGroupPlacementResolver::new(db.pool.clone(), true);

    let pass = sim.pass().await?;

    assert_eq!(pass.deleted.len(), 1);
    assert_eq!(pass.created, 0);
    assert_eq!(sim.ready_count().await?, 2);
    Ok(())
}

/// Fallback excess-slot trimming (when no slot is on an unlabeled worker) skips
/// a warming row whose cached Pod carries a different `PoolSlotId` annotation,
/// and fences + deletes a matched excess slot with its exact UID precondition.
#[tokio::test]
async fn fallback_excess_trim_skips_mismatched_slot_id_and_sends_uid_precondition() -> TestResult {
    let db = pg_test_db().await?;
    let p = SeededPool::new(&db.pool, 0x9c).await?;
    p.set_target_ready(1).await?;
    set_pool_max_warming(&db.pool, p.config_id, 4).await?;
    let ready = p.ready("pod-ready", "w-new").await?;
    let matched = p.warming("pod-match").await?;
    let mismatched = p.warming("pod-mismatch").await?;

    let mut pod_match = wpod_state(&matched.pod_name, p.config_id, Some("w-new"), "Pending");
    pod_match.metadata.uid = Some("uid-match".into());
    pod_match
        .metadata
        .annotations
        .get_or_insert_default()
        .insert(SANDBOX_POOL_SLOT_ID_KEY.into(), matched.id.to_string());

    let mut pod_mismatch = wpod_state(&mismatched.pod_name, p.config_id, Some("w-new"), "Pending");
    pod_mismatch.metadata.uid = Some("uid-other".into());
    pod_mismatch
        .metadata
        .annotations
        .get_or_insert_default()
        .insert(SANDBOX_POOL_SLOT_ID_KEY.into(), Uuid::now_v7().to_string());

    let faults = Arc::new(MockKubeFaults::default());
    let (kube, deleted, _) = mock_kube_faults(Some(Arc::clone(&faults)));
    let mut reconciler = reconcile_test_reconciler(kube, p.store.clone(), db.pool.clone());
    reconciler.pod_cache = pod_cache_from([pod_match, pod_mismatch]);
    let cfg = &reconciler.pod_config;
    let nodes = node_store_from([forward_rules_labeled(wnode_slots(
        "w-new",
        false,
        true,
        OK,
        Some("4"),
    ))]);
    let snapshot = NodeHealthSnapshot::capture(&nodes, &reconciler.pod_cache.store, cfg);
    let config = seeded_pool_config(&p.store, p.config_id).await;
    let mut moving = false;

    // Force a 409 on DELETE while `uid-match` is live so `pod-match` stays fenced
    // with its persisted UID (proving the UID precondition was passed to both the
    // fence and the DELETE).
    *faults.live_pod_uid.lock().unwrap() = Some("uid-match".into());
    faults.conflict_delete_once.store(true, Ordering::SeqCst);
    let err = reconciler
        .delete_excess_open_slots(&config, Some(None), &snapshot, &mut moving)
        .await;
    assert!(!moving);
    assert!(err.is_err(), "expected 409 delete to surface after fencing");
    assert_eq!(
        *deleted.lock().unwrap(),
        vec!["pod-match".to_owned()],
        "fallback trim must skip mismatched PoolSlotId and target only the matched slot"
    );
    assert_eq!(
        faults.delete_opts.lock().unwrap()[0]["preconditions"]["uid"],
        "uid-match",
        "fallback trim DELETE must carry the exact UID precondition"
    );

    let (match_state, match_uid): (String, Option<String>) = sqlx::query_as(sql!(
        "SELECT state, pod_uid FROM kubernetes_pool_slots WHERE id = $1"
    ))
    .bind(matched.id)
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(
        (match_state.as_str(), match_uid.as_deref()),
        ("claimed", Some("uid-match")),
        "fallback trim must persist the matched Pod UID when fencing"
    );

    let open_ids: Vec<Uuid> = p
        .store
        .open_slots(p.config_id)
        .await?
        .into_iter()
        .map(|s| s.id)
        .collect();
    assert!(open_ids.contains(&ready.id));
    assert!(open_ids.contains(&mismatched.id));
    assert!(!open_ids.contains(&matched.id));

    // Part 2: with target=1, 1 valid warming row + 1 mismatched warming row must
    // compute usable_count=1 and NOT delete the sole valid warming Pod.
    let p2 = SeededPool::new(&db.pool, 0x9e).await?;
    p2.set_target_ready(1).await?;
    set_pool_max_warming(&db.pool, p2.config_id, 4).await?;
    let valid_warming = p2.warming("pod-valid-warming").await?;
    let mismatch_warming = p2.warming("pod-mismatch-warming").await?;

    let mut pod_valid = wpod_state(
        &valid_warming.pod_name,
        p2.config_id,
        Some("w-new"),
        "Pending",
    );
    pod_valid.metadata.uid = Some("uid-valid".into());
    pod_valid
        .metadata
        .annotations
        .get_or_insert_default()
        .insert(
            SANDBOX_POOL_SLOT_ID_KEY.into(),
            valid_warming.id.to_string(),
        );
    let mut pod_mm = wpod_state(
        &mismatch_warming.pod_name,
        p2.config_id,
        Some("w-new"),
        "Pending",
    );
    pod_mm.metadata.uid = Some("uid-mm".into());
    pod_mm
        .metadata
        .annotations
        .get_or_insert_default()
        .insert(SANDBOX_POOL_SLOT_ID_KEY.into(), Uuid::now_v7().to_string());

    deleted.lock().unwrap().clear();
    faults.delete_opts.lock().unwrap().clear();
    *faults.live_pod_uid.lock().unwrap() = None;
    reconciler.pod_cache = pod_cache_from([pod_valid, pod_mm]);
    let snap2 = NodeHealthSnapshot::capture(&nodes, &reconciler.pod_cache.store, cfg);
    let cfg2 = seeded_pool_config(&p2.store, p2.config_id).await;
    let summary2 = reconciler
        .delete_excess_open_slots(&cfg2, Some(None), &snap2, &mut moving)
        .await?;
    assert_eq!(summary2.deleted_excess_slots, 0);
    assert!(
        deleted.lock().unwrap().is_empty(),
        "mismatched row must not cause deletion of the sole valid warming Pod"
    );

    // Part 3: with target=1, 1 verified warming Pod + 1 unobserved uid=None row
    // must count usable_count=1 and perform 0 deletes (neither deleting the sole
    // verified Pod nor issuing a UID-less DELETE).
    let _uidless = p2.warming("pod-uidless").await?;
    let summary3 = reconciler
        .delete_excess_open_slots(&cfg2, Some(None), &snap2, &mut moving)
        .await?;
    assert_eq!(summary3.deleted_excess_slots, 0);
    assert!(
        deleted.lock().unwrap().is_empty(),
        "unobserved uid=None row must not cause deletion of the sole verified warming Pod"
    );
    Ok(())
}

/// On the forward-rules move sweep with no labeled worker and `target = 1`,
/// 1 verified warming Pod on an unlabeled worker plus 1 warming row whose cached
/// Pod carries a different `PoolSlotId` annotation performs 0 deletes and keeps
/// the valid warming Pod.
#[tokio::test]
async fn move_sweep_with_no_labeled_worker_skips_mismatched_warming_row() -> TestResult {
    let db = pg_test_db().await?;
    let p = SeededPool::new(&db.pool, 0x9f).await?;
    set_seeded_template_policy(&p, true, 3).await?;
    p.set_target_ready(1).await?;
    set_pool_max_warming(&db.pool, p.config_id, 4).await?;
    let valid = p.warming("pod-old-valid").await?;
    let mismatched = p.warming("pod-old-mismatch").await?;

    let mut pod_valid = wpod_state(&valid.pod_name, p.config_id, Some("w-old"), "Pending");
    pod_valid.metadata.uid = Some("uid-old-valid".into());
    pod_valid
        .metadata
        .annotations
        .get_or_insert_default()
        .insert(SANDBOX_POOL_SLOT_ID_KEY.into(), valid.id.to_string());

    let mut pod_mismatch = wpod_state(&mismatched.pod_name, p.config_id, Some("w-old"), "Pending");
    pod_mismatch.metadata.uid = Some("uid-old-other".into());
    pod_mismatch
        .metadata
        .annotations
        .get_or_insert_default()
        .insert(SANDBOX_POOL_SLOT_ID_KEY.into(), Uuid::now_v7().to_string());

    let (kube, deleted, _) = mock_kube();
    let mut reconciler = reconcile_test_reconciler(kube, p.store.clone(), db.pool.clone());
    reconciler.pod_cache = pod_cache_from([pod_valid, pod_mismatch]);
    let cfg = &reconciler.pod_config;
    let nodes = node_store_from([wnode_slots("w-old", false, true, OK, Some("4"))]);
    let mut snapshot = NodeHealthSnapshot::capture(&nodes, &reconciler.pod_cache.store, cfg);
    snapshot.record_forward_rules_labels(
        &mut reconciler.forward_rules_label_ages.lock().unwrap(),
        cfg,
        Instant::now(),
    );
    let config = seeded_pool_config(&p.store, p.config_id).await;
    let mut moving = false;

    let summary = reconciler
        .delete_excess_open_slots(&config, Some(None), &snapshot, &mut moving)
        .await?;

    assert!(!moving);
    assert_eq!(summary.deleted_excess_slots, 0);
    assert!(
        deleted.lock().unwrap().is_empty(),
        "mismatched warming row must not trigger deletion of the sole valid warming Pod"
    );
    let open_ids: Vec<Uuid> = p
        .store
        .open_slots(p.config_id)
        .await?
        .into_iter()
        .map(|s| s.id)
        .collect();
    assert!(open_ids.contains(&valid.id));
    assert!(open_ids.contains(&mismatched.id));
    Ok(())
}

/// `fence_open_slot_with_pod_uid` refuses to fence a slot whose stored `pod_uid`
/// conflicts with the caller's expected UID, while still fencing on an exact match.
#[tokio::test]
async fn fence_open_slot_with_pod_uid_rejects_conflicting_stored_uid() -> TestResult {
    let db = pg_test_db().await?;
    let p = SeededPool::new(&db.pool, 0x9d).await?;
    p.set_target_ready(1).await?;
    let slot = p.ready("pod-uid-check", "w-new").await?;
    let stored_uid = "uid-b";
    sqlx::query(sql!(
        "UPDATE kubernetes_pool_slots SET pod_uid = $1 WHERE id = $2"
    ))
    .bind(stored_uid)
    .bind(slot.id)
    .execute(&db.pool)
    .await?;

    let mut tx = db.pool.begin().await?;
    let stale_fenced =
        WarmPoolStore::fence_open_slot_with_pod_uid(&mut *tx, slot.id, Some("uid-stale-conflict"))
            .await?;
    tx.commit().await?;
    assert!(
        !stale_fenced,
        "stale UID must not fence slot storing a different pod_uid"
    );

    let still_open = p.store.open_slots(p.config_id).await?;
    assert_eq!(still_open.len(), 1);
    assert_eq!(still_open[0].pod_uid.as_deref(), Some(stored_uid));

    let mut tx = db.pool.begin().await?;
    let exact_fenced =
        WarmPoolStore::fence_open_slot_with_pod_uid(&mut *tx, slot.id, Some(stored_uid)).await?;
    tx.commit().await?;
    assert!(exact_fenced, "matching UID must fence the slot");
    assert!(p.store.open_slots(p.config_id).await?.is_empty());
    Ok(())
}

/// Next-tick unbound Pod replay extracts `metadata.name` `matchFields` from
/// required node affinity and charges the Pod only against its allowed worker,
/// leaving a freer fresher worker uncharged.
#[test]
fn unbound_replay_respects_metadata_name_match_fields() {
    use k8s_openapi::api::core::v1::{
        Affinity, NodeAffinity, NodeSelector, NodeSelectorRequirement, NodeSelectorTerm, PodSpec,
    };

    let cfg = pool_pod_config();
    let mut pinned_pod = wpod_state("move-warming", Uuid::now_v7(), None, "Pending");
    pinned_pod.spec = Some(PodSpec {
        affinity: Some(Affinity {
            node_affinity: Some(NodeAffinity {
                required_during_scheduling_ignored_during_execution: Some(NodeSelector {
                    node_selector_terms: vec![NodeSelectorTerm {
                        match_fields: Some(vec![NodeSelectorRequirement {
                            key: "metadata.name".into(),
                            operator: "In".into(),
                            values: Some(vec!["w-settled-b".into()]),
                        }]),
                        ..Default::default()
                    }],
                }),
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    });
    let view = SandboxPodView::from(pinned_pod);
    assert_eq!(
        view.required_node_names()
            .map(|names| names.iter().map(AsRef::as_ref).collect::<Vec<_>>()),
        Some(vec!["w-settled-b"])
    );

    // A non-empty OR term without metadata.name leaves the Pod unconstrained across nodes.
    let mut unconstrained_pod = wpod_state("unconstrained", Uuid::now_v7(), None, "Pending");
    unconstrained_pod.spec = Some(PodSpec {
        affinity: Some(Affinity {
            node_affinity: Some(NodeAffinity {
                required_during_scheduling_ignored_during_execution: Some(NodeSelector {
                    node_selector_terms: vec![
                        NodeSelectorTerm {
                            match_fields: Some(vec![NodeSelectorRequirement {
                                key: "metadata.name".into(),
                                operator: "In".into(),
                                values: Some(vec!["w-settled-b".into()]),
                            }]),
                            ..Default::default()
                        },
                        NodeSelectorTerm {
                            match_expressions: Some(vec![NodeSelectorRequirement {
                                key: "kubernetes.io/os".into(),
                                operator: "In".into(),
                                values: Some(vec!["linux".into()]),
                            }]),
                            ..Default::default()
                        },
                    ],
                }),
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    });
    assert!(
        SandboxPodView::from(unconstrained_pod)
            .required_node_names()
            .is_none()
    );

    // An empty OR term matches no nodes in Kubernetes, so it is skipped and
    // the remaining pinned term still restricts the Pod to `w-settled-b`.
    let mut with_empty_term = wpod_state("with-empty-term", Uuid::now_v7(), None, "Pending");
    with_empty_term.spec = Some(PodSpec {
        affinity: Some(Affinity {
            node_affinity: Some(NodeAffinity {
                required_during_scheduling_ignored_during_execution: Some(NodeSelector {
                    node_selector_terms: vec![
                        NodeSelectorTerm {
                            match_fields: Some(vec![NodeSelectorRequirement {
                                key: "metadata.name".into(),
                                operator: "In".into(),
                                values: Some(vec!["w-settled-b".into()]),
                            }]),
                            ..Default::default()
                        },
                        NodeSelectorTerm::default(),
                    ],
                }),
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    });
    assert_eq!(
        SandboxPodView::from(with_empty_term)
            .required_node_names()
            .map(|names| names.iter().map(AsRef::as_ref).collect::<Vec<_>>()),
        Some(vec!["w-settled-b"])
    );

    // w-settled-b has 1 free slot (settled), while w-fresh-c has 5 free slots (fresher).
    let mut ages = ForwardRulesLabelAges::default();
    let start = Instant::now();
    let settled_only = node_store_from([forward_rules_labeled(wnode_slots(
        "w-settled-b",
        false,
        true,
        OK,
        Some("1"),
    ))]);
    let empty_pods = pod_cache_from([]);
    NodeHealthSnapshot::capture(&settled_only, &empty_pods.store, &cfg)
        .record_forward_rules_labels(&mut ages, &cfg, start);

    let both_nodes = node_store_from([
        forward_rules_labeled(wnode_slots("w-settled-b", false, true, OK, Some("1"))),
        forward_rules_labeled(wnode_slots("w-fresh-c", false, true, OK, Some("5"))),
    ]);
    let mut snap = NodeHealthSnapshot::capture(&both_nodes, &empty_pods.store, &cfg);
    snap.record_forward_rules_labels(&mut ages, &cfg, start + FORWARD_RULES_LABEL_WAIT);

    snap.charge_unbound_warming_pods(
        &[UnboundWarmingSlot {
            pod_name: "move-warming".into(),
            requested_slots: 1,
            required_environment: None,
            requires_node_services_ready: false,
            unscoped: false,
            requires_egress_forward_rules: true,
            required_node_names: view
                .required_node_names()
                .map(|names| names.iter().map(|n| n.to_string()).collect()),
        }],
        None,
    );

    // w-settled-b's single slot was charged, so no move budget remains on settled workers.
    assert_eq!(snap.reserve_move_budget(5, &cfg, None, None).granted, 0);
    // w-fresh-c was NOT charged and keeps all 5 of its slots.
    assert_eq!(
        snap.reserve_slot_budget(5, &cfg, None, None, true),
        (5, Some(5))
    );
}
