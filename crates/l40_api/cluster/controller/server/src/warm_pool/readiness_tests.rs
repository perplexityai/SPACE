//! Unit and DB-backed tests for warm-pool node-health eviction and fail-open gating.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use k8s_openapi::api::core::v1::{NodeCondition, NodeSpec, NodeStatus, Taint};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use kube::{
    client::{Body as KubeBody, ClientBuilder},
    runtime::{reflector, watcher::Event},
};
use pplx_space_api::controllers::substrate::{
    direct::DirectSubstrate, environment_placement::EnvironmentPlacementGate,
};
use pplx_space_byte_size::MemorySize;
use pplx_space_cluster_pool::NewPoolSlot;
use pplx_space_content_digest::{ContentHash, Digest};
use pplx_space_db_test_fixtures::pg_test_db;
use pplx_space_execution_spec::{EnvironmentReference, VcpuCount};
use pplx_space_node_model::{
    NodeGroup, NodeGroupId, NodeGroupName, NodeGroupPolicy, TemplateCompatSpec,
};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_pod::{
    ENVIRONMENT_USABLE_LABEL_VALUE, NODE_SERVICES_NOT_READY_VALUE, NODE_SERVICES_READY_LABEL,
    NodeGroupPlacement, SANDBOX_NODE_GROUP_LABEL, SANDBOX_POOL_CONFIG_ID_KEY,
    SANDBOX_POOL_ROLE_KEY, environment_label_key,
};
use pplx_space_template_model::{TemplateName, TemplateVisibility};
use tonic::codegen::http::{Method, Request, StatusCode};

use super::node_health::{
    NodeEvictionScope, NodeHealthSnapshot,
    UnhealthyNodeReason::{self, Cordoned, NotReady},
};
use super::probe::{SbxManagerWarmSlotReadyProbe, WARM_SLOT_STARTED_PROBE_TIMEOUT};
use super::tests::{
    SPACED_WAIT_READY, TestResult, TestWorkerApi, fill_execution_metadata,
    kubernetes_json_response, pool_pod_config, reconcile_test_reconciler, running_ready_pod,
    seed_pool_config, seeded_pool_config,
};
use super::*;

const NR: Option<&str> = Some(NODE_SERVICES_NOT_READY_VALUE);
const OK: Option<&str> = Some("true");

fn node_store_from(nodes: impl IntoIterator<Item = Node>) -> Store<Node> {
    let (store, mut writer) = reflector::store();
    writer.apply_watcher_event(&Event::Init);
    for node in nodes {
        writer.apply_watcher_event(&Event::InitApply(node));
    }
    writer.apply_watcher_event(&Event::InitDone);
    store
}

fn cap(nodes: impl IntoIterator<Item = Node>, cfg: &SandboxPodConfigValues) -> NodeHealthSnapshot {
    NodeHealthSnapshot::capture(&node_store_from(nodes), cfg)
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

type SharedVec<T> = Arc<Mutex<Vec<T>>>;

fn empty_node_list() -> serde_json::Value {
    serde_json::json!({"apiVersion": "v1", "kind": "List", "metadata": {}, "items": []})
}

async fn record_created_pod(
    req: Request<KubeBody>,
    crt_s: &SharedVec<Pod>,
) -> Result<tonic::codegen::http::Response<KubeBody>, Box<dyn std::error::Error + Send + Sync>> {
    let body = http_body_util::BodyExt::collect(req.into_body())
        .await?
        .to_bytes();
    let pod: Pod = serde_json::from_slice(&body)?;
    crt_s.lock().unwrap().push(pod.clone());
    kubernetes_json_response(StatusCode::CREATED, &pod)
}

fn mock_kube() -> (Client, SharedVec<String>, SharedVec<Pod>) {
    let (deleted, created): (SharedVec<String>, SharedVec<Pod>) = Default::default();
    let (del_s, crt_s) = (Arc::clone(&deleted), Arc::clone(&created));
    let svc = tower::service_fn(move |req: Request<KubeBody>| {
        let (del_s, crt_s) = (Arc::clone(&del_s), Arc::clone(&crt_s));
        async move {
            match (req.method().clone(), req.uri().path()) {
                (Method::GET, "/api/v1/nodes") => {
                    kubernetes_json_response(StatusCode::OK, &empty_node_list())
                }
                (Method::DELETE, p) if p.starts_with("/api/v1/namespaces/space/pods/") => {
                    let name = p.rsplit('/').next().unwrap().into();
                    del_s.lock().unwrap().push(name);
                    kubernetes_json_response(StatusCode::OK, &Pod::default())
                }
                (Method::POST, "/api/v1/namespaces/space/pods") => {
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
    s.eviction_reason(n, c, true, None, None)
}

fn eff(s: &NodeHealthSnapshot, cfg: &SandboxPodConfigValues) -> bool {
    s.effective_pool_pod_config(cfg, None, None)
        .node_services_ready_affinity
}

fn eff_scoped(
    s: &NodeHealthSnapshot,
    cfg: &SandboxPodConfigValues,
    pl: Option<&NodeGroupPlacement>,
    env: Option<&EnvironmentReference>,
) -> bool {
    s.effective_pool_pod_config(cfg, pl, env)
        .node_services_ready_affinity
}

struct SeededPool {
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
        Ok(Self {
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
    let off_snap = NodeHealthSnapshot::capture(&fleet, &off_cfg);
    let on_snap = NodeHealthSnapshot::capture(&fleet, &on_cfg);
    assert_eq!(evict(&off_snap, "cordoned", &off_cfg), Some(Cordoned));
    assert_eq!(evict(&off_snap, "kubelet-nr", &off_cfg), None);
    assert_eq!(evict(&off_snap, "svc-nr", &off_cfg), None);
    assert_eq!(evict(&on_snap, "kubelet-nr", &on_cfg), Some(NotReady));
    assert_eq!(
        on_snap.eviction_reason("kubelet-nr", &on_cfg, false, None, None),
        None
    );
    assert_eq!(
        on_snap.eviction_reason("cordoned", &on_cfg, false, None, None),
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
    let tmpl = TemplateCompatSpec {
        name: TemplateName::parse("app-runtime").unwrap(),
        org_id: None,
        visibility: TemplateVisibility::Generic,
    };
    let grp_a = NodeGroup {
        id: NodeGroupId::new(),
        name: NodeGroupName::parse("group-a").unwrap(),
        policy: NodeGroupPolicy::Generic { is_default: true },
        template_allowlist: BTreeSet::new(),
    };
    let pl_a = NodeGroupPlacement::for_caller(None, &tmpl, &[grp_a]).unwrap();
    assert!(
        grp_snap
            .eviction_reason("ga-1", &on_cfg, true, Some(&pl_a), None)
            .is_none()
    );
    assert!(
        grp_snap
            .eviction_reason("ga-1", &on_cfg, true, None, Some(&env_a))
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
    assert_eq!(evict(&t_only, "w-a", &on_cfg), None);
    assert!(
        t_only
            .eviction_reason("w-a", &on_cfg, true, Some(&pl_a), Some(&env_a))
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
    let off_snap = NodeHealthSnapshot::capture(&node_store, &off_cfg);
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

    let mut on_cfg = pool_pod_config();
    on_cfg.node_services_ready_affinity = true;
    let on_snap = NodeHealthSnapshot::capture(&node_store, &on_cfg);
    let on_rec = Reconciler {
        pod_config: on_cfg,
        ..off_rec
    };
    let scope = NodeEvictionScope {
        node_health: &on_snap,
        allow_not_ready_eviction: true,
        placement: None,
        required_environment: None,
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
    let snapshot = NodeHealthSnapshot::capture(&node_store, &pod_config);
    let (kube, _, created_pods) = mock_kube();
    let w_pod = wpod(&warming.pod_name, config_id, "worker-services-nr", true);
    let ready_probe = SbxManagerWarmSlotReadyProbe {
        sandbox_proxy_port: worker.port(),
        probe_timeout: WARM_SLOT_STARTED_PROBE_TIMEOUT,
    };
    let reconciler = Reconciler {
        pod_cache: pod_cache_from([w_pod]),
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
    config.target_ready_slots = 2;
    config.max_warming_slots = 2;
    let second = reconciler.reconcile_config(&config, &fo_snap).await?;
    assert_eq!(second.created_slots, 1);
    assert!(!has_services_affinity(&created_pods.lock().unwrap()[1]));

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
    let snapshot = NodeHealthSnapshot::capture(&node_store, &pod_config);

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
