//! A pod is labeled with the client whose activation creates it: the id the
//! activation resolved at entry, or, for a rebuild no entry resolved, the
//! sandbox's record as the row holds it when the pod is built. Tracking the new pod then sets the record to that label.

use std::sync::{Arc, Mutex};

use pplx_space_accounts::ClientId;
use pplx_space_sandbox_model::{
    SandboxActivationAttemptId, SandboxId, SandboxTransitionTargetState,
};
use pplx_space_sandbox_pod::SANDBOX_CLIENT_ID_LABEL;
use pplx_space_test_env::TestResult;
use uuid::Uuid;

use super::*;
use crate::pod_ops::{
    ActivationAttemptAssignment, PodMaterializationOwnership, StartedRecoveryOwnership,
};
use pplx_space_substrate::{KeyResolution, SubstrateError};

/// A started sandbox recorded as activated by `background-client`, whose
/// generation-2 execution lost its pod; a ready portable snapshot lets
/// recovery rebuild it.
async fn sandbox_with_a_lost_background_execution(pool: &sqlx::PgPool) -> TestResult<SandboxId> {
    let sandbox_id = SandboxId::new();
    let artifact_id = Uuid::now_v7();
    insert_unplaced_k8s_sandbox(pool, sandbox_id, "started").await?;
    let mut tx = pool.begin().await?;
    pplx_space_sandbox_store::artifact_marker::set_current_local_artifact(
        &mut *tx,
        sandbox_id,
        Some((
            pplx_space_snapshot_model::LocalArtifactId::from_uuid(artifact_id),
            pplx_space_snapshot_model::ArtifactKind::Full,
        )),
        pplx_space_snapshot_model::ArtifactOrigin::Suspend,
    )
    .await?;
    record_activating_client(&mut tx, sandbox_id, "background-client").await?;
    tx.commit().await?;
    insert_ready_full_snapshot_relative_to_lifecycle(
        pool,
        sandbox_id,
        "s3://space-test/suspend-snapshots/ready?region=us-east-1",
        1,
        artifact_id,
    )
    .await?;
    insert_recovering_execution(
        pool,
        sandbox_id,
        2,
        "space-sbx-missing-g2",
        "missing-pod-uid",
        None,
    )
    .await?;
    Ok(sandbox_id)
}

/// Seed `sandbox_id`'s active execution at `generation` as a started
/// recovery leaves it: each earlier generation replaced, this one's pod
/// recorded, and its recovery claimed. Fails when a step matches no row.
async fn insert_recovering_execution(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    generation: i64,
    pod_name: &str,
    pod_uid: &str,
    pod_ip: Option<&str>,
) -> TestResult {
    use pplx_space_sandbox_store::k8s_executions::{claim, materialize, retire, started_recovery};

    for replaced in 1..generation {
        let replaced_pod = format!("{pod_name}-replaced-g{replaced}");
        claim::insert_creating_claim(pool, sandbox_id, replaced, &replaced_pod, "space")
            .await?
            .ok_or("an earlier generation's claim conflicted")?;
        if !retire::finish_generation(pool, sandbox_id, replaced, "replaced").await? {
            return Err("no earlier generation to replace".into());
        }
    }
    claim::insert_creating_claim(pool, sandbox_id, generation, pod_name, "space")
        .await?
        .ok_or("the execution claim conflicted")?;
    if !materialize::record_pod_metadata(pool, sandbox_id, generation, Some(pod_uid), pod_ip)
        .await?
    {
        return Err("no execution to record the pod on".into());
    }
    started_recovery::claim(pool, sandbox_id, generation, false, 60)
        .await?
        .ok_or("the recovery claim found no execution")?;
    Ok(())
}

/// The age limit the execution status read takes for its `create_age_expired`
/// flag, which this test doesn't read.
const IGNORED_AGE_SECS: i64 = 0;

/// Record `client` as the sandbox's activating client, as tracking a pod
/// labeled with it does.
async fn record_activating_client(
    tx: &mut sqlx::PgConnection,
    sandbox_id: SandboxId,
    client: &str,
) -> TestResult {
    let recorded = pplx_space_sandbox_store::attribute_runtime::set_activating_client(
        tx,
        sandbox_id,
        Some(&ClientId::parse(client)?),
    )
    .await?;
    if !recorded {
        return Err("the activating client was not recorded".into());
    }
    Ok(())
}

/// The sandbox's activating-client record.
async fn activating_client_record(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
) -> TestResult<Option<String>> {
    Ok(
        pplx_space_sandbox_store::row_reads::activation_record(pool, sandbox_id)
            .await?
            .ok_or("no sandbox row")?
            .activating_client_id
            .map(|client| client.as_str().to_string()),
    )
}

#[rstest::rstest]
#[case::a_rebuild_reads_the_record(KeyResolution::Unresolved, Some("background-client"))]
#[case::an_activation_names_its_client(
    KeyResolution::Resolved(Some(ClientId::parse("scheduled-client").unwrap())),
    Some("scheduled-client")
)]
#[case::an_activation_with_nothing_to_inherit(KeyResolution::Resolved(None), None)]
#[tokio::test(flavor = "current_thread")]
async fn a_rebuilt_pod_is_labeled_with_its_activating_client(
    #[case] key: KeyResolution,
    #[case] expected: Option<&str>,
) -> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let pool = db.pool.clone();
    let sandbox_id = sandbox_with_a_lost_background_execution(&pool).await?;
    let mut sandbox = pplx_space_substrate::fetch_sandbox(&pool, sandbox_id)
        .await?
        .expect("inserted sandbox must be visible");
    // The caller's copy is stale: the rebuild reads the record from the row.
    sandbox.activating_client_id = Some(ClientId::parse("stale-client")?);
    let captured_pod_creates = Arc::new(Mutex::new(Vec::new()));
    let substrate = substrate_with_store_and_client(
        pool.clone(),
        mock_kubernetes_client(Arc::clone(&captured_pod_creates)),
    );
    let assignment = ActivationAttemptAssignment::new(
        SandboxActivationAttemptId::new(),
        SandboxTransitionTargetState::Started,
        key,
    );

    substrate
        .ensure_pod_exists(
            &sandbox,
            None,
            None,
            None,
            PodMaterializationOwnership::new(
                Some(StartedRecoveryOwnership::ExistingExecution { generation: 2 }),
                None,
                Some(assignment),
            ),
        )
        .await
        .map_err(|error| error.into_error())?;

    let created_pods = captured_pod_creates
        .lock()
        .expect("capture mutex poisoned")
        .clone();
    let [pod] = created_pods.as_slice() else {
        panic!("expected one pod create, got {}", created_pods.len());
    };
    assert_eq!(
        pod.pointer("/metadata/labels")
            .and_then(|labels| labels.get(SANDBOX_CLIENT_ID_LABEL))
            .and_then(serde_json::Value::as_str),
        expected,
        "the pod's label"
    );
    let record = activating_client_record(&pool, sandbox_id).await?;
    assert_eq!(
        record.as_deref(),
        expected,
        "the record follows the new pod"
    );
    Ok(())
}

/// Refuses every live-cap check and counts them. With `unconfigured` set it
/// reports no cap configured, as a deployment without one does.
#[derive(Default)]
pub(crate) struct AtLiveCap(Mutex<usize>, bool);

impl pplx_space_substrate::ActivationAdmission for AtLiveCap {
    fn admit(
        &self,
        _class: pplx_space_substrate::ActivationAdmissionClass,
    ) -> pplx_space_substrate::ActivationAdmissionFuture<'_> {
        Box::pin(async { Ok(()) })
    }

    fn reserve_live(
        &self,
        _client: ClientId,
        _sandbox: SandboxId,
    ) -> pplx_space_substrate::LiveCapFuture<'_> {
        *self.0.lock().expect("count mutex poisoned") += 1;
        Box::pin(async { Err(at_cap()) })
    }

    fn precheck_live(
        &self,
        _client: ClientId,
        _sandbox: SandboxId,
    ) -> pplx_space_substrate::ActivationAdmissionFuture<'_> {
        *self.0.lock().expect("count mutex poisoned") += 1;
        Box::pin(async { Err(at_cap()) })
    }

    fn live_cap_configured(&self) -> bool {
        !self.1
    }
}

/// With no live cap configured, the pre-check before a lease takeover's
/// charge returns at once: no pod-store scan, and no record read, which
/// against an unreachable store would fail the takeover for a reason that
/// has nothing to do with the cap.
#[tokio::test(flavor = "current_thread")]
async fn no_configured_cap_skips_the_takeover_precheck() {
    let substrate = substrate_with_unreachable_store();
    let admission = Arc::new(AtLiveCap(Mutex::new(0), true));
    let charge = pplx_space_substrate::RecoveryCharge::enforce(
        Some(&admission),
        pplx_space_substrate::CapPolicy::Check,
        pplx_space_substrate::ActivationAttribution::inherit_unresolved(),
    );
    substrate
        .precheck_live_cap_before_takeover_charge(&charge, SandboxId::new(), None)
        .await
        .expect("no cap configured: nothing is read or checked");
    assert_eq!(*admission.0.lock().expect("count mutex poisoned"), 0);

    // Configured, the same call reads the record, so the unreachable store
    // fails it: the skip above is what kept the read away.
    let configured = Arc::new(AtLiveCap::default());
    let charge = pplx_space_substrate::RecoveryCharge::enforce(
        Some(&configured),
        pplx_space_substrate::CapPolicy::Check,
        pplx_space_substrate::ActivationAttribution::inherit_unresolved(),
    );
    substrate
        .precheck_live_cap_before_takeover_charge(&charge, SandboxId::new(), None)
        .await
        .expect_err("a configured cap reads the record first");
}

fn at_cap() -> pplx_space_substrate::ActivationAdmissionRejection {
    pplx_space_substrate::ActivationAdmissionRejection::new(
        "client live sandbox cap reached".to_string(),
        Some(std::time::Duration::from_secs(5)),
        pplx_space_substrate::ActivationRejectionKind::LiveCap,
    )
}

/// `ensure_pod_exists` is the live cap's `Check` point (RFC Decision 6): a
/// charge whose cap is decided where a pod gets created is checked on the
/// branch about to create one, and a refusal creates no pod; a charge
/// reserved upstream, or one that isn't capped, isn't checked again.
/// Kubernetes only: Direct has no check point (the "Per-client live cap"
/// row in `direct.rs`'s gap table).
#[rstest::rstest]
#[case::checked_where_the_pod_is_created(pplx_space_substrate::CapPolicy::Check, true)]
#[case::a_call_that_claimed_no_lease(pplx_space_substrate::CapPolicy::ReserveAtClaim, true)]
#[case::reserved_upstream(pplx_space_substrate::CapPolicy::Reserved, false)]
#[case::not_capped(pplx_space_substrate::CapPolicy::Skip, false)]
#[tokio::test(flavor = "current_thread")]
async fn a_pod_create_is_checked_against_the_live_cap_by_its_cap_policy(
    #[case] cap: pplx_space_substrate::CapPolicy,
    #[case] checked: bool,
) -> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let pool = db.pool.clone();
    let sandbox_id = sandbox_with_a_lost_background_execution(&pool).await?;
    let sandbox = pplx_space_substrate::fetch_sandbox(&pool, sandbox_id)
        .await?
        .expect("inserted sandbox must be visible");
    let captured_pod_creates = Arc::new(Mutex::new(Vec::new()));
    let substrate = substrate_with_store_and_client(
        pool.clone(),
        mock_kubernetes_client(Arc::clone(&captured_pod_creates)),
    );
    let admission = Arc::new(AtLiveCap::default());
    let charge = pplx_space_substrate::RecoveryCharge::exempt(
        Some(&admission),
        cap,
        pplx_space_substrate::ActivationAttribution::inherit_unresolved(),
    );

    let result = substrate
        .ensure_pod_exists(
            &sandbox,
            None,
            None,
            None,
            PodMaterializationOwnership::new(
                Some(StartedRecoveryOwnership::ExistingExecution { generation: 2 }),
                None,
                Some(ActivationAttemptAssignment::new(
                    SandboxActivationAttemptId::new(),
                    SandboxTransitionTargetState::Started,
                    KeyResolution::Unresolved,
                )),
            )
            .with_charge(&charge),
        )
        .await
        .map_err(|error| error.into_error());

    let creates = captured_pod_creates
        .lock()
        .expect("capture mutex poisoned")
        .len();
    let checks = *admission.0.lock().expect("count mutex poisoned");
    if checked {
        assert!(
            matches!(
                result,
                Err(SubstrateError::AdmissionRejected { live_cap: true, .. })
            ),
            "a refusal is a refused charge: {result:?}"
        );
        assert_eq!(
            (checks, creates),
            (1, 0),
            "checked once, and no pod created"
        );
    } else {
        result?;
        assert_eq!(
            (checks, creates),
            (0, 1),
            "not checked, and the pod created"
        );
    }
    Ok(())
}

/// An observer that finds the tracked pod unchanged but the record lagging its
/// label repairs the record alone. The row's state stays as it was, so a
/// failed recovery whose pod is still up isn't made routable by the repair.
#[tokio::test(flavor = "current_thread")]
async fn a_record_only_repair_leaves_the_execution_state_alone() -> TestResult {
    use k8s_openapi::api::core::v1::{Pod, PodIP, PodStatus};
    use std::collections::BTreeMap;

    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let pool = db.pool.clone();
    let sandbox_id = SandboxId::new();
    let pod_name = "space-sbx-failed-recovery-g1";
    insert_unplaced_k8s_sandbox(&pool, sandbox_id, "started").await?;
    let mut tx = pool.begin().await?;
    record_activating_client(&mut tx, sandbox_id, "stale-client").await?;
    tx.commit().await?;
    insert_recovering_execution(
        &pool,
        sandbox_id,
        1,
        pod_name,
        "tracked-pod-uid",
        Some("127.0.0.1"),
    )
    .await?;
    pplx_space_sandbox_store::k8s_executions::started_recovery::fail(
        &pool,
        sandbox_id,
        1,
        "recovery_failed",
        "recovering",
        None,
    )
    .await?
    .ok_or("no recovery to fail")?;
    let pod = Pod {
        metadata: kube::api::ObjectMeta {
            name: Some(pod_name.to_string()),
            namespace: Some("space".to_string()),
            uid: Some("tracked-pod-uid".to_string()),
            labels: Some(BTreeMap::from([(
                SANDBOX_CLIENT_ID_LABEL.to_string(),
                "labeled-client".to_string(),
            )])),
            ..Default::default()
        },
        status: Some(PodStatus {
            phase: Some("Running".to_string()),
            pod_ip: Some("127.0.0.1".to_string()),
            pod_ips: Some(vec![PodIP {
                ip: "127.0.0.1".to_string(),
            }]),
            ..Default::default()
        }),
        ..Default::default()
    };
    let substrate = substrate_with_store_client_proxy_port_and_pod(
        pool.clone(),
        mock_kubernetes_client(Arc::new(Mutex::new(Vec::new()))),
        DEFAULT_SANDBOX_PROXY_PORT,
        Some(pod),
    );

    let _ = substrate.resolve_pod_ip(sandbox_id).await;

    let status = pplx_space_sandbox_store::k8s_executions::active_execution_status(
        &pool,
        sandbox_id,
        IGNORED_AGE_SECS,
    )
    .await?
    .ok_or("no active execution")?;
    let (state, record) = (
        status.state,
        status
            .activating_client_id
            .map(|client| client.as_str().to_string()),
    );
    assert_eq!(
        record.as_deref(),
        Some("labeled-client"),
        "the record is repaired"
    );
    assert_eq!(state, "recovery_failed", "the row's state is left alone");
    Ok(())
}

/// With attribution off, a rebuilt pod carries no label even when its
/// activation names a client, and tracking it leaves the record as it was.
#[tokio::test(flavor = "current_thread")]
async fn attribution_off_leaves_the_pod_unlabeled_and_the_record_alone() -> TestResult {
    use pplx_space_substrate::ActivationClientAttribution;

    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let pool = db.pool.clone();
    let sandbox_id = sandbox_with_a_lost_background_execution(&pool).await?;
    let sandbox = pplx_space_substrate::fetch_sandbox(&pool, sandbox_id)
        .await?
        .expect("inserted sandbox must be visible");
    let captured_pod_creates = Arc::new(Mutex::new(Vec::new()));
    let mut substrate = substrate_with_store_and_client(
        pool.clone(),
        mock_kubernetes_client(Arc::clone(&captured_pod_creates)),
    );
    substrate.k8s.activation_client_attribution = ActivationClientAttribution::Disabled;
    substrate.store = super::super::store::K8sStore::new(
        pool.clone(),
        "space".to_string(),
        ActivationClientAttribution::Disabled,
    );
    let assignment = ActivationAttemptAssignment::new(
        SandboxActivationAttemptId::new(),
        SandboxTransitionTargetState::Started,
        KeyResolution::Resolved(Some(ClientId::parse("scheduled-client")?)),
    );

    substrate
        .ensure_pod_exists(
            &sandbox,
            None,
            None,
            None,
            PodMaterializationOwnership::new(
                Some(StartedRecoveryOwnership::ExistingExecution { generation: 2 }),
                None,
                Some(assignment),
            ),
        )
        .await
        .map_err(|error| error.into_error())?;

    let created_pods = captured_pod_creates
        .lock()
        .expect("capture mutex poisoned")
        .clone();
    let [pod] = created_pods.as_slice() else {
        panic!("expected one pod create, got {}", created_pods.len());
    };
    assert_eq!(
        pod.pointer("/metadata/labels")
            .and_then(|labels| labels.get(SANDBOX_CLIENT_ID_LABEL)),
        None,
        "the pod is unlabeled"
    );
    let record = activating_client_record(&pool, sandbox_id).await?;
    assert_eq!(
        record.as_deref(),
        Some("background-client"),
        "the record is left alone"
    );
    Ok(())
}

/// A pinned sandbox pod as the apiserver returns it: bound to `node`, or,
/// with none, marked `Unschedulable`.
fn pinned_pod(name: &str, node: Option<&str>) -> serde_json::Value {
    let mut pod = serde_json::json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": { "name": name, "namespace": "space", "uid": "uid-1", "resourceVersion": "1" },
        "spec": {
            "containers": [],
            "affinity": { "nodeAffinity": { "requiredDuringSchedulingIgnoredDuringExecution": {
                "nodeSelectorTerms": [{ "matchFields": [{
                    "key": "metadata.name", "operator": "In", "values": ["source-node"],
                }] }],
            } } },
        },
        "status": { "phase": "Pending" },
    });
    match node {
        Some(node) => pod["spec"]["nodeName"] = node.into(),
        None => {
            pod["status"]["conditions"] = serde_json::json!([{
                "type": "PodScheduled",
                "status": "False",
                "reason": "Unschedulable",
                "message": "0/3 nodes are available",
            }])
        }
    }
    pod
}

/// A client whose apiserver answers every pod GET with `pod`.
fn pod_get_client(pod: serde_json::Value) -> kube::Client {
    let service = tower::service_fn(move |_req: axum::http::Request<kube::client::Body>| {
        let body = serde_json::to_vec(&pod).expect("pod serializes");
        async move {
            Ok::<_, std::convert::Infallible>(
                axum::http::Response::builder()
                    .status(200)
                    .header("content-type", "application/json")
                    .body(kube::client::Body::from(body))
                    .expect("response builds"),
            )
        }
    });
    kube::client::ClientBuilder::new(service, "space").build()
}

/// A re-drive's cap check re-reads the pod a cached verdict called
/// `Unschedulable`: one that has since bound needs no successor, so a client
/// at its cap isn't refused for it; one still pinned and unschedulable is
/// checked.
#[rstest::rstest]
#[case::bound_since_the_cached_verdict(Some("source-node"), false)]
#[case::still_unschedulable(None, true)]
#[tokio::test(flavor = "current_thread")]
async fn a_redrive_checks_the_cap_only_for_a_pod_still_unschedulable(
    #[case] bound_to: Option<&str>,
    #[case] checked: bool,
) -> TestResult {
    let pod_name = "sandbox-redrive-cap";
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy("postgres://unused@localhost/unused")
        .expect("lazy pool builds without connecting");
    let substrate =
        substrate_with_store_and_client(pool, pod_get_client(pinned_pod(pod_name, bound_to)));
    let admission = Arc::new(AtLiveCap::default());
    let charge = pplx_space_substrate::RecoveryCharge::enforce(
        Some(&admission),
        pplx_space_substrate::CapPolicy::Check,
        pplx_space_substrate::ActivationAttribution::inherit_unresolved(),
    );
    let mut sandbox = test_sandbox_with_lifecycle("restoring");
    sandbox.activating_client_id = Some(ClientId::parse("alpha")?);

    let result = substrate
        .check_live_cap_for_redrive(Some(&charge), &sandbox, pod_name)
        .await;

    let checks = *admission.0.lock().expect("count mutex poisoned");
    if checked {
        assert!(
            matches!(
                result,
                Err(SubstrateError::AdmissionRejected { live_cap: true, .. })
            ),
            "{result:?}"
        );
        assert_eq!(checks, 1);
    } else {
        assert!(result.is_ok_and(|live| live.is_none()));
        assert_eq!(checks, 0, "a bound pod isn't checked");
    }
    Ok(())
}

/// Refuses any activation whose declared memory (or the 1024 MiB fallback when
/// omitted) exceeds `cap_mib`, recording every memory value observed.
struct MemoryCappedAdmission {
    cap_mib: u64,
    seen_memory_mib: Mutex<Vec<Option<u64>>>,
}

impl MemoryCappedAdmission {
    fn new(cap_mib: u64) -> Self {
        Self {
            cap_mib,
            seen_memory_mib: Mutex::new(Vec::new()),
        }
    }

    fn check(
        &self,
        memory_mib: Option<u64>,
    ) -> Result<(), pplx_space_substrate::ActivationAdmissionRejection> {
        self.seen_memory_mib
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(memory_mib);
        if memory_mib.unwrap_or(1024) > self.cap_mib {
            Err(at_cap())
        } else {
            Ok(())
        }
    }
}

impl pplx_space_substrate::ActivationAdmission for MemoryCappedAdmission {
    fn admit(
        &self,
        _class: pplx_space_substrate::ActivationAdmissionClass,
    ) -> pplx_space_substrate::ActivationAdmissionFuture<'_> {
        Box::pin(async { Ok(()) })
    }

    fn reserve_live(
        &self,
        _client: ClientId,
        _sandbox: SandboxId,
    ) -> pplx_space_substrate::LiveCapFuture<'_> {
        let result = self.check(None).map(|()| None);
        Box::pin(async move { result })
    }

    fn reserve_live_with_memory(
        &self,
        _client: ClientId,
        _sandbox: SandboxId,
        memory_mib: Option<u64>,
    ) -> pplx_space_substrate::LiveCapFuture<'_> {
        let result = self.check(memory_mib).map(|()| None);
        Box::pin(async move { result })
    }

    fn precheck_live(
        &self,
        _client: ClientId,
        _sandbox: SandboxId,
    ) -> pplx_space_substrate::ActivationAdmissionFuture<'_> {
        let result = self.check(None);
        Box::pin(async move { result })
    }

    fn precheck_live_with_memory(
        &self,
        _client: ClientId,
        _sandbox: SandboxId,
        memory_mib: Option<u64>,
    ) -> pplx_space_substrate::ActivationAdmissionFuture<'_> {
        let result = self.check(memory_mib);
        Box::pin(async move { result })
    }

    fn live_cap_configured(&self) -> bool {
        true
    }
}

/// Waking a suspended or restoring sandbox above the 1024 MiB fallback forwards
/// `sandbox.memory_mib` to both `decide_restore_claim_cap` (`FreshFromSuspended`)
/// and `precheck_live_cap_before_takeover_charge` (`RedroveRestoring`), so a
/// client's memory cap refuses an oversized wake instead of charging 1024 MiB.
#[rstest::rstest]
#[case::fresh_from_suspended(
    crate::store::RestoreClaim::FreshFromSuspended { restore_lease_token: None },
    4096,
    false
)]
#[case::fresh_from_suspended_under_cap(
    crate::store::RestoreClaim::FreshFromSuspended { restore_lease_token: None },
    1024,
    true
)]
#[case::redrove_restoring_takeover(
    crate::store::RestoreClaim::RedroveRestoring { restore_lease_token: None },
    4096,
    false
)]
#[case::redrove_restoring_takeover_under_cap(
    crate::store::RestoreClaim::RedroveRestoring { restore_lease_token: None },
    1024,
    true
)]
#[tokio::test(flavor = "current_thread")]
async fn waking_a_large_suspended_sandbox_charges_its_declared_memory_mib(
    #[case] claim: crate::store::RestoreClaim,
    #[case] memory_mib: i32,
    #[case] admitted: bool,
) -> TestResult {
    let substrate = substrate_with_unreachable_store();
    let admission = Arc::new(MemoryCappedAdmission::new(2048));
    let charge = pplx_space_substrate::RecoveryCharge::enforce(
        Some(&admission),
        pplx_space_substrate::CapPolicy::ReserveAtClaim,
        pplx_space_substrate::ActivationAttribution::client(ClientId::parse("alpha")?),
    );
    let mut sandbox = test_sandbox_with_lifecycle("suspended");
    sandbox.memory_mib = Some(memory_mib);

    let result = substrate
        .decide_restore_claim_cap(&charge, sandbox.id, claim, Some(&sandbox))
        .await;

    if admitted {
        let (decided, _) = result.expect("sandbox under the memory cap should be admitted");
        let expected_cap = match claim {
            crate::store::RestoreClaim::FreshFromSuspended { .. }
            | crate::store::RestoreClaim::FreshFromStopped => {
                pplx_space_substrate::CapPolicy::Reserved
            }
            crate::store::RestoreClaim::RedroveRestoring { .. } => {
                pplx_space_substrate::CapPolicy::Check
            }
        };
        assert_eq!(decided.cap(), expected_cap);
    } else {
        assert!(
            matches!(
                result,
                Err(SubstrateError::AdmissionRejected { live_cap: true, .. })
            ),
            "expected live-cap refusal for {memory_mib} MiB under 2048 MiB cap, got {result:?}"
        );
    }
    assert_eq!(
        *admission
            .seen_memory_mib
            .lock()
            .expect("seen mutex poisoned"),
        vec![Some(
            u64::try_from(memory_mib).expect("positive memory_mib")
        )],
    );
    Ok(())
}

/// Count-only deployments (`live_memory_cap_configured() == false`) with an
/// already-resolved client key must not perform an extra sandbox-row read on
/// restore claim or takeover when no row was passed in, so an unreachable
/// store cannot abort the activation after the claim.
#[rstest::rstest]
#[case::fresh_from_suspended(crate::store::RestoreClaim::FreshFromSuspended {
    restore_lease_token: None,
})]
#[case::redrove_restoring_takeover(crate::store::RestoreClaim::RedroveRestoring {
    restore_lease_token: None,
})]
#[tokio::test(flavor = "current_thread")]
async fn count_only_restore_claim_cap_skips_sandbox_store_read(
    #[case] claim: crate::store::RestoreClaim,
) -> TestResult {
    let substrate = substrate_with_unreachable_store();
    // `MemoryCappedAdmission` inherits the default `live_memory_cap_configured() == false`,
    // matching a count-only deployment.
    let admission = Arc::new(MemoryCappedAdmission::new(2048));
    let charge = pplx_space_substrate::RecoveryCharge::enforce(
        Some(&admission),
        pplx_space_substrate::CapPolicy::ReserveAtClaim,
        pplx_space_substrate::ActivationAttribution::client(ClientId::parse("alpha")?),
    );

    let (decided, _) = substrate
        .decide_restore_claim_cap(&charge, SandboxId::new(), claim, None)
        .await
        .expect("count-only restore must not read from the unreachable sandbox store");
    let expected_cap = match claim {
        crate::store::RestoreClaim::FreshFromSuspended { .. }
        | crate::store::RestoreClaim::FreshFromStopped => pplx_space_substrate::CapPolicy::Reserved,
        crate::store::RestoreClaim::RedroveRestoring { .. } => {
            pplx_space_substrate::CapPolicy::Check
        }
    };
    assert_eq!(decided.cap(), expected_cap);
    assert_eq!(
        *admission
            .seen_memory_mib
            .lock()
            .expect("seen mutex poisoned"),
        vec![None],
    );
    Ok(())
}
