use pplx_space_node_model::SubstrateKind;
use pplx_space_sandbox_model::SandboxId;
use uuid::Uuid;

use super::*;
use crate::node_drain::PHASE_TERMINATING;

#[test]
fn drain_listings_bind_the_only_substrate_with_a_drain_reconciler() {
    // A new variant fails to compile here until the loop below sweeps it.
    let _ = |kind: SubstrateKind| match kind {
        SubstrateKind::Kubernetes | SubstrateKind::Space => (),
    };
    for kind in [SubstrateKind::Kubernetes, SubstrateKind::Space] {
        assert_eq!(
            kind.has_node_drain_reconciler(),
            kind == DRAIN_RECONCILER_SUBSTRATE,
            "{kind}"
        );
    }
}

#[test]
fn suspend_in_flight_restore_defers_to_the_next_sweep() {
    let error = SubstrateError::SuspendInFlight {
        message: "suspend finalization owns the execution".to_string(),
    };

    let outcome = converging_restore_outcome(&error, SandboxLifecycle::Started)
        .expect("suspend ownership must remain a retryable restore outcome");
    let RestoreOutcome::Converging { detail, wait_phase } = outcome else {
        panic!("suspend ownership must classify as converging");
    };
    assert_eq!(detail, "suspend finalization owns the execution");
    assert_eq!(wait_phase, None);
}

/// A wait that runs out its budget converges for a target with a guest to wait
/// for, and is a failure for a stopped re-placement, which has none.
#[test]
fn only_a_guest_target_converges_on_a_timed_out_wait() {
    let error = SubstrateError::Timeout {
        message: "sandbox wake did not reach readiness within 1s".to_string(),
        phase: None,
    };
    for target in [SandboxLifecycle::Started, SandboxLifecycle::Paused] {
        assert!(
            matches!(
                converging_restore_outcome(&error, target),
                Some(RestoreOutcome::Converging { .. })
            ),
            "a {target} restore slower than one wait must converge across sweeps"
        );
    }
    assert!(
        converging_restore_outcome(&error, SandboxLifecycle::Stopped).is_none(),
        "a stopped re-placement that outlasts a wait must fail and back off"
    );
}

#[test]
fn retained_only_copy_is_not_a_converging_suspend() {
    let error = SubstrateError::RetainedFilesystemOnlyCopy {
        message: "retained filesystem is the only copy".to_string(),
    };

    assert!(
        converging_restore_outcome(&error, SandboxLifecycle::Started).is_none(),
        "a retained-only-copy refusal requires recovery and must remain visible as a stuck evacuation"
    );
}

#[test]
fn pending_restore_source_defers_to_the_next_sweep() {
    let error = SubstrateError::RestoreSourcePending {
        message: "restore source is not yet portable".to_string(),
    };

    let outcome = converging_restore_outcome(&error, SandboxLifecycle::Started)
        .expect("pending restore source must remain a retryable restore outcome");
    let RestoreOutcome::Converging { detail, wait_phase } = outcome else {
        panic!("pending restore source must classify as converging");
    };
    assert_eq!(detail, "restore source is not yet portable");
    assert_eq!(wait_phase, None);

    let kube_unavailable = SubstrateError::KubeApiUnavailable {
        message: "Kubernetes API readiness fallback pod read failed: 429".to_string(),
    };
    for target in [
        SandboxLifecycle::Started,
        SandboxLifecycle::Paused,
        SandboxLifecycle::Stopped,
    ] {
        assert!(
            matches!(
                converging_restore_outcome(&kube_unavailable, target),
                Some(RestoreOutcome::Deferred)
            ),
            "transient kube-apiserver fallback failure must defer {target} evacuation restore without recording RestoreFailed"
        );
    }
}

/// The snapshot-ready `LISTEN` connection must carry TCP keepalive +
/// `tcp_user_timeout` GUCs so Postgres reaps a dead or unreachable
/// cluster-controller within ~1 minute instead of letting its backend pin
/// the xmin horizon for hours — a pinned xmin starves autovacuum on the
/// high-churn `node_reconcile_*` tables and drives RDS CPU up as sequential
/// scans wade through the accumulated dead tuples. This asserts that
/// `connect_restore_listener` applies those GUCs to the session it returns
/// (it fails if `connect_restore_listener` stops applying
/// `set_listener_keepalives`).
#[tokio::test(flavor = "current_thread")]
async fn restore_listener_hardens_connection_against_xmin_pinning()
-> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let Some(db) = pplx_space_db_test_fixtures::try_pg_test_db().await? else {
        return Ok(());
    };

    // connect_restore_listener applies the keepalive + tcp_user_timeout
    // GUCs on the session it returns.
    let mut listener = connect_restore_listener(&db.pool).await?;
    let hardened_timeout: String =
        sqlx::query_scalar(sql!("SELECT current_setting('tcp_user_timeout')"))
            .fetch_one(&mut listener)
            .await?;
    assert_eq!(
        hardened_timeout, "30000",
        "connect_restore_listener must set tcp_user_timeout (ms) on the session"
    );

    Ok(())
}

/// A dropped backing connection must surface promptly to the caller
/// (`try_recv() -> Ok(None)` or `Err`) rather than silently healing onto a
/// fresh sqlx-reconnected — and therefore *unhardened* — backend. `recv()`
/// would instead loop back onto that reconnected backend and block, so this
/// test would time out. It pins the `try_recv` + `eager_reconnect(false)`
/// contract that forces every reconnect back through
/// `connect_restore_listener` (which re-applies the keepalive hardening).
#[tokio::test(flavor = "current_thread")]
async fn restore_listener_surfaces_dropped_connection()
-> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let Some(db) = pplx_space_db_test_fixtures::try_pg_test_db().await? else {
        return Ok(());
    };

    let mut listener = connect_restore_listener(&db.pool).await?;
    let pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&mut listener)
        .await?;

    // Kill the listener's backend out from under it.
    sqlx::query(sql!("SELECT pg_terminate_backend($1)"))
        .bind(pid)
        .execute(&db.pool)
        .await?;

    // The drop must surface within the timeout as Ok(None) or Err — not a
    // hang (which is what recv() would do after silently reconnecting).
    match tokio::time::timeout(Duration::from_secs(10), listener.try_recv()).await {
        Ok(Ok(None)) | Ok(Err(_)) => {}
        Ok(Ok(Some(_))) => panic!("unexpected notification after backend kill"),
        Err(_) => panic!("try_recv did not surface the dropped connection (hung)"),
    }

    Ok(())
}

/// The drain-completion edge drives two things — the promotion-client eviction
/// and the phase UPDATE's residency guard — so pinning it pins both.
#[test]
fn only_the_drain_completion_edge_evicts_the_client_and_guards_residency() {
    assert!(is_drain_completion_edge(PHASE_DRAINING, PHASE_DRAINED));
    assert!(!is_drain_completion_edge(PHASE_DRAINING, PHASE_TERMINATING));
    assert!(!is_drain_completion_edge(PHASE_DRAINED, PHASE_TERMINATING));

    // The guard rides on that edge and only that edge: a node leaving the drain
    // must not be held back by a sandbox that is still on it.
    assert!(
        set_drain_phase_query(ResidencyEvidence::LifecycleOnly, GuardScope::Wide)
            .contains("NOT EXISTS"),
        "the drain-completion UPDATE must re-check residency atomically"
    );
    assert!(
        !set_drain_phase_query(ResidencyEvidence::LifecycleOnly, GuardScope::None)
            .contains("NOT EXISTS"),
        "no other edge may inherit the guard"
    );

    // Gate off still guards, but on the narrower population. Asserting the
    // *lifecycle sets* rather than the presence of `NOT EXISTS` is what makes
    // this catch the defect the wide-always shape had: both scopes contain
    // `NOT EXISTS`, so that substring cannot tell them apart.
    let resident = set_drain_phase_query(ResidencyEvidence::LifecycleOnly, GuardScope::Resident);
    assert!(
        resident.contains("NOT EXISTS"),
        "gate off must still close the resident TOCTOU race"
    );
    for lifecycle in ["'stopped'", "'created'", "'deleting'", "'quarantined'"] {
        assert!(
            !resident.contains(lifecycle),
            "gate off must not enforce {lifecycle}: that is the term the flag withholds"
        );
    }
    let wide = set_drain_phase_query(ResidencyEvidence::LifecycleOnly, GuardScope::Wide);
    assert!(
        wide.contains("NOT IN"),
        "gate on must use the terminator's exclusion list, which covers those four"
    );
}

/// The pod UID the evacuation tests' first execution tracks.
const POD_UID: &str = "pod-uid";

/// The pod-deletion failure the redrive test's suspend fake reports after
/// it commits the suspend.
const POD_DELETION_UNCONFIRMED: &str = "pod deletion remains unconfirmed after suspend commit";

/// What the API's suspend commits once the node reports the artifact: the
/// active execution marked suspend-committed and, in the same transaction,
/// the artifact recorded on the `suspending` row.
async fn commit_suspend(
    pool: &PgPool,
    sandbox_id: SandboxId,
    artifact_id: Uuid,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let mut tx = pool.begin().await?;
    let committed = sandbox_store::k8s_executions::suspend::mark_committed(
        &mut *tx,
        sandbox_id,
        1,
        POD_UID,
        "suspended",
        "running",
    )
    .await?;
    if committed != 1 {
        return Err("the active execution must take the suspend commit".into());
    }
    if !sandbox_store::suspend::record_committed_artifact(
        &mut *tx,
        sandbox_id,
        LocalArtifactId::from_uuid(artifact_id),
        ArtifactKind::Full,
    )
    .await?
    {
        return Err("the claimed row must still be suspending".into());
    }
    tx.commit().await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn evacuation_redrives_pod_retirement_after_suspend_commit()
-> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let Some(db) = pplx_space_db_test_fixtures::try_pg_test_db().await? else {
        return Ok(());
    };
    // A real forced drain: the evacuation claim re-asserts the node's phase and
    // mode, so a node that isn't `draining` in `forced` mode cannot be evacuated —
    // which is the point of that guard, and makes this fixture match production
    // rather than relying on the claim not looking at the node.
    let node_id = seed::draining_worker(
        &db.pool,
        "10.0.0.99",
        PHASE_DRAINING,
        Some(NodeDrainMode::Forced),
    )
    .await?;
    let sandbox_id = seed::on_node_in(&db.pool, node_id, SandboxLifecycle::Started).await?;
    seed::first_execution(&db.pool, sandbox_id, Some(POD_UID), None).await?;

    let committed_artifact_id = Uuid::now_v7();
    let suspend_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let suspend_calls_for_fake = Arc::clone(&suspend_calls);
    let suspend_pool = db.pool.clone();
    let sink = SubstrateSink::with_suspend_execution(db.pool.clone(), move |requested_id| {
        let suspend_pool = suspend_pool.clone();
        let suspend_calls = Arc::clone(&suspend_calls_for_fake);
        async move {
            suspend_calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            commit_suspend(&suspend_pool, requested_id, committed_artifact_id)
                .await
                .map_err(|error| SubstrateError::Failed {
                    message: error.to_string(),
                })?;
            Err(SubstrateError::Unavailable {
                message: POD_DELETION_UNCONFIRMED.to_string(),
            })
        }
    });

    let error =
        NodeDrainSink::evacuate_sandbox(&sink, sandbox_id, node_id, SandboxLifecycle::Started)
            .await
            .expect_err("pod deletion timeout after artifact commit must remain retryable");
    assert!(
        error.to_string().contains(POD_DELETION_UNCONFIRMED),
        "the first attempt must fail on the injected pod deletion, got {error}"
    );
    let row = sandbox_store::get(&db.pool, sandbox_id)
        .await?
        .ok_or("the sandbox row must exist")?;
    let (lifecycle, marker, artifact_id) = (
        row.lifecycle,
        row.evacuation_restore_target,
        row.current_local_artifact_id.map(LocalArtifactId::as_uuid),
    );
    assert_eq!(lifecycle, "suspending");
    assert_eq!(marker.as_deref(), Some("started"));
    assert_eq!(artifact_id, Some(committed_artifact_id));
    assert_eq!(
        NodeDrainSink::list_evacuatable_sandboxes_on_node(&sink, node_id).await?,
        vec![(sandbox_id, SandboxLifecycle::Started)],
        "the next drain tick must select the retained claim for pod-retirement redrive"
    );

    let error =
        NodeDrainSink::evacuate_sandbox(&sink, sandbox_id, node_id, SandboxLifecycle::Started)
            .await
            .expect_err("pod retirement redrive must remain retryable");
    assert!(
        error.to_string().contains(POD_DELETION_UNCONFIRMED),
        "the redrive must reach the injected pod deletion again, got {error}"
    );
    assert_eq!(
        suspend_calls.load(std::sync::atomic::Ordering::SeqCst),
        2,
        "the second evacuation attempt must resume the committed suspend claim"
    );
    let row = sandbox_store::get(&db.pool, sandbox_id)
        .await?
        .ok_or("the sandbox row must exist")?;
    let (lifecycle, marker) = (row.lifecycle, row.evacuation_restore_target);
    assert_eq!(lifecycle, "suspending");
    assert_eq!(marker.as_deref(), Some("started"));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn evacuation_reverts_claim_when_suspend_fails_before_commit()
-> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let Some(db) = pplx_space_db_test_fixtures::try_pg_test_db().await? else {
        return Ok(());
    };
    // Forced draining, so the claim lands and the suspend failure reaches the
    // revert; any other node state refuses the claim before the suspend.
    let node_id = seed::draining_worker(
        &db.pool,
        "10.0.0.99",
        PHASE_DRAINING,
        Some(NodeDrainMode::Forced),
    )
    .await?;
    let sandbox_id = seed::on_node_in(&db.pool, node_id, SandboxLifecycle::Paused).await?;
    seed::first_execution(&db.pool, sandbox_id, Some(POD_UID), None).await?;
    let suspend_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let suspend_calls_for_fake = Arc::clone(&suspend_calls);
    let sink = SubstrateSink::with_suspend_execution(db.pool.clone(), move |_requested_id| {
        suspend_calls_for_fake.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        async move {
            Err(SubstrateError::Unavailable {
                message: "worker response was lost before artifact commit".to_string(),
            })
        }
    });

    NodeDrainSink::evacuate_sandbox(&sink, sandbox_id, node_id, SandboxLifecycle::Paused)
        .await
        .expect_err("a pre-commit suspend failure must remain retryable");
    assert_eq!(
        suspend_calls.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "the claim must land, so the failure reaches the revert"
    );
    let row = sandbox_store::get(&db.pool, sandbox_id)
        .await?
        .ok_or("the sandbox row must exist")?;
    let (lifecycle, marker, artifact_id) = (
        row.lifecycle,
        row.evacuation_restore_target,
        row.current_local_artifact_id.map(LocalArtifactId::as_uuid),
    );
    assert_eq!(lifecycle, "paused");
    assert_eq!(marker, None);
    assert_eq!(artifact_id, None);
    Ok(())
}

/// The failed-on-node classifier keys on `SUSPEND_SANDBOX_FAILED_MARKER`
/// being a substring of the suspend error. Pin both ends: the message
/// sbx-mgr renders for the `failed` state (and the adapter-wrapped form
/// that reaches `evacuate_sandbox`) must match, while a suspend rejection
/// for any *other* node-local state must NOT — flipping a merely-`stopped`
/// sandbox to `failed` would be wrong.
#[test]
fn suspend_failed_marker_classifies_failed_state_only() {
    // What sbx-mgr renders for the `failed` state (mirrors grpc_lifecycle).
    let failed_msg = format!("cannot suspend: {SUSPEND_SANDBOX_FAILED_MARKER}");
    assert!(is_sandbox_failed_on_node_rejection(&failed_msg));

    // The form that reaches `evacuate_sandbox`: the kubernetes adapter
    // wraps the node-api Status into `SubstrateError::Failed`, embedding the
    // status Display (code + message), so the marker survives as a substring.
    let adapter_wrapped =
        format!("sandbox suspend failed: status: FailedPrecondition, message: \"{failed_msg}\"");
    assert!(is_sandbox_failed_on_node_rejection(&adapter_wrapped));

    // A suspend rejection for a non-failed state must not be classified
    // terminal — those keep retrying (the divergence may yet self-heal).
    // `stopped` shares the same `FailedPrecondition` code, so this is the
    // case the marker (not the code) is what separates.
    let stopped_msg = "cannot suspend: sandbox is stopped, must be started or paused";
    assert!(!is_sandbox_failed_on_node_rejection(stopped_msg));

    // A generic transport/infra failure must not be classified terminal.
    assert!(!is_sandbox_failed_on_node_rejection(
        "sandbox suspend failed: status: Unavailable, message: \"node-api not reachable\""
    ));
}

/// The reupload give-up classifier keys on
/// `REUPLOAD_SANDBOX_RESTORING_MARKER` being a substring of the reupload
/// error, scoped to the `restoring` state only. Pin both ends: the message
/// sbx-mgr renders for the `restoring` state (and the adapter-wrapped
/// `Conflict` form that reaches `promote_local_snapshot`) must match, while
/// a refusal from a **running** state (`started`/`paused`) or a transient
/// `suspending` must NOT — abandoning their potentially-newer state for an
/// older snapshot would lose work — and terminal artifact-missing /
/// sandbox-unknown refusals and generic infra failures must NOT either.
#[test]
fn reupload_restoring_marker_classifies_restoring_refusals_only() {
    // What sbx-mgr renders for the stuck-`restoring` case (mirrors
    // grpc_lifecycle's producer), and the adapter-wrapped form that reaches
    // the promote classifier.
    let restoring_msg = "cannot reupload snapshot: sandbox is restoring, must be suspended";
    assert!(is_reupload_sandbox_restoring_rejection(restoring_msg));
    let adapter_wrapped =
        format!("reupload failed: status: FailedPrecondition, message: \"{restoring_msg}\"");
    assert!(is_reupload_sandbox_restoring_rejection(&adapter_wrapped));

    // Running / non-restoring states must NOT be classified as give-up
    // eligible: a started/paused VM holds live state newer than the
    // snapshot, and abandoning it would lose work. This is the data-loss
    // guard — the give-up is `restoring`-only by design.
    for state in ["started", "paused", "stopped", "suspending"] {
        assert!(
            !is_reupload_sandbox_restoring_rejection(&format!(
                "cannot reupload snapshot: sandbox is {state}, must be suspended"
            )),
            "a {state} reupload refusal must NOT be classified as give-up eligible"
        );
    }

    // The terminal reupload refusals (handled by the artifact-missing path)
    // and a generic infra failure must NOT be classified either.
    assert!(!is_reupload_sandbox_restoring_rejection(&format!(
        "cannot reupload snapshot: {REUPLOAD_ARTIFACT_MISSING_MARKER} at /space/... — pruned"
    )));
    assert!(!is_reupload_sandbox_restoring_rejection(&format!(
        "cannot reupload snapshot: {REUPLOAD_SANDBOX_UNKNOWN_MARKER} for sandbox_id=..."
    )));
    assert!(!is_reupload_sandbox_restoring_rejection(
        "reupload failed: status: Unavailable, message: \"node-api not reachable\""
    ));
}

/// Alternation, then the longer side's tail, in order — both ways round, and
/// with either side empty, so the page builder can't drop or reorder a row.
#[test]
fn interleave_alternates_then_appends_the_longer_tail() {
    assert_eq!(interleave(vec![1, 3, 5], vec![2, 4]), vec![1, 2, 3, 4, 5]);
    assert_eq!(interleave(vec![1], vec![2, 3, 4]), vec![1, 2, 3, 4]);
    assert_eq!(interleave(Vec::<i32>::new(), vec![1, 2]), vec![1, 2]);
    assert_eq!(interleave(vec![1, 2], Vec::<i32>::new()), vec![1, 2]);
}

/// An unnamed row on a gated page is reported as a census gap only when the
/// queue page could have held it. With the queue page full, the row may be a
/// queued one the page cut off, and the label must not raise the operator
/// signal for a node whose census is fine.
#[test]
fn a_full_queue_page_never_reads_as_a_census_gap() {
    let named = PinnedLocalCandidate {
        sandbox_id: SandboxId::new(),
        queued_artifact: Some(QueuedArtifact {
            artifact_id: LocalArtifactId::new(),
            artifact_kind: ArtifactKind::Full,
        }),
    };
    let unnamed = PinnedLocalCandidate {
        sandbox_id: SandboxId::new(),
        queued_artifact: None,
    };
    assert_eq!(
        gated_page_source(false, &[named, unnamed]),
        PinnedLocalSource::HistoryQueueIncomplete
    );
    assert_eq!(
        gated_page_source(true, &[named, unnamed]),
        PinnedLocalSource::Queue
    );
    assert_eq!(gated_page_source(false, &[named]), PinnedLocalSource::Queue);
}

/// A gentle drain never sends an unnamed backup: a row naming no artifact is
/// withheld there, and goes out unnamed only when the drain mode allows it. A
/// named row is always sent.
#[test]
fn a_gentle_drain_withholds_only_the_unnamed_backup() {
    let named = (LocalArtifactId::new(), ArtifactKind::Full);
    assert!(
        withholds_unnamed_backup(None, false),
        "unnamed under a gentle drain"
    );
    assert!(!withholds_unnamed_backup(None, true));
    for allow_current_instance in [false, true] {
        assert!(!withholds_unnamed_backup(
            Some(&named),
            allow_current_instance
        ));
    }
}

/// Shared seeds for node drain's Postgres tests, built from the store verbs
/// production runs. A seed fails when a guarded step matches no row. Where a
/// seed skips a read its production caller runs first, or runs two writes in
/// another order, its doc says so and names the row it leaves.
pub(in crate::node_drain) mod seed {
    use std::collections::BTreeMap;

    use pplx_space_accounts::{NodeId, OrgId, UserId};
    use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
    use pplx_space_cluster_pool::ClaimedSlotBindSource;
    use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID};
    use pplx_space_execution_spec::DiskIoLimits;
    use pplx_space_k8s_ids::PodUid;
    use pplx_space_k8s_node_id::Ec2InstanceId;
    use pplx_space_node_model::{NodeDrainMode, NodeRole};
    use pplx_space_node_registration_store::drain_write::{
        DrainColumnsUpdate, update_drain_columns,
    };
    use pplx_space_node_registration_store::{
        K8sNodeRegistration, K8sNodeRegistrationError, register_k8s_node,
    };
    use pplx_space_sandbox_model::{ExecutionGeneration, SandboxId, SandboxLifecycle};
    use pplx_space_sandbox_store::action_stamp::{
        ActionStamp, stamp_action_lifecycle, stamp_pooled_post_wake,
    };
    use pplx_space_sandbox_store::k8s_executions::pool_claim::insert_first_generation;
    use pplx_space_sandbox_store::{
        SandboxCreate, create, ingest, insert_pooled, insert_unplaced, k8s_executions, suspend,
        wake,
    };
    use pplx_space_sandbox_teardown::direct::observed_publication::{
        DegradedObservedState, write_degraded_observed_states,
    };
    use pplx_space_snapshot_model::{ArtifactKind, LocalArtifactId};
    use pplx_space_test_env::TestResult;
    use serde_json::json;
    use sqlx::PgPool;
    use uuid::Uuid;

    /// Register a Kubernetes worker as kube node sync does, under `name` and
    /// `uid`, at `address`, in `state`. `name` and `uid` land on its
    /// `node_k8s` row.
    pub(in crate::node_drain) async fn register_node(
        pool: &PgPool,
        node_id: NodeId,
        name: &str,
        uid: &str,
        address: &str,
        state: &str,
    ) -> TestResult {
        let instance = Ec2InstanceId::parse("i-0000000000000c0c0")
            .ok_or("synthetic instance id must parse")?;
        let registered = register_k8s_node(
            &mut *pool.acquire().await?,
            K8sNodeRegistration {
                node_id,
                name,
                uid,
                role: NodeRole::Worker,
                address: Some(address),
                state,
                manage_state: true,
                instance_id: Some(&instance),
            },
            |_| {},
        )
        .await?;
        if !registered {
            return Err(format!("registering node {node_id} must write its rows").into());
        }
        Ok(())
    }

    /// A registered Kubernetes worker with a synthetic name and UID.
    pub(in crate::node_drain) async fn worker(pool: &PgPool, address: &str) -> TestResult<NodeId> {
        let node_id = NodeId::new();
        let name = format!("worker-{}.synthetic.internal", node_id.as_uuid().simple());
        register_node(pool, node_id, &name, "uid-synthetic", address, "registered").await?;
        Ok(node_id)
    }

    /// Write `phase` (and `mode`) into `node_id`'s drain columns with the
    /// admin drain's column write, stamping `drain_started_at` with the
    /// database clock.
    pub(in crate::node_drain) async fn start_drain(
        pool: &PgPool,
        node_id: NodeId,
        phase: &'static str,
        mode: Option<NodeDrainMode>,
    ) -> TestResult {
        let written = update_drain_columns(
            pool,
            node_id,
            DrainColumnsUpdate {
                phase: Some(phase),
                set_started_at: true,
                clear_started_at: false,
                terminate_decrement_capacity: None,
                drain_mode: mode,
            },
        )
        .await?;
        if !written {
            return Err(format!("node {node_id} must exist to start a drain").into());
        }
        Ok(())
    }

    /// A registered Kubernetes worker whose drain is in `phase` under `mode`.
    pub(in crate::node_drain) async fn draining_worker(
        pool: &PgPool,
        address: &str,
        phase: &'static str,
        mode: Option<NodeDrainMode>,
    ) -> TestResult<NodeId> {
        let node_id = worker(pool, address).await?;
        start_drain(pool, node_id, phase, mode).await?;
        Ok(node_id)
    }

    /// Insert a Kubernetes sandbox of `org_id` as the API's create does:
    /// `creating` and unplaced.
    pub(in crate::node_drain) async fn create_in(
        pool: &PgPool,
        id: SandboxId,
        org_id: OrgId,
    ) -> TestResult {
        create_managed_by(pool, id, org_id, "k8s").await
    }

    /// Insert a sandbox of `org_id` managed by `managed_by` (`k8s`, or
    /// `space` for Direct) as the API's create does: `creating` and
    /// unplaced.
    pub(in crate::node_drain) async fn create_managed_by(
        pool: &PgPool,
        id: SandboxId,
        org_id: OrgId,
        managed_by: &str,
    ) -> TestResult {
        insert_unplaced(
            pool,
            &SandboxCreate {
                id,
                name: None,
                user_id: UserId::from_uuid(SEED_USER_ID),
                org_id,
                managed_by,
                template: "base",
                content_hash: "sha256:base",
                vcpu: None,
                memory_mib: None,
                disk_mib: None,
                disk_io_limits: DiskIoLimits::default(),
                env: &BTreeMap::new(),
                metadata: &BTreeMap::new(),
                auto_lifecycle: &AutoLifecyclePolicy::default(),
                network_policy_override_json: None,
                egress_profiles: &[],
                activating_client_id: None,
                tenant_id: Default::default(),
            },
            false,
            None,
            0,
        )
        .await?;
        Ok(())
    }

    /// [`create_in`] the seeded org.
    pub(in crate::node_drain) async fn create(pool: &PgPool, id: SandboxId) -> TestResult {
        create_in(pool, id, OrgId::from_uuid(SEED_ORG_ID)).await
    }

    /// Finish `id`'s create `started` on `node_id` as its active node only,
    /// leaving `placement_changed_at` unset.
    pub(in crate::node_drain) async fn finish_create_on(
        pool: &PgPool,
        id: SandboxId,
        node_id: Option<NodeId>,
    ) -> TestResult {
        let placement = if node_id.is_some() {
            "on_node"
        } else {
            "unplaced"
        };
        if !create::finalize_created(pool, id, "started", placement, node_id, true, None).await? {
            return Err(format!("sandbox {id}: the create's finalize matched no row").into());
        }
        Ok(())
    }

    /// Record `node_id` as `id`'s active and target node, `on_node`, as the
    /// pod placement does once Kubernetes schedules the pod there. Stamps
    /// `placement_changed_at`.
    pub(in crate::node_drain) async fn place_pod(
        pool: &PgPool,
        id: SandboxId,
        node_id: NodeId,
    ) -> TestResult {
        wake::record_pod_node_placement(&mut *pool.acquire().await?, id, node_id).await?;
        Ok(())
    }

    /// A Kubernetes sandbox of `org_id` whose pod was scheduled on `node_id`
    /// (active and target node) and whose create finished `started`.
    pub(in crate::node_drain) async fn started_on_in(
        pool: &PgPool,
        node_id: NodeId,
        org_id: OrgId,
    ) -> TestResult<SandboxId> {
        let id = SandboxId::new();
        create_in(pool, id, org_id).await?;
        place_pod(pool, id, node_id).await?;
        finish_create_on(pool, id, Some(node_id)).await?;
        Ok(id)
    }

    /// [`started_on_in`] the seeded org.
    pub(in crate::node_drain) async fn started_on(
        pool: &PgPool,
        node_id: NodeId,
    ) -> TestResult<SandboxId> {
        started_on_in(pool, node_id, OrgId::from_uuid(SEED_ORG_ID)).await
    }

    /// Write `stamp`'s post-action lifecycle over `id`, as the API's
    /// lifecycle dispatcher does after the action's substrate call.
    pub(in crate::node_drain) async fn stamp(
        pool: &PgPool,
        id: SandboxId,
        stamp: ActionStamp,
    ) -> TestResult {
        if !stamp_action_lifecycle(pool, id, stamp).await? {
            return Err(format!("sandbox {id}: the {stamp:?} stamp was refused").into());
        }
        Ok(())
    }

    /// A [`started_on`] sandbox moved to `lifecycle` by the stamp of the
    /// action that leaves it there: `started`, `paused` or `stopped`.
    pub(in crate::node_drain) async fn on_node_in(
        pool: &PgPool,
        node_id: NodeId,
        lifecycle: SandboxLifecycle,
    ) -> TestResult<SandboxId> {
        let id = started_on(pool, node_id).await?;
        match lifecycle {
            SandboxLifecycle::Started => {}
            SandboxLifecycle::Paused => stamp(pool, id, ActionStamp::Pause).await?,
            SandboxLifecycle::Stopped => stamp(pool, id, ActionStamp::Stop).await?,
            other => return Err(format!("no action stamp leaves a row {other:?}").into()),
        }
        Ok(id)
    }

    /// A Kubernetes sandbox adopted from a warm-pool slot on `slot_node`
    /// (`paused`, its active and target node the slot's), with the slot's pod
    /// as generation 1, then woken by the pooled create's post-wake stamp onto
    /// `woken_on`. The stamp moves only `active_node_id`, so the row is
    /// `started` with `slot_node` still its target, active on `woken_on` (or
    /// on no node for `None`).
    pub(in crate::node_drain) async fn pooled_and_woken(
        pool: &PgPool,
        slot_node: NodeId,
        woken_on: Option<NodeId>,
    ) -> TestResult<SandboxId> {
        let id = SandboxId::new();
        let mut tx = pool.begin().await?;
        insert_pooled(
            &mut *tx,
            &SandboxCreate {
                id,
                name: None,
                user_id: UserId::from_uuid(SEED_USER_ID),
                org_id: OrgId::from_uuid(SEED_ORG_ID),
                managed_by: "k8s",
                template: "base",
                content_hash: "sha256:base",
                vcpu: None,
                memory_mib: None,
                disk_mib: None,
                disk_io_limits: DiskIoLimits::default(),
                env: &BTreeMap::new(),
                metadata: &BTreeMap::new(),
                auto_lifecycle: &AutoLifecyclePolicy::default(),
                network_policy_override_json: None,
                egress_profiles: &[],
                activating_client_id: None,
                tenant_id: Default::default(),
            },
            Some(slot_node),
        )
        .await?;
        insert_first_generation(
            &mut *tx,
            id,
            &ClaimedSlotBindSource {
                pod_name: format!("space-sbx-{}", id.as_uuid().simple()),
                pod_namespace: "space".to_string(),
                pod_uid: Some("uid-pooled".to_string()),
                pod_ip: None,
                k8s_node_name: None,
            },
            Uuid::now_v7(),
        )
        .await?;
        tx.commit().await?;
        let mut tx = pool.begin().await?;
        if !stamp_pooled_post_wake(&mut *tx, id, woken_on).await? {
            return Err(format!("sandbox {id}: the pooled post-wake stamp was refused").into());
        }
        tx.commit().await?;
        Ok(id)
    }

    /// The pod a warm-pool claim binds to `sandbox_id`: generation 1, active
    /// and `running`, tracking `pod_uid` on `k8s_node_name`.
    pub(in crate::node_drain) async fn first_execution(
        pool: &PgPool,
        sandbox_id: SandboxId,
        pod_uid: Option<&str>,
        k8s_node_name: Option<&str>,
    ) -> TestResult {
        insert_first_generation(
            &mut *pool.acquire().await?,
            sandbox_id,
            &ClaimedSlotBindSource {
                pod_name: format!("space-sbx-{}", sandbox_id.as_uuid().simple()),
                pod_namespace: "space".to_string(),
                pod_uid: pod_uid.map(str::to_string),
                pod_ip: None,
                k8s_node_name: k8s_node_name.map(str::to_string),
            },
            Uuid::now_v7(),
        )
        .await?;
        Ok(())
    }

    /// Suspend `id` the way a Kubernetes suspend does once its node commits
    /// the artifact: claim `suspending` from `from` against the active
    /// generation-1 execution tracking `pod_uid`, record `artifact_id` (a
    /// full `suspend` artifact) on the row, and finalize, which retires the
    /// execution and leaves the row `suspended` and unplaced. The target
    /// node stays.
    pub(in crate::node_drain) async fn suspend_committed(
        pool: &PgPool,
        id: SandboxId,
        pod_uid: &str,
        from: SandboxLifecycle,
        artifact_id: LocalArtifactId,
    ) -> TestResult {
        let pod_uid = PodUid::parse(pod_uid)?;
        let generation = ExecutionGeneration::new(1)?;
        if !suspend::claim(pool, id, generation, &pod_uid, from).await? {
            return Err(format!("sandbox {id}: the suspend claim matched no row").into());
        }
        let mut tx = pool.begin().await?;
        if !suspend::record_committed_artifact(&mut *tx, id, artifact_id, ArtifactKind::Full)
            .await?
        {
            return Err(format!("sandbox {id}: the claimed row must still be suspending").into());
        }
        suspend::finalize_with_committed_artifact(&mut *tx, id, artifact_id, ArtifactKind::Full)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    /// A sandbox suspended from `started` on `node_id`: [`started_on`], its
    /// pod (tracking [`SUSPEND_POD_UID`]), then [`suspend_committed`].
    /// `suspended`, unplaced, `node_id` its target node, its suspend artifact
    /// recorded.
    pub(in crate::node_drain) async fn suspended_from(
        pool: &PgPool,
        node_id: NodeId,
    ) -> TestResult<SandboxId> {
        let id = started_on(pool, node_id).await?;
        first_execution(pool, id, Some(SUSPEND_POD_UID), None).await?;
        suspend_committed(
            pool,
            id,
            SUSPEND_POD_UID,
            SandboxLifecycle::Started,
            LocalArtifactId::new(),
        )
        .await?;
        Ok(id)
    }

    /// A sandbox suspended from `started` on `node_id` whose pod went missing
    /// before its node committed an artifact: claimed `suspending`, then the
    /// missing-pod finalize retires the execution and leaves the row
    /// `suspended`, unplaced, `node_id` its target node, with no current
    /// local artifact. Skips the eligibility read its production caller runs
    /// first; it leaves the legacy suspended row (no current local artifact)
    /// an older release's suspend left.
    pub(in crate::node_drain) async fn suspended_markerless(
        pool: &PgPool,
        node_id: NodeId,
    ) -> TestResult<SandboxId> {
        let id = started_on(pool, node_id).await?;
        first_execution(pool, id, Some(SUSPEND_POD_UID), None).await?;
        let pod_uid = PodUid::parse(SUSPEND_POD_UID)?;
        let generation = ExecutionGeneration::new(1)?;
        if !suspend::claim(pool, id, generation, &pod_uid, SandboxLifecycle::Started).await? {
            return Err(format!("sandbox {id}: the suspend claim matched no row").into());
        }
        let mut tx = pool.begin().await?;
        if !k8s_executions::retire::finish_active(&mut *tx, id, "suspended").await? {
            return Err(format!("sandbox {id}: no active execution to retire").into());
        }
        suspend::finalize_missing_pod_from_current_snapshot(&mut *tx, id, true).await?;
        tx.commit().await?;
        Ok(id)
    }

    /// The pod UID [`suspended_from`]'s execution tracks.
    pub(in crate::node_drain) const SUSPEND_POD_UID: &str = "uid-suspended-pod";

    /// Project the node's quarantine hold on `id`, which the row still holds
    /// in `from` on `node_id`, as the node-state publisher does.
    pub(in crate::node_drain) async fn quarantine(
        pool: &PgPool,
        node_id: NodeId,
        id: SandboxId,
        from: &str,
    ) -> TestResult {
        let flipped = ingest::mark_published_quarantined(
            pool,
            node_id,
            json!([{ "sandbox_id": id, "from_lifecycle": from }]),
        )
        .await?;
        if flipped != [id] {
            return Err(format!("sandbox {id}: the quarantine projection matched no row").into());
        }
        Ok(())
    }

    /// Project the node's `failed` report on `id`, active on `node_id`, as
    /// the node-state publisher does.
    pub(in crate::node_drain) async fn fail(
        pool: &PgPool,
        node_id: NodeId,
        id: SandboxId,
    ) -> TestResult {
        let failed = ingest::mark_published_failed(
            pool,
            node_id,
            json!([{ "sandbox_id": id, "published_lifecycle": "failed" }]),
        )
        .await?;
        if failed.len() != 1 {
            return Err(format!("sandbox {id}: the failed projection matched no row").into());
        }
        Ok(())
    }

    /// `node_id`'s publication reporting `sandbox_id` in `status`, as a
    /// publication degraded to a status alone writes it. The sandbox must be
    /// active on `node_id`: the publication skips one placed elsewhere.
    pub(in crate::node_drain) async fn observe(
        pool: &PgPool,
        sandbox_id: SandboxId,
        node_id: NodeId,
        status: &str,
    ) -> TestResult {
        let written = write_degraded_observed_states(
            pool,
            node_id,
            &[DegradedObservedState {
                sandbox_id,
                status: Some(status.to_owned()),
            }],
        )
        .await?;
        if written != [sandbox_id] {
            return Err(format!("the publication wrote {written:?}, not {sandbox_id}").into());
        }
        Ok(())
    }

    /// Whether `node_id` is tombstoned, as registration reads it: it refuses
    /// a tombstoned node before it writes anything. The registration runs in
    /// a transaction this rolls back, so nothing it would write stays.
    pub(in crate::node_drain) async fn tombstoned(
        pool: &PgPool,
        node_id: NodeId,
    ) -> TestResult<bool> {
        let instance = Ec2InstanceId::parse("i-0000000000000c0c0")
            .ok_or("synthetic instance id must parse")?;
        let mut tx = pool.begin().await?;
        let outcome = register_k8s_node(
            &mut *tx,
            K8sNodeRegistration {
                node_id,
                name: "worker-tombstone-probe.synthetic.internal",
                uid: "uid-tombstone-probe",
                role: NodeRole::Worker,
                address: Some("10.0.0.250"),
                state: "registered",
                manage_state: true,
                instance_id: Some(&instance),
            },
            |_| {},
        )
        .await;
        tx.rollback().await?;
        // The tombstone gate runs first: any other outcome passed it.
        match outcome {
            Err(
                K8sNodeRegistrationError::Tombstoned
                | K8sNodeRegistrationError::TombstonedDuringRegistration,
            ) => Ok(true),
            Err(error @ K8sNodeRegistrationError::Query { .. }) => Err(error.into()),
            Ok(_)
            | Err(
                K8sNodeRegistrationError::NotKubernetes
                | K8sNodeRegistrationError::AwaitingInstance,
            ) => Ok(false),
        }
    }
}
