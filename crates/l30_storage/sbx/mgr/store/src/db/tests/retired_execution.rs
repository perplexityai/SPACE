use super::*;
use crate::db::cleanup_jobs::{self, CleanupEligibility, CleanupOutcome};

#[test]
fn retirement_survives_dispatch_loss_completion_and_old_receipt_pruning() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("worker.db");
    create_test_schema_on_disk(&path);
    let open = || Connection::open_at(&path).unwrap();
    let sandbox = SandboxId::new();
    let id = sandbox.to_string();
    let generation = ExecutionGeneration::new(1).unwrap();
    let next = ExecutionGeneration::new(2).unwrap();
    let pin = LocalArtifactId::new();
    let job = {
        let db = open();
        fixture::insert_test_sandbox(&db, &id, SandboxState::Paused);
        let mut fields = runtime_fields(generation);
        let route = &mut fields.space_api_route_identity;
        route.current_node_id = Some(pplx_space_accounts::NodeId::from_uuid(uuid::Uuid::now_v7()));
        route.substrate_kind = Some(NodeManagedBy::Kubernetes);
        route.route_generation = Some(RouteGeneration::new(1).unwrap());
        route.pod_uid = Some(PodUid::parse("pod-a").unwrap());
        route.activation_attempt_id = Some(SandboxActivationAttemptId::new());
        update_runtime_fields(&db, sandbox, fields).unwrap();
        let row = || get_sandbox(&db, &id).unwrap().unwrap();
        let resident = row();
        assert!(begin_suspend(&db, &id, pin).unwrap());
        assert!(rollback_published_suspend_to_paused(&db, &resident, pin, "snapshot").unwrap());
        let artifact = get_local_artifact(&db, pin).unwrap().unwrap();
        let mut stale = row();
        stale.node_execution_id = Some(SandboxActivationAttemptId::new());
        assert!(
            claim_retired_resident(&db, &stale, &artifact, None)
                .unwrap()
                .is_none()
        );
        let mut stale = row();
        stale.space_api_route_identity.execution_generation = Some(next);
        assert!(
            claim_retired_resident(&db, &stale, &artifact, None)
                .unwrap()
                .is_none()
        );
        let observed = row();
        // A producer can acquire the artifact after the control-plane read.
        // Neither a restore nor an upload being cancelled is quiescent.
        assert_eq!(
            local_artifact_leases::mark_artifact_restoring(&db, &pin.to_string()).unwrap(),
            1
        );
        assert!(
            claim_retired_resident(&db, &observed, &artifact, None)
                .unwrap()
                .is_none()
        );
        local_artifact_leases::release_restoring_artifact(&db, &pin.to_string()).unwrap();
        db.execute(
            "INSERT INTO jobs (job_id, kind, status, payload, subject_id, created_at)
             VALUES (?1, 'snapshot_upload', 'running', '{}', ?2, '1')",
            params![uuid::Uuid::now_v7().to_string(), id],
        )
        .unwrap();
        assert!(
            claim_retired_resident(&db, &observed, &artifact, None)
                .unwrap()
                .is_none()
        );
        db.execute(
            "UPDATE jobs SET status = 'cancelling' WHERE kind = 'snapshot_upload'",
            [],
        )
        .unwrap();
        assert!(
            claim_retired_resident(&db, &observed, &artifact, None)
                .unwrap()
                .is_none()
        );
        db.execute(
            "UPDATE jobs SET status = 'cancelled' WHERE kind = 'snapshot_upload'",
            [],
        )
        .unwrap();
        let job = claim_retired_resident(&db, &observed, &artifact, None)
            .unwrap()
            .unwrap();
        assert!(
            claim_retired_resident(&db, &observed, &artifact, None)
                .unwrap()
                .is_none()
        );
        db.execute(
            "UPDATE sandboxes SET state = 'started' WHERE id = ?1",
            [&id],
        )
        .expect_err("even an older writer cannot replace the claimed runtime");
        assert!(!execution_delete_receipt_covers(&db, &id, generation).unwrap());
        assert!(cleanup_jobs::mark_running(&db, &job).unwrap());
        job
    };
    let work = {
        let db = open();
        assert_eq!(cleanup_jobs::reset_running(&db).unwrap(), 1);
        let work =
            cleanup_jobs::decode(&read::cleanup_job(&db, &job).unwrap().unwrap().payload).unwrap();
        assert!(matches!(
            cleanup_jobs::eligibility(&db, &work).unwrap(),
            CleanupEligibility::Runnable
        ));
        assert!(cleanup_jobs::mark_running(&db, &job).unwrap());
        let fence = node_execution_fence(&db, &id).unwrap().unwrap();
        assert!(acknowledge_node_cleanup(&db, &id, fence, None).unwrap());
        work
    };
    let db = open();
    assert!(!execution_delete_receipt_covers(&db, &id, generation).unwrap());
    assert!(matches!(
        cleanup_jobs::eligibility(&db, &work).unwrap(),
        CleanupEligibility::Runnable
    ));
    complete_row_intent_cleanup_for_job(
        &db,
        &id,
        CleanupCompletion::DeleteRow,
        None,
        None,
        Some(&job),
    )
    .unwrap();
    assert!(matches!(
        cleanup_jobs::eligibility(&db, &work).unwrap(),
        CleanupEligibility::Finished(CleanupOutcome::AlreadyApplied)
    ));
    assert!(!execution_delete_receipt_covers(&db, &id, next).unwrap());
    // Previous binaries prune indiscriminately. Expiring a teardown answer
    // must not let a delayed first activation through after image rollback.
    test_fixtures::aged::delete_receipt_recorded_at(&db, &id, 1);
    db.execute(
        "DELETE FROM sandbox_execution_delete_receipts WHERE deleted_at < ?1",
        [2],
    )
    .unwrap();
    assert!(!execution_delete_receipt_covers(&db, &id, generation).unwrap());
    let create = |execution_generation| {
        let params = TestSandboxInsert::new(&id, "resident", SandboxState::Creating);
        insert_sandbox_with_cleanup_episode_and_route_evidence(
            &db,
            params.insert_params(
                &SandboxRuntimeLabel::parse(params.uuid8.clone()).unwrap(),
                &SandboxOwner::parse(params.user.clone()).unwrap(),
            ),
            CleanupEpisodeSpec {
                id: SandboxCleanupEpisodeId::new(),
                completion: CleanupCompletion::DeleteRow,
                keep_filesystem: false,
                entered_from_state: None,
                activation_state: SandboxState::Creating,
                execution_generation,
                activation_attempt_id: Some(SandboxActivationAttemptId::new()),
            },
            None,
            None,
            None,
        )
    };
    create(None).expect_err("a legacy activation cannot prove its generation");
    create(Some(generation)).expect_err("the retired generation cannot allocate");
    assert!(get_sandbox(&db, &id).unwrap().is_none());
    // Both numbers clear the floor, but together they name no single successor.
    let conflict = db.execute(
        "INSERT INTO sandbox_cleanup_episodes (
             sandbox_id, cleanup_id, completion, keep_filesystem, phase,
             activation_state, created_at, execution_generation, recovery_execution_generation
         ) VALUES (?1, ?2, 'mark_suspended', TRUE, 'armed', 'restoring', 0, 2, 3)",
        params![id, SandboxCleanupEpisodeId::new().to_string()],
    );
    assert_eq!(
        conflict.unwrap_err().to_string(),
        "execution retired on this node"
    );
    for (state, kind) in [
        (SandboxState::Created, ActivationKind::ColdStart),
        (SandboxState::Suspended, ActivationKind::Restore),
    ] {
        fixture::insert_test_sandbox(&db, &id, state);
        begin_activation(&db, &id, state, kind, Some(generation), None)
            .expect_err("a delayed start or restore cannot allocate");
        assert!(
            get_sandbox(&db, &id)
                .unwrap()
                .unwrap()
                .state
                .is_unowned(state)
        );
        delete_sandbox(&db, &id).unwrap();
    }
    create(Some(next)).unwrap();
}
