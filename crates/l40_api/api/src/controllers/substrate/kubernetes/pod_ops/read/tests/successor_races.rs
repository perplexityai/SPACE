use super::*;

#[derive(Clone, Copy, PartialEq, Eq)]
enum SameGenerationSuccessorRace {
    CacheMiss404,
    CachedTerminalUncached404,
    TerminalDeletePreconditionConflict,
    TwoPassTerminalDeletePreconditionConflict,
    TerminalDeletedThenSuccessorPersisted,
    UnpersistedTerminalForeignUid,
    TwoPassMissingPodRaceBlocksUnfencedRetire,
    TwoPassTerminalRaceBlocksUnfencedRetire,
    TwoPassFailedRecoveryRaceBlocksUnfencedRetire,
    TwoPassConcurrentRetireDeactivation,
}

#[rstest::rstest]
#[case::cache_miss_404(SameGenerationSuccessorRace::CacheMiss404)]
#[case::cached_terminal_uncached_404(SameGenerationSuccessorRace::CachedTerminalUncached404)]
#[case::terminal_delete_precondition_conflict(
    SameGenerationSuccessorRace::TerminalDeletePreconditionConflict
)]
#[case::two_pass_terminal_delete_precondition_conflict(
    SameGenerationSuccessorRace::TwoPassTerminalDeletePreconditionConflict
)]
#[case::terminal_deleted_then_successor_persisted(
    SameGenerationSuccessorRace::TerminalDeletedThenSuccessorPersisted
)]
#[case::unpersisted_terminal_foreign_uid(
    SameGenerationSuccessorRace::UnpersistedTerminalForeignUid
)]
#[case::two_pass_missing_pod_race_blocks_unfenced_retire(
    SameGenerationSuccessorRace::TwoPassMissingPodRaceBlocksUnfencedRetire
)]
#[case::two_pass_terminal_race_blocks_unfenced_retire(
    SameGenerationSuccessorRace::TwoPassTerminalRaceBlocksUnfencedRetire
)]
#[case::two_pass_failed_recovery_race_blocks_unfenced_retire(
    SameGenerationSuccessorRace::TwoPassFailedRecoveryRaceBlocksUnfencedRetire
)]
#[case::two_pass_concurrent_retire_deactivation(
    SameGenerationSuccessorRace::TwoPassConcurrentRetireDeactivation
)]
#[tokio::test(flavor = "current_thread")]
async fn resolve_pod_instance_404_preserves_and_reresolves_same_generation_successor_pod(
    #[case] race: SameGenerationSuccessorRace,
) -> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    insert_test_sandbox_row(&db.pool, sandbox_id, "running").await?;
    insert_k8s_execution(
        &db.pool,
        sandbox_id,
        1,
        POD_NAME,
        "uid-1",
        Some(TEST_POD_IP),
        true,
    )
    .await?;
    if race == SameGenerationSuccessorRace::TwoPassFailedRecoveryRaceBlocksUnfencedRetire {
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions
                SET state = 'recovery_failed'
              WHERE sandbox_id = $1 AND generation = 1 AND active"
        ))
        .bind(sandbox_id)
        .execute(&db.pool)
        .await?;
    }

    let terminal_predecessor = test_pod(POD_NAME, "uid-1", sandbox_id, "Failed", None, None);
    let terminal_foreign = test_pod(POD_NAME, "uid-2", sandbox_id, "Failed", None, None);
    let successor_ip = "10.244.0.99";
    let final_successor_ip = "10.244.0.100";
    let successor_pod = test_pod(
        POD_NAME,
        "uid-2",
        sandbox_id,
        "Running",
        Some(successor_ip),
        None,
    );
    let cached = match race {
        SameGenerationSuccessorRace::CacheMiss404
        | SameGenerationSuccessorRace::TwoPassMissingPodRaceBlocksUnfencedRetire
        | SameGenerationSuccessorRace::TwoPassFailedRecoveryRaceBlocksUnfencedRetire
        | SameGenerationSuccessorRace::TwoPassConcurrentRetireDeactivation => vec![],
        SameGenerationSuccessorRace::CachedTerminalUncached404
        | SameGenerationSuccessorRace::TerminalDeletePreconditionConflict
        | SameGenerationSuccessorRace::TwoPassTerminalDeletePreconditionConflict
        | SameGenerationSuccessorRace::TerminalDeletedThenSuccessorPersisted
        | SameGenerationSuccessorRace::TwoPassTerminalRaceBlocksUnfencedRetire => {
            vec![terminal_predecessor.clone()]
        }
        SameGenerationSuccessorRace::UnpersistedTerminalForeignUid => {
            vec![terminal_foreign.clone()]
        }
    };
    let pool_for_client = db.pool.clone();
    let gets = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let gets_for_client = std::sync::Arc::clone(&gets);
    let deletes = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let deletes_for_client = std::sync::Arc::clone(&deletes);
    let delete_received = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let delete_received_for_client = std::sync::Arc::clone(&delete_received);
    let shared_feed: std::sync::Arc<std::sync::Mutex<Option<PodCacheFeed>>> =
        std::sync::Arc::default();
    let feed_for_client = std::sync::Arc::clone(&shared_feed);
    let (client, log) =
        crate::controllers::substrate::kubernetes::scripted_test_doubles::scripted_kube_client_async(
            move |req| {
                let pool = pool_for_client.clone();
                let gets = std::sync::Arc::clone(&gets_for_client);
                let deletes = std::sync::Arc::clone(&deletes_for_client);
                let delete_received = std::sync::Arc::clone(&delete_received_for_client);
                let feed = std::sync::Arc::clone(&feed_for_client);
                let terminal_predecessor = terminal_predecessor.clone();
                let terminal_foreign = terminal_foreign.clone();
                let successor_pod = successor_pod.clone();
                async move {
                    if req.method == Method::DELETE && req.path == pod_path(POD_NAME) {
                        let delete_idx = deletes.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        let expected_delete_uid = match race {
                            SameGenerationSuccessorRace::UnpersistedTerminalForeignUid => "uid-2",
                            SameGenerationSuccessorRace::TwoPassTerminalRaceBlocksUnfencedRetire
                            | SameGenerationSuccessorRace::TwoPassTerminalDeletePreconditionConflict
                                if delete_idx == 1 =>
                            {
                                "uid-2"
                            }
                            _ => "uid-1",
                        };
                        assert_eq!(
                            req.body
                                .as_ref()
                                .and_then(|body| body.pointer("/preconditions/uid"))
                                .and_then(serde_json::Value::as_str),
                            Some(expected_delete_uid),
                            "terminal pod DELETE must carry the observed pod UID precondition (never unfenced sweep)"
                        );
                        delete_received.store(true, std::sync::atomic::Ordering::SeqCst);
                        if race == SameGenerationSuccessorRace::TwoPassTerminalRaceBlocksUnfencedRetire
                        {
                            let (next_uid, next_ip, deleted_pod) = if delete_idx == 0 {
                                ("uid-2", successor_ip, terminal_predecessor.clone())
                            } else {
                                ("uid-3", final_successor_ip, terminal_foreign.clone())
                            };
                            sqlx::query(sql!(
                                "UPDATE sandbox_k8s_executions
                                    SET pod_uid = $2,
                                        pod_ip = $3::INET
                                  WHERE sandbox_id = $1 AND generation = 1 AND active"
                            ))
                            .bind(sandbox_id)
                            .bind(next_uid)
                            .bind(next_ip)
                            .execute(&pool)
                            .await
                            .expect("advance same-generation successor pod UID on DELETE");
                            if let Some(feed) = feed.lock().unwrap().as_mut() {
                                feed.delete(deleted_pod);
                            }
                            return kube_status(StatusCode::OK, "Success");
                        }
                        if !matches!(
                            race,
                            SameGenerationSuccessorRace::UnpersistedTerminalForeignUid
                                | SameGenerationSuccessorRace::TerminalDeletePreconditionConflict
                        ) && !(race
                            == SameGenerationSuccessorRace::TwoPassTerminalDeletePreconditionConflict
                            && delete_idx > 0)
                        {
                            sqlx::query(sql!(
                                "UPDATE sandbox_k8s_executions
                                    SET pod_uid = 'uid-2',
                                        pod_ip = $2::INET
                                  WHERE sandbox_id = $1 AND generation = 1 AND active"
                            ))
                            .bind(sandbox_id)
                            .bind(successor_ip)
                            .execute(&pool)
                            .await
                            .expect("update same-generation successor pod UID on DELETE");
                        }
                        return match race {
                            SameGenerationSuccessorRace::TerminalDeletePreconditionConflict
                            | SameGenerationSuccessorRace::TwoPassTerminalDeletePreconditionConflict => {
                                if let Some(feed) = feed.lock().unwrap().as_mut() {
                                    feed.delete(terminal_predecessor);
                                }
                                kube_status(StatusCode::CONFLICT, "Conflict")
                            }
                            SameGenerationSuccessorRace::UnpersistedTerminalForeignUid => {
                                if let Some(feed) = feed.lock().unwrap().as_mut() {
                                    feed.delete(terminal_foreign);
                                }
                                kube_status(StatusCode::OK, "Success")
                            }
                            _ => {
                                if let Some(feed) = feed.lock().unwrap().as_mut() {
                                    feed.delete(terminal_predecessor);
                                }
                                kube_status(StatusCode::OK, "Success")
                            }
                        };
                    }
                    if req.method != Method::GET || req.path != pod_path(POD_NAME) {
                        return kube_status(StatusCode::BAD_REQUEST, "BadRequest");
                    }
                    let get_idx = gets.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    match race {
                        SameGenerationSuccessorRace::CacheMiss404
                        | SameGenerationSuccessorRace::CachedTerminalUncached404 => {
                            if get_idx == 0 {
                                sqlx::query(sql!(
                                    "UPDATE sandbox_k8s_executions
                                        SET pod_uid = 'uid-2',
                                            pod_ip = $2::INET
                                      WHERE sandbox_id = $1 AND generation = 1 AND active"
                                ))
                                .bind(sandbox_id)
                                .bind(successor_ip)
                                .execute(&pool)
                                .await
                                .expect("update same-generation successor pod UID");
                                kube_status(StatusCode::NOT_FOUND, "NotFound")
                            } else {
                                pod_reply(&successor_pod)
                            }
                        }
                        SameGenerationSuccessorRace::TwoPassMissingPodRaceBlocksUnfencedRetire
                        | SameGenerationSuccessorRace::TwoPassFailedRecoveryRaceBlocksUnfencedRetire => {
                            let (next_uid, next_ip) = if get_idx == 0 {
                                ("uid-2", successor_ip)
                            } else {
                                ("uid-3", final_successor_ip)
                            };
                            sqlx::query(sql!(
                                "UPDATE sandbox_k8s_executions
                                    SET pod_uid = $2,
                                        pod_ip = $3::INET
                                  WHERE sandbox_id = $1 AND generation = 1 AND active"
                            ))
                            .bind(sandbox_id)
                            .bind(next_uid)
                            .bind(next_ip)
                            .execute(&pool)
                            .await
                            .expect("advance same-generation successor pod UID across both passes");
                            kube_status(StatusCode::NOT_FOUND, "NotFound")
                        }
                        SameGenerationSuccessorRace::TwoPassConcurrentRetireDeactivation => {
                            if get_idx == 0 {
                                let promoted = sqlx::query(sql!(
                                    "UPDATE sandbox_k8s_executions
                                        SET pod_uid = 'uid-2',
                                            pod_ip = $2::INET
                                      WHERE sandbox_id = $1 AND generation = 1 AND active"
                                ))
                                .bind(sandbox_id)
                                .bind(successor_ip)
                                .execute(&pool)
                                .await
                                .expect("advance pod UID on first pass")
                                .rows_affected();
                                assert_eq!(promoted, 1, "first pass must advance active UID to uid-2");
                            } else {
                                let deactivated = sqlx::query(sql!(
                                    "UPDATE sandbox_k8s_executions
                                        SET active = FALSE
                                      WHERE sandbox_id = $1 AND generation = 1 AND active
                                        AND pod_uid = 'uid-2'"
                                ))
                                .bind(sandbox_id)
                                .execute(&pool)
                                .await
                                .expect("deactivate execution row concurrently on second pass")
                                .rows_affected();
                                assert_eq!(
                                    deactivated, 1,
                                    "second pass must deactivate the uid-2 row advanced on pass 1"
                                );
                            }
                            kube_status(StatusCode::NOT_FOUND, "NotFound")
                        }
                        SameGenerationSuccessorRace::TwoPassTerminalRaceBlocksUnfencedRetire
                        | SameGenerationSuccessorRace::TwoPassTerminalDeletePreconditionConflict => {
                            match deletes.load(std::sync::atomic::Ordering::SeqCst) {
                                0 => pod_reply(&terminal_predecessor),
                                1 => pod_reply(&terminal_foreign),
                                _ => kube_status(StatusCode::NOT_FOUND, "NotFound"),
                            }
                        }
                        SameGenerationSuccessorRace::TerminalDeletePreconditionConflict
                        | SameGenerationSuccessorRace::TerminalDeletedThenSuccessorPersisted => {
                            if !delete_received.load(std::sync::atomic::Ordering::SeqCst) {
                                pod_reply(&terminal_predecessor)
                            } else {
                                pod_reply(&successor_pod)
                            }
                        }
                        SameGenerationSuccessorRace::UnpersistedTerminalForeignUid => {
                            if !delete_received.load(std::sync::atomic::Ordering::SeqCst) {
                                pod_reply(&terminal_foreign)
                            } else {
                                kube_status(StatusCode::NOT_FOUND, "NotFound")
                            }
                        }
                    }
                }
            },
        );
    let (mut substrate, feed) = substrate_with_feed_and_client(db.pool.clone(), cached, client);
    *shared_feed.lock().unwrap() = Some(feed);
    substrate.budgets.reflector_wait = Duration::from_millis(20);

    match race {
        SameGenerationSuccessorRace::TwoPassMissingPodRaceBlocksUnfencedRetire
        | SameGenerationSuccessorRace::TwoPassTerminalRaceBlocksUnfencedRetire
        | SameGenerationSuccessorRace::TwoPassFailedRecoveryRaceBlocksUnfencedRetire => {
            let err = SubstrateAdapter::retire_execution(
                &substrate,
                RetireExecutionRequest {
                    sandbox_id,
                    fence: RetireFence::Unobserved,
                    stop_route: RetireStopRoute::Execution,
                },
            )
            .await
            .expect_err(
                "two-pass cleanup CAS mismatch must stop unfenced retire before sweeping successor",
            );
            assert!(
                matches!(err, SubstrateError::Unavailable { .. }),
                "expected retryable Unavailable when cleanup loses CAS on both passes, got {err:?}"
            );
            assert!(
                !is_nodemgr_unreachable(&err),
                "execution-fence CAS mismatch must not be misclassified as nodemgr transport failure: {err:?}"
            );
            let expected_fenced_deletes = usize::from(
                race == SameGenerationSuccessorRace::TwoPassTerminalRaceBlocksUnfencedRetire,
            ) * 2;
            assert_eq!(
                requests_matching(&log, &Method::DELETE).len(),
                expected_fenced_deletes,
                "unfenced retire must abort before issuing any unfenced pod sweep against uid-3"
            );
        }
        _ => {
            let outcome = substrate.resolve_pod_instance_classified(sandbox_id).await;
            match race {
                SameGenerationSuccessorRace::TerminalDeletePreconditionConflict => {
                    let resolved = outcome
                        .map_err(ResolvePodInstanceError::into_substrate_error)?
                        .expect(
                            "409 PreconditionFailed on terminal pod DELETE must re-resolve the live replacement pod even before record_pod_metadata updates Postgres",
                        );
                    assert_eq!(resolved.ip.to_string(), successor_ip);
                    assert_eq!(resolved.pod_uid.as_ref().map(PodUid::as_str), Some("uid-2"));
                    assert_eq!(requests_matching(&log, &Method::DELETE).len(), 1);
                }
                SameGenerationSuccessorRace::TwoPassTerminalDeletePreconditionConflict => {
                    let err = outcome.expect_err(
                        "two-pass UID precondition conflict must return retryable error",
                    );
                    assert!(
                        !delete_can_skip_runtime_cleanup(&err),
                        "terminal DELETE precondition conflict must not let unfenced teardown skip runtime cleanup"
                    );
                    let err = err.into_substrate_error();
                    assert!(
                        matches!(err, SubstrateError::Unavailable { .. }),
                        "expected retryable Unavailable on exhausted terminal DELETE precondition conflict, got {err:?}"
                    );
                    assert_eq!(requests_matching(&log, &Method::DELETE).len(), 2);
                }
                SameGenerationSuccessorRace::CacheMiss404
                | SameGenerationSuccessorRace::CachedTerminalUncached404 => {
                    let resolved = outcome
                        .map_err(ResolvePodInstanceError::into_substrate_error)?
                        .expect("404 for stale UID must preserve and re-resolve same-generation successor");
                    assert_eq!(resolved.ip.to_string(), successor_ip);
                    assert_eq!(resolved.pod_uid.as_ref().map(PodUid::as_str), Some("uid-2"));
                    assert!(
                        requests_matching(&log, &Method::DELETE).is_empty(),
                        "authoritative 404 must retire missing pod without issuing an unfenced DELETE"
                    );
                    assert_eq!(gets.load(std::sync::atomic::Ordering::SeqCst), 2);
                }
                SameGenerationSuccessorRace::TerminalDeletedThenSuccessorPersisted => {
                    let resolved = outcome
                        .map_err(ResolvePodInstanceError::into_substrate_error)?
                        .expect(
                            "UID-fenced terminal cleanup must skip successor DB row and re-resolve uid-2",
                        );
                    assert_eq!(resolved.ip.to_string(), successor_ip);
                    assert_eq!(resolved.pod_uid.as_ref().map(PodUid::as_str), Some("uid-2"));
                    assert_eq!(requests_matching(&log, &Method::DELETE).len(), 1);
                }
                SameGenerationSuccessorRace::UnpersistedTerminalForeignUid => {
                    let resolved =
                        outcome.map_err(ResolvePodInstanceError::into_substrate_error)?;
                    assert!(
                        resolved.is_none(),
                        "unpersisted foreign-UID terminal pod must be deleted and retire stale uid-1 tracking"
                    );
                    assert_eq!(requests_matching(&log, &Method::DELETE).len(), 1);
                    assert_eq!(gets.load(std::sync::atomic::Ordering::SeqCst), 3);
                }
                SameGenerationSuccessorRace::TwoPassConcurrentRetireDeactivation => {
                    let resolved =
                        outcome.map_err(ResolvePodInstanceError::into_substrate_error)?;
                    assert!(
                        resolved.is_none(),
                        "concurrent deactivation on second pass must settle as Ok(None)"
                    );
                    assert_eq!(
                        gets.load(std::sync::atomic::Ordering::SeqCst),
                        2,
                        "expected exactly two pod GETs before classify_exhausted_cleanup_cas_mismatch settled as Inactive"
                    );
                }
                SameGenerationSuccessorRace::TwoPassMissingPodRaceBlocksUnfencedRetire
                | SameGenerationSuccessorRace::TwoPassTerminalRaceBlocksUnfencedRetire
                | SameGenerationSuccessorRace::TwoPassFailedRecoveryRaceBlocksUnfencedRetire => {
                    unreachable!("handled above")
                }
            }
        }
    }

    let active_uid: Option<Option<String>> = sqlx::query_scalar(sql!(
        "SELECT pod_uid FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active"
    ))
    .bind(sandbox_id)
    .fetch_optional(&db.pool)
    .await?;
    match race {
        SameGenerationSuccessorRace::UnpersistedTerminalForeignUid
        | SameGenerationSuccessorRace::TwoPassConcurrentRetireDeactivation => {
            assert_eq!(
                active_uid, None,
                "terminal cleanup or concurrent deactivation must leave no active execution row"
            );
        }
        SameGenerationSuccessorRace::TwoPassMissingPodRaceBlocksUnfencedRetire
        | SameGenerationSuccessorRace::TwoPassTerminalRaceBlocksUnfencedRetire
        | SameGenerationSuccessorRace::TwoPassFailedRecoveryRaceBlocksUnfencedRetire => {
            assert_eq!(
                active_uid.as_ref().and_then(Option::as_deref),
                Some("uid-3"),
                "active uid-3 successor tracking must remain intact when cleanup loses CAS on both passes"
            );
        }
        _ => {
            assert_eq!(
                active_uid.as_ref().and_then(Option::as_deref),
                Some("uid-2")
            );
        }
    }
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum NoReachableRuntimeGuardCase {
    BoundPodWithStaleUnschedulableCondition,
    CachedUnschedulablePredecessorReverifiesToRunningSuccessor,
    CachedUnreachableNodePredecessorReverifiesToRunningSuccessor,
    UncachedUnreachableNodePredecessorReplacedDuringNodeGet,
    StaleRestoreMissingPodRefreshesLeaseInFlight,
    StaleRestoreUnschedulablePodRefreshesLeaseInFlight,
}

#[rstest::rstest]
#[case::bound_pod_with_stale_unschedulable_condition(
    NoReachableRuntimeGuardCase::BoundPodWithStaleUnschedulableCondition
)]
#[case::cached_unschedulable_predecessor_reverifies_to_running_successor(
    NoReachableRuntimeGuardCase::CachedUnschedulablePredecessorReverifiesToRunningSuccessor
)]
#[case::cached_unreachable_node_predecessor_reverifies_to_running_successor(
    NoReachableRuntimeGuardCase::CachedUnreachableNodePredecessorReverifiesToRunningSuccessor
)]
#[case::uncached_unreachable_node_predecessor_replaced_during_node_get(
    NoReachableRuntimeGuardCase::UncachedUnreachableNodePredecessorReplacedDuringNodeGet
)]
#[case::stale_restore_missing_pod_refreshes_lease_in_flight(
    NoReachableRuntimeGuardCase::StaleRestoreMissingPodRefreshesLeaseInFlight
)]
#[case::stale_restore_unschedulable_pod_refreshes_lease_in_flight(
    NoReachableRuntimeGuardCase::StaleRestoreUnschedulablePodRefreshesLeaseInFlight
)]
#[tokio::test(flavor = "current_thread")]
async fn resolve_pod_instance_guards_no_reachable_runtime_against_bound_or_superseded_pods(
    #[case] case: NoReachableRuntimeGuardCase,
) -> TestResult {
    const DEAD_NODE: &str = "dead-worker-node";

    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let stale_restore_lease_refresh = matches!(
        case,
        NoReachableRuntimeGuardCase::StaleRestoreMissingPodRefreshesLeaseInFlight
            | NoReachableRuntimeGuardCase::StaleRestoreUnschedulablePodRefreshesLeaseInFlight
    );
    let lifecycle = if stale_restore_lease_refresh {
        "restoring"
    } else {
        "running"
    };
    insert_test_sandbox_row(&db.pool, sandbox_id, lifecycle).await?;

    if stale_restore_lease_refresh {
        sqlx::query(sql!(
            "INSERT INTO sandbox_k8s_executions
                (sandbox_id, generation, pod_name, pod_namespace, state, active, updated_at)
             VALUES ($1, 1, $2, 'space', 'creating', TRUE, NOW() - INTERVAL '301 seconds')"
        ))
        .bind(sandbox_id)
        .bind(POD_NAME)
        .execute(&db.pool)
        .await?;
    } else {
        let initial_uid = match case {
            NoReachableRuntimeGuardCase::BoundPodWithStaleUnschedulableCondition => "uid-2",
            NoReachableRuntimeGuardCase::CachedUnschedulablePredecessorReverifiesToRunningSuccessor
            | NoReachableRuntimeGuardCase::CachedUnreachableNodePredecessorReverifiesToRunningSuccessor
            | NoReachableRuntimeGuardCase::UncachedUnreachableNodePredecessorReplacedDuringNodeGet => {
                "uid-1"
            }
            NoReachableRuntimeGuardCase::StaleRestoreMissingPodRefreshesLeaseInFlight
            | NoReachableRuntimeGuardCase::StaleRestoreUnschedulablePodRefreshesLeaseInFlight => {
                unreachable!()
            }
        };
        let initial_ip = match case {
            NoReachableRuntimeGuardCase::CachedUnreachableNodePredecessorReverifiesToRunningSuccessor
            | NoReachableRuntimeGuardCase::UncachedUnreachableNodePredecessorReplacedDuringNodeGet => {
                Some("192.0.2.99")
            }
            _ => None,
        };
        insert_k8s_execution(
            &db.pool,
            sandbox_id,
            1,
            POD_NAME,
            initial_uid,
            initial_ip,
            true,
        )
        .await?;
    }

    let mut bound_stale_unschedulable = test_pod(
        POD_NAME,
        "uid-2",
        sandbox_id,
        "Running",
        Some(TEST_POD_IP),
        Some(WORKER_NODE),
    );
    bound_stale_unschedulable
        .status
        .get_or_insert_with(PodStatus::default)
        .conditions = Some(vec![PodCondition {
        type_: "PodScheduled".to_string(),
        status: "False".to_string(),
        reason: Some("Unschedulable".to_string()),
        message: Some("0/3 nodes are available: stale condition before binding.".to_string()),
        ..Default::default()
    }]);
    let cached_pods = match case {
        NoReachableRuntimeGuardCase::BoundPodWithStaleUnschedulableCondition => {
            vec![bound_stale_unschedulable]
        }
        NoReachableRuntimeGuardCase::CachedUnschedulablePredecessorReverifiesToRunningSuccessor => {
            vec![unschedulable_pending_pod(POD_NAME, "uid-1", sandbox_id)]
        }
        NoReachableRuntimeGuardCase::CachedUnreachableNodePredecessorReverifiesToRunningSuccessor => {
            vec![test_pod(
                POD_NAME,
                "uid-1",
                sandbox_id,
                "Running",
                Some("192.0.2.99"),
                Some(DEAD_NODE),
            )]
        }
        NoReachableRuntimeGuardCase::UncachedUnreachableNodePredecessorReplacedDuringNodeGet
        | NoReachableRuntimeGuardCase::StaleRestoreMissingPodRefreshesLeaseInFlight
        | NoReachableRuntimeGuardCase::StaleRestoreUnschedulablePodRefreshesLeaseInFlight => {
            vec![]
        }
    };
    let dead_node_predecessor = test_pod(
        POD_NAME,
        "uid-1",
        sandbox_id,
        "Running",
        Some("192.0.2.99"),
        Some(DEAD_NODE),
    );
    let pod_gets = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let pod_gets_for_client = Arc::clone(&pod_gets);
    let successor = test_pod(
        POD_NAME,
        "uid-2",
        sandbox_id,
        "Running",
        Some(TEST_POD_IP),
        Some(WORKER_NODE),
    );
    let unpersisted_unschedulable = unschedulable_pending_pod(POD_NAME, "uid-1", sandbox_id);

    let pool_for_client = db.pool.clone();
    let shared_feed: std::sync::Arc<std::sync::Mutex<Option<PodCacheFeed>>> =
        std::sync::Arc::default();
    let feed_for_client = std::sync::Arc::clone(&shared_feed);
    let successor_for_client = successor.clone();
    let dead_node_predecessor_for_client = dead_node_predecessor.clone();
    let unpersisted_unschedulable_for_client = unpersisted_unschedulable.clone();
    let (client, log) =
        crate::controllers::substrate::kubernetes::scripted_test_doubles::scripted_kube_client_async(
            move |req| {
                let pool = pool_for_client.clone();
                let feed = std::sync::Arc::clone(&feed_for_client);
                let pod_gets = Arc::clone(&pod_gets_for_client);
                let dead_node_predecessor = dead_node_predecessor_for_client.clone();
                let successor = successor_for_client.clone();
                let unpersisted_unschedulable = unpersisted_unschedulable_for_client.clone();
                async move {
                    if req.method == Method::GET && req.path == format!("/api/v1/nodes/{DEAD_NODE}")
                    {
                        return kube_status(StatusCode::NOT_FOUND, "NotFound");
                    }
                    if req.method == Method::GET && req.path == pod_path(POD_NAME) {
                        if case == NoReachableRuntimeGuardCase::UncachedUnreachableNodePredecessorReplacedDuringNodeGet {
                            let call = pod_gets.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                            if call == 0 {
                                return pod_reply(&dead_node_predecessor);
                            }
                            // Replacement pod already occupies `POD_NAME` on a healthy node
                            // before its UID has been persisted to `sandbox_k8s_executions`.
                            if let Some(feed) = feed.lock().unwrap().as_mut() {
                                feed.apply(successor.clone());
                            }
                            return pod_reply(&successor);
                        }
                        if stale_restore_lease_refresh {
                            sqlx::query(sql!(
                                "UPDATE sandbox_k8s_executions
                                    SET updated_at = NOW()
                                  WHERE sandbox_id = $1 AND generation = 1 AND active"
                            ))
                            .bind(sandbox_id)
                            .execute(&pool)
                            .await
                            .expect("refresh active restore creating lease");
                            return match case {
                                NoReachableRuntimeGuardCase::StaleRestoreMissingPodRefreshesLeaseInFlight => {
                                    kube_status(StatusCode::NOT_FOUND, "NotFound")
                                }
                                NoReachableRuntimeGuardCase::StaleRestoreUnschedulablePodRefreshesLeaseInFlight => {
                                    pod_reply(&unpersisted_unschedulable)
                                }
                                _ => unreachable!(),
                            };
                        }
                        sqlx::query(sql!(
                            "UPDATE sandbox_k8s_executions
                                SET pod_uid = 'uid-2',
                                    pod_ip = $2::INET,
                                    k8s_node_name = $3,
                                    state = 'running'
                              WHERE sandbox_id = $1 AND generation = 1 AND active"
                        ))
                        .bind(sandbox_id)
                        .bind(TEST_POD_IP)
                        .bind(WORKER_NODE)
                        .execute(&pool)
                        .await
                        .expect("advance execution row to uid-2 successor");
                        if let Some(feed) = feed.lock().unwrap().as_mut() {
                            feed.apply(successor.clone());
                        }
                        return pod_reply(&successor);
                    }
                    kube_status(StatusCode::BAD_REQUEST, "BadRequest")
                }
            },
        );
    let (substrate, feed) = substrate_with_feed_and_client(db.pool.clone(), cached_pods, client);
    *shared_feed.lock().unwrap() = Some(feed);

    if stale_restore_lease_refresh {
        let resolved = substrate
            .resolve_pod_instance_classified(sandbox_id)
            .await
            .expect("refreshed creating restore lease must settle as in-flight Ok(None)");
        assert!(resolved.is_none());
        let active: Option<bool> = sqlx::query_scalar(sql!(
            "SELECT active FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND generation = 1"
        ))
        .bind(sandbox_id)
        .fetch_optional(&db.pool)
        .await?;
        assert_eq!(
            active,
            Some(true),
            "refreshed creating restore claim must not be retired while pod_uid is still NULL"
        );
        assert_eq!(requests_matching(&log, &Method::GET).len(), 1);
        return Ok(());
    }

    let resolved = substrate
        .resolve_pod_instance_classified(sandbox_id)
        .await
        .map_err(ResolvePodInstanceError::into_substrate_error)?
        .expect("pod must resolve to active uid-2 runtime instead of NoReachableRuntime");
    assert_eq!(resolved.ip.to_string(), TEST_POD_IP);
    assert_eq!(resolved.pod_uid.as_ref().map(PodUid::as_str), Some("uid-2"));

    let expected_gets = match case {
        NoReachableRuntimeGuardCase::BoundPodWithStaleUnschedulableCondition => 0,
        NoReachableRuntimeGuardCase::CachedUnschedulablePredecessorReverifiesToRunningSuccessor => {
            1
        }
        NoReachableRuntimeGuardCase::CachedUnreachableNodePredecessorReverifiesToRunningSuccessor => {
            2
        }
        // 1 initial uncached Pod GET (`uid-1` on `DEAD_NODE`) + 1 `DEAD_NODE`
        // Node GET + 1 post-Node re-verification Pod GET (`uid-2`) + 1 Pass-2
        // Pod GET while `sandbox_k8s_executions` still holds `uid-1` before
        // adopting `uid-2`.
        NoReachableRuntimeGuardCase::UncachedUnreachableNodePredecessorReplacedDuringNodeGet => 4,
        NoReachableRuntimeGuardCase::StaleRestoreMissingPodRefreshesLeaseInFlight
        | NoReachableRuntimeGuardCase::StaleRestoreUnschedulablePodRefreshesLeaseInFlight => {
            unreachable!()
        }
    };
    assert_eq!(requests_matching(&log, &Method::GET).len(), expected_gets);
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ResolutionFailurePropagationCase {
    MetadataWriteFailurePropagates,
    ColdNodeGetTimeoutFailsFastWithoutNodemgrClassification,
    ColdNodeGetPhaseDeadlinePreemptsGetBudget,
    ColdNodeGet429PreservesRetryableUnavailableForWakeAndCleanedCreate,
}

#[rstest::rstest]
#[case::metadata_write_failure_propagates(
    ResolutionFailurePropagationCase::MetadataWriteFailurePropagates
)]
#[case::cold_node_get_timeout_fails_fast(
    ResolutionFailurePropagationCase::ColdNodeGetTimeoutFailsFastWithoutNodemgrClassification
)]
#[case::cold_node_get_phase_deadline_preempts_get_budget(
    ResolutionFailurePropagationCase::ColdNodeGetPhaseDeadlinePreemptsGetBudget
)]
#[case::cold_node_get_429_preserves_retryable_unavailable(
    ResolutionFailurePropagationCase::ColdNodeGet429PreservesRetryableUnavailableForWakeAndCleanedCreate
)]
#[tokio::test(flavor = "current_thread")]
async fn resolve_pod_instance_propagates_metadata_write_failure_and_bounds_cold_node_get(
    #[case] case: ResolutionFailurePropagationCase,
) -> TestResult {
    const UNCACHED_NODE: &str = "uncached-worker-node";

    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    insert_test_sandbox_row(&db.pool, sandbox_id, "running").await?;
    let cold_node_case = matches!(
        case,
        ResolutionFailurePropagationCase::ColdNodeGetTimeoutFailsFastWithoutNodemgrClassification
            | ResolutionFailurePropagationCase::ColdNodeGetPhaseDeadlinePreemptsGetBudget
            | ResolutionFailurePropagationCase::ColdNodeGet429PreservesRetryableUnavailableForWakeAndCleanedCreate
    );
    let initial_ip = cold_node_case.then_some(TEST_POD_IP);
    insert_k8s_execution(&db.pool, sandbox_id, 1, POD_NAME, "uid-1", initial_ip, true).await?;

    let node_name = if cold_node_case {
        UNCACHED_NODE
    } else {
        WORKER_NODE
    };
    let pod = test_pod(
        POD_NAME,
        "uid-1",
        sandbox_id,
        "Running",
        Some(TEST_POD_IP),
        Some(node_name),
    );
    const NODE_GET_BUDGET: Duration = Duration::from_millis(40);
    let node_get_entered = Arc::new(tokio::sync::Notify::new());
    let node_get_entered_for_client = node_get_entered.clone();
    let pool_for_client = db.pool.clone();
    let pod_for_client = pod.clone();
    let (client, _log) =
        crate::controllers::substrate::kubernetes::scripted_test_doubles::scripted_kube_client_async(
            move |req| {
                let pool = pool_for_client.clone();
                let pod = pod_for_client.clone();
                let node_get_entered = node_get_entered_for_client.clone();
                async move {
                    if req.method == Method::GET && req.path == pod_path(POD_NAME) {
                        pool.close().await;
                        return pod_reply(&pod);
                    }
                    if req.method == Method::GET
                        && req.path == format!("/api/v1/nodes/{UNCACHED_NODE}")
                    {
                        node_get_entered.notify_one();
                        return match case {
                            ResolutionFailurePropagationCase::ColdNodeGet429PreservesRetryableUnavailableForWakeAndCleanedCreate => {
                                kube_status(StatusCode::TOO_MANY_REQUESTS, "TooManyRequests")
                            }
                            _ => KubeReply::Hang,
                        };
                    }
                    kube_status(StatusCode::BAD_REQUEST, "BadRequest")
                }
            },
        );
    let initial_cached = if cold_node_case {
        vec![pod.clone()]
    } else {
        vec![]
    };
    let (mut substrate, _feed) =
        substrate_with_feed_and_client(db.pool.clone(), initial_cached, client);
    substrate.budgets.reflector_wait = Duration::from_millis(20);
    substrate.budgets.readiness_pod_get = if matches!(
        case,
        ResolutionFailurePropagationCase::ColdNodeGetTimeoutFailsFastWithoutNodemgrClassification
            | ResolutionFailurePropagationCase::ColdNodeGet429PreservesRetryableUnavailableForWakeAndCleanedCreate
    ) {
        NODE_GET_BUDGET
    } else {
        Duration::from_secs(5)
    };

    if case == ResolutionFailurePropagationCase::ColdNodeGetPhaseDeadlinePreemptsGetBudget {
        let (release_clock, clock_released) = std::sync::mpsc::channel::<()>();
        let clock_hold =
            tokio::task::spawn_blocking(move || while clock_released.recv().is_ok() {});
        tokio::time::pause();
        let entered = node_get_entered.notified();
        tokio::pin!(entered);
        entered.as_mut().enable();
        let target = PodProxyWaitTarget {
            pod_name: POD_NAME,
            pod_uid: Some("uid-1"),
            generation: 1,
        };
        let phase_budget = Duration::from_secs(2);
        let phase_deadline = tokio::time::Instant::now() + phase_budget;
        let resolve_fut =
            substrate.resolve_pod_ip_for_readiness(sandbox_id, &target, phase_deadline);
        tokio::pin!(resolve_fut);
        let run_result: Result<
            Option<(
                crate::controllers::substrate::kubernetes::PodIp,
                crate::controllers::substrate::kubernetes::support::PodIpSource,
            )>,
            BoxError,
        > = async {
            let (cancel_wd, wd_rx) = std::sync::mpsc::channel::<()>();
            tokio::select! {
                biased;
                () = &mut entered => {}
                res = &mut resolve_fut => {
                    return Err(format!(
                        "resolve_pod_ip_for_readiness settled before reaching cold Node GET: {res:?}"
                    )
                    .into());
                }
                _ = tokio::task::spawn_blocking(move || {
                    let _ = wd_rx.recv_timeout(std::time::Duration::from_secs(2));
                }) => {
                    return Err("cold Node GET was not reached within outer 2s watchdog".into());
                }
            }
            drop(cancel_wd);
            tokio::task::yield_now().await;

            let margin = Duration::from_millis(10);
            tokio::time::advance(phase_budget - margin).await;
            let early =
                std::future::poll_fn(|cx| std::task::Poll::Ready(resolve_fut.as_mut().poll(cx)))
                    .await;
            if let std::task::Poll::Ready(res) = early {
                return Err(format!(
                    "resolve_pod_ip_for_readiness must stay pending {margin:?} before {phase_budget:?} phase deadline: {res:?}"
                )
                .into());
            }

            tokio::time::advance(margin * 2).await;
            let (cancel_done_wd, done_wd_rx) = std::sync::mpsc::channel::<()>();
            let outcome = tokio::select! {
                res = &mut resolve_fut => Ok(res?),
                _ = tokio::task::spawn_blocking(move || {
                    let _ = done_wd_rx.recv_timeout(std::time::Duration::from_secs(2));
                }) => Err("resolve_pod_ip_for_readiness lingered on cold Node GET past its phase deadline".into()),
            };
            drop(cancel_done_wd);
            outcome
        }
        .await;
        tokio::time::resume();
        drop(release_clock);
        clock_hold.await?;
        let outcome = run_result?;
        assert_eq!(
            outcome, None,
            "phase deadline preempting cold Node GET must settle as Ok(None) instead of hanging 5s"
        );
        return Ok(());
    }

    let err = if case
        == ResolutionFailurePropagationCase::ColdNodeGetTimeoutFailsFastWithoutNodemgrClassification
    {
        let (release_clock, clock_released) = std::sync::mpsc::channel::<()>();
        let clock_hold =
            tokio::task::spawn_blocking(move || while clock_released.recv().is_ok() {});
        tokio::time::pause();
        let entered = node_get_entered.notified();
        tokio::pin!(entered);
        entered.as_mut().enable();
        let resolve_fut = substrate.resolve_pod_instance_classified(sandbox_id);
        tokio::pin!(resolve_fut);
        let run_result: Result<ResolvePodInstanceError, BoxError> = async {
            let (cancel_wd, wd_rx) = std::sync::mpsc::channel::<()>();
            tokio::select! {
                biased;
                () = &mut entered => {}
                res = &mut resolve_fut => {
                    return Err(format!(
                        "resolver settled before reaching cold Node GET: {res:?}"
                    )
                    .into());
                }
                _ = tokio::task::spawn_blocking(move || {
                    let _ = wd_rx.recv_timeout(std::time::Duration::from_millis(500));
                }) => {
                    return Err("cold Node GET was not reached within outer 500ms watchdog".into());
                }
            }
            drop(cancel_wd);
            tokio::task::yield_now().await;

            let margin = Duration::from_millis(10);
            tokio::time::advance(NODE_GET_BUDGET - margin).await;
            let early =
                std::future::poll_fn(|cx| std::task::Poll::Ready(resolve_fut.as_mut().poll(cx)))
                    .await;
            if let std::task::Poll::Ready(res) = early {
                return Err(format!(
                    "cold Node GET must stay pending {margin:?} before {NODE_GET_BUDGET:?} budget: {res:?}"
                )
                .into());
            }
            tokio::time::advance(margin * 2).await;
            let (cancel_done_wd, done_wd_rx) = std::sync::mpsc::channel::<()>();
            let outcome = tokio::select! {
                res = &mut resolve_fut => Ok(res.expect_err("cold Node GET timeout must return Err")),
                _ = tokio::task::spawn_blocking(move || {
                    let _ = done_wd_rx.recv_timeout(std::time::Duration::from_secs(2));
                }) => Err("cold Node GET must settle once readiness_pod_get expires".into()),
            };
            drop(cancel_done_wd);
            outcome
        }
        .await;
        tokio::time::resume();
        drop(release_clock);
        clock_hold.await?;
        run_result?
    } else {
        tokio::time::timeout(
            Duration::from_millis(500),
            substrate.resolve_pod_instance_classified(sandbox_id),
        )
        .await
        .map_err(|_| "resolve_pod_instance_classified must not hang")?
        .expect_err("metadata write failure or cold node GET failure must return Err")
    };
    assert!(
        matches!(err, ResolvePodInstanceError::Substrate(_)),
        "transient DB or kube apiserver node error must never classify as NoReachableRuntime: {err:?}"
    );
    let substrate_err = err.into_substrate_error();
    if cold_node_case {
        assert!(
            matches!(substrate_err, SubstrateError::Unavailable { .. }),
            "cold node GET timeout/429 must surface as retryable Unavailable, got {substrate_err:?}"
        );
        assert!(
            !crate::controllers::substrate::kubernetes::support::is_nodemgr_unreachable(
                &substrate_err
            ),
            "Kubernetes node API error must not be misclassified as nodemgr unreachability: {substrate_err}"
        );
        if case
            == ResolutionFailurePropagationCase::ColdNodeGet429PreservesRetryableUnavailableForWakeAndCleanedCreate
        {
            assert!(
                substrate_err.to_string().contains("TooManyRequests"),
                "cold-node 429 must surface the apiserver TooManyRequests status, got {substrate_err}"
            );
            let pod_view = SandboxPodView::from(pod);
            let placement_err = substrate
                .remember_pod_node_placement(
                    sandbox_id,
                    &pod_view,
                    PlacementRetryDisposition::RetryDuplicatesExecution,
                )
                .await
                .expect_err("cold-node 429 must fail remember_pod_node_placement");
            assert!(
                matches!(placement_err, SubstrateError::Unavailable { .. }),
                "remember_pod_node_placement must preserve Unavailable so wake and cleaned-up creates stay retryable, got {placement_err:?}"
            );
            assert!(
                placement_err.to_string().contains("TooManyRequests"),
                "remember_pod_node_placement must preserve the TooManyRequests status context, got {placement_err}"
            );
        }
    } else {
        assert!(
            substrate_err
                .to_string()
                .contains("failed to start pod metadata transaction"),
            "closed-pool metadata failure must surface the pod metadata transaction context, got {substrate_err:?}"
        );
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AddresslessNodeCacheCase {
    UnrecordedApiserverHasInternalIp,
    UnrecordedApiserverAlsoAddressless,
    RecordedPlacementIgnoresAddresslessCache,
}

/// Regression: an older cached `Node` snapshot missing `InternalIP` must not be
/// trusted as proof that a scheduled pod's node is unreachable. Unrecorded
/// placements revalidate via bounded `GET /api/v1/nodes/{name}` (recovering when
/// the apiserver already published `InternalIP` and classifying
/// [`ResolvePodInstanceError::NoReachableRuntime`] only when the authoritative
/// `Node` also lacks `InternalIP`), while already-recorded placements stay
/// reachable without re-querying `Node` on every runtime or delete read.
#[rstest::rstest]
#[case::unrecorded_apiserver_has_internal_ip(
    AddresslessNodeCacheCase::UnrecordedApiserverHasInternalIp
)]
#[case::unrecorded_apiserver_also_addressless(
    AddresslessNodeCacheCase::UnrecordedApiserverAlsoAddressless
)]
#[case::recorded_placement_ignores_addressless_cache(
    AddresslessNodeCacheCase::RecordedPlacementIgnoresAddresslessCache
)]
#[tokio::test(flavor = "current_thread")]
async fn stale_addressless_cached_node_revalidates_and_preserves_recorded_placement(
    #[case] case: AddresslessNodeCacheCase,
) -> TestResult {
    let Some(db) = pplx_space_db_test_fixtures::try_pg_test_db().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    const POD_NAME: &str = "space-sbx-addressless-node-cache-g1";
    const TARGET_NODE: &str = "worker-addressless-cache";
    insert_test_sandbox_row(&db.pool, sandbox_id, "started").await?;
    insert_k8s_execution(
        &db.pool,
        sandbox_id,
        1,
        POD_NAME,
        "uid-1",
        Some(TEST_POD_IP),
        true,
    )
    .await?;
    if case == AddresslessNodeCacheCase::RecordedPlacementIgnoresAddresslessCache {
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions
                SET k8s_node_name = $2, state = 'running'
              WHERE sandbox_id = $1 AND generation = 1 AND active"
        ))
        .bind(sandbox_id)
        .bind(TARGET_NODE)
        .execute(&db.pool)
        .await?;
    }

    let pod = test_pod(
        POD_NAME,
        "uid-1",
        sandbox_id,
        "Running",
        Some(TEST_POD_IP),
        Some(TARGET_NODE),
    );
    let addressless_node = k8s_openapi::api::core::v1::Node {
        metadata: kube::api::ObjectMeta {
            name: Some(TARGET_NODE.to_string()),
            uid: Some(format!("{TARGET_NODE}-uid")),
            ..Default::default()
        },
        status: Some(k8s_openapi::api::core::v1::NodeStatus {
            addresses: None,
            ..Default::default()
        }),
        ..Default::default()
    };
    let ready_node = k8s_openapi::api::core::v1::Node {
        status: Some(k8s_openapi::api::core::v1::NodeStatus {
            addresses: Some(vec![k8s_openapi::api::core::v1::NodeAddress {
                type_: "InternalIP".to_string(),
                address: "10.0.0.42".to_string(),
            }]),
            ..Default::default()
        }),
        ..addressless_node.clone()
    };
    let node_for_get = match case {
        AddresslessNodeCacheCase::UnrecordedApiserverHasInternalIp => Some(ready_node),
        AddresslessNodeCacheCase::UnrecordedApiserverAlsoAddressless => {
            Some(addressless_node.clone())
        }
        AddresslessNodeCacheCase::RecordedPlacementIgnoresAddresslessCache => None,
    };
    let pod_for_get = matches!(
        case,
        AddresslessNodeCacheCase::UnrecordedApiserverAlsoAddressless
    )
    .then(|| pod.clone());
    let node_get_path = format!("/api/v1/nodes/{TARGET_NODE}");
    let expected_node_path = node_get_path.clone();
    let expected_pod_path = pod_path(POD_NAME);
    let (client, log) = scripted_kube_client(move |req| {
        if req.method == Method::GET
            && req.path == expected_node_path
            && let Some(ref node) = node_for_get
        {
            return crate::controllers::substrate::kubernetes::scripted_test_doubles::KubeReply::Json(
                StatusCode::OK,
                serde_json::to_value(node).unwrap(),
            );
        }
        if req.method == Method::GET
            && req.path == expected_pod_path
            && let Some(ref current_pod) = pod_for_get
        {
            return pod_reply(current_pod);
        }
        kube_status(StatusCode::BAD_REQUEST, "BadRequest")
    });
    let mut substrate =
        crate::controllers::substrate::kubernetes::tests::substrate_with_inventory_caches_and_pool(
            vec![pod],
            vec![addressless_node],
            db.pool.clone(),
        );
    substrate.k8s.client = client;

    let result = substrate.resolve_pod_instance_classified(sandbox_id).await;
    let (node_gets, pod_gets) = {
        let requests = log.lock().unwrap();
        let node_gets = requests
            .iter()
            .filter(|req| req.method == Method::GET && req.path == node_get_path)
            .count();
        let pod_gets = requests
            .iter()
            .filter(|req| req.method == Method::GET && req.path == pod_path(POD_NAME))
            .count();
        (node_gets, pod_gets)
    };
    match case {
        AddresslessNodeCacheCase::UnrecordedApiserverHasInternalIp => {
            let resolved = result
                .expect("revalidated Node with InternalIP must succeed")
                .expect("running pod must resolve");
            assert_eq!(resolved.ip.to_string(), TEST_POD_IP);
            assert_eq!(
                node_gets, 1,
                "must revalidate addressless cached Node via GET"
            );
            assert_eq!(pod_gets, 0, "cached running pod must not issue Pod GET");
            let recorded: Option<String> = sqlx::query_scalar(sql!(
                "SELECT k8s_node_name
                   FROM sandbox_k8s_executions
                  WHERE sandbox_id = $1 AND generation = 1 AND active"
            ))
            .bind(sandbox_id)
            .fetch_one(&db.pool)
            .await?;
            assert_eq!(recorded.as_deref(), Some(TARGET_NODE));
        }
        AddresslessNodeCacheCase::UnrecordedApiserverAlsoAddressless => {
            let err =
                result.expect_err("authoritatively addressless Node must fail pod resolution");
            assert!(
                matches!(err, ResolvePodInstanceError::NoReachableRuntime { .. }),
                "expected NoReachableRuntime when apiserver Node also lacks InternalIP, got {err:?}"
            );
            assert_eq!(
                pod_gets, 1,
                "unreachable cached placement must re-verify Pod once via GET"
            );
            assert_eq!(
                node_gets, 1,
                "must revalidate addressless cached Node once via GET"
            );
        }
        AddresslessNodeCacheCase::RecordedPlacementIgnoresAddresslessCache => {
            let resolved = result
                .expect("already-recorded placement must ignore stale addressless Node cache")
                .expect("running pod must resolve");
            assert_eq!(resolved.ip.to_string(), TEST_POD_IP);
            assert_eq!(
                node_gets, 0,
                "already-recorded placement must not issue Node GET"
            );
            assert_eq!(pod_gets, 0, "cached running pod must not issue Pod GET");
        }
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn await_cached_stops_draining_unrelated_pod_events_at_deadline() -> TestResult {
    let pool = sqlx::postgres::PgPoolOptions::new()
        .acquire_timeout(Duration::from_millis(1))
        .connect_lazy("postgres://postgres@127.0.0.1:1/postgres")?;
    let (client, _log) = scripted_kube_client(|_| kube_status(StatusCode::BAD_REQUEST, "Bad"));
    let (mut substrate, mut feed) = substrate_with_feed_and_client(pool, vec![], client);
    substrate.budgets.reflector_wait = Duration::from_millis(20);

    tokio::time::pause();
    // Advance past `reflector_wait` once `await_cached` has computed `deadline`
    // by driving a single-poll step, then flood unrelated pod events into the
    // broadcast channel while the clock sits past `deadline`.
    let wait_fut = substrate.await_cached(POD_NAME, substrate.budgets.reflector_wait, || {
        substrate.lookup_sandbox_pod(POD_NAME)
    });
    tokio::pin!(wait_fut);
    assert!(futures_util::poll!(&mut wait_fut).is_pending());
    tokio::time::advance(Duration::from_millis(25)).await;
    // Queue more unrelated events than Tokio's 128-poll cooperative budget
    // while keeping below `EVENT_CHANNEL_CAPACITY` (1024): without checking
    // `Instant::now() >= deadline` in the unrelated-event arm, `timeout_at`
    // polls `rx.recv()` first until coop exhaustion and yields `Pending` even
    // though `deadline` already elapsed.
    for idx in 0..200 {
        let unrelated = test_pod(
            &format!("other-pod-{idx}"),
            &format!("other-uid-{idx}"),
            SandboxId::new(),
            "Pending",
            None,
            None,
        );
        feed.apply(unrelated);
    }
    // `timeout_at` polls `rx.recv()` before the sleep timer; with `Instant::now() >= deadline`
    // checked in the unrelated-event arm, the very first unrelated event returns immediately.
    let polled = futures_util::poll!(&mut wait_fut);
    tokio::time::resume();
    assert!(
        matches!(polled, std::task::Poll::Ready(None)),
        "await_cached must exit on the first unrelated event once deadline has elapsed"
    );
    Ok(())
}
