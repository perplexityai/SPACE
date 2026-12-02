use super::db::*;
use super::reset::*;
use super::*;

#[cfg(test)]
mod slot_pool_tests {
    use super::*;
    use std::os::unix::fs::MetadataExt;

    #[test]
    fn startup_reclamation_and_adoption_have_one_atomic_winner() {
        for adoption in [
            "none",
            "prepare-launch",
            "prepare-prefix",
            "allocate-pooled",
            "allocate-ephemeral",
            "pid",
            "pid-prefix",
            "pid-write-failure",
        ] {
            for recovery_first in [false, true] {
                let mut pool = test_pool(NetworkPoolConfig::new(1));
                let (sender, mut jobs) = mpsc::channel(1);
                std::sync::Arc::get_mut(&mut pool).unwrap().job_tx = sender;
                pool.set_all_slots_ready_for_test();
                let id = SandboxId::new().to_string();
                pool.allocate_pooled_slot(&id, None, memory_admission())
                    .unwrap();
                {
                    let conn = pool.db.lock().unwrap();
                    *pool.startup_leases.lock().unwrap() = query_startup_leases(&conn).unwrap();
                }
                let info = record(&pool, 0).info;
                if recovery_first {
                    apply_startup_lease_updates(&pool, &[StartupLeaseUpdate::Gone(info.clone())])
                        .unwrap();
                    assert!(pool.adopt_lease(&id, &info).unwrap().is_none());
                } else {
                    match adoption {
                        "prepare-launch" => {
                            pool.adopt_lease(&id, &info).unwrap().unwrap();
                        }
                        "prepare-prefix" => {
                            assert!(
                                pool.adopt_lease(id.get(..8).unwrap(), &info)
                                    .unwrap()
                                    .is_none()
                            );
                        }
                        "allocate-pooled" => {
                            pool.allocate_pooled_slot(&id, None, None).unwrap();
                        }
                        "allocate-ephemeral" => {
                            pool.claim_ephemeral_slot_for_setup(&id, None, None)
                                .unwrap();
                        }
                        "pid" => {
                            pool.set_pid(&id, std::process::id() + 1).unwrap();
                        }
                        "pid-prefix" => {
                            pool.set_pid(id.get(..8).unwrap(), std::process::id() + 1)
                                .unwrap_err();
                        }
                        "pid-write-failure" => {
                            pool.db.lock().unwrap().raw().execute_batch(
                                "CREATE TRIGGER reject_pid BEFORE UPDATE OF pid ON network_slots
                                 BEGIN SELECT RAISE(ABORT, 'injected PID write failure'); END;",
                            ).unwrap();
                            pool.set_pid(&id, std::process::id() + 1).unwrap_err();
                            pool.db
                                .lock()
                                .unwrap()
                                .raw()
                                .execute_batch("DROP TRIGGER reject_pid")
                                .unwrap();
                        }
                        _ => {}
                    }
                }
                // Complete a probe that started before adoption, including a
                // same-generation relaunch whose PID is not published yet.
                apply_startup_lease_updates(&pool, &[StartupLeaseUpdate::Gone(info)]).unwrap();
                let reclaimed = recovery_first
                    || matches!(
                        adoption,
                        "none" | "prepare-prefix" | "pid-prefix" | "pid-write-failure"
                    );
                let row = record(&pool, 0);
                assert_eq!(
                    row.state,
                    if reclaimed {
                        SlotState::Dirty
                    } else {
                        SlotState::Leased
                    }
                );
                assert_eq!(row.memory_reservation_mib.is_none(), reclaimed);
                if reclaimed {
                    assert!(matches!(jobs.try_recv(), Ok(())));
                }
                assert!(jobs.try_recv().is_err());
            }
        }
    }

    #[test]
    fn startup_leasing_pid_publication_retries_instead_of_losing_recovery() {
        let pool = test_pool(NetworkPoolConfig::new(1));
        {
            let conn = pool.db.lock().unwrap();
            claim_ephemeral_slot(&conn, 0, 7, "sandbox-a", net::sandbox_uid_for_slot(0), 8320);
            *pool.startup_leasing.lock().unwrap() = query_startup_leasing(&conn).unwrap();
            *pool.startup_leases.lock().unwrap() = query_startup_leases(&conn).unwrap();
        }
        assert!(matches!(
            pool.adopt_lease("sandbox-a", &record(&pool, 0).info),
            Err(SlotStoreError::LeaseNotReady(_))
        ));
        assert!(
            reprobe_startup_leasing_with(&pool, |_| {
                pool.set_pid("sandbox-a", std::process::id() + 1).unwrap();
                LeaseLiveness::Gone
            })
            .unwrap()
        );
        assert_eq!(record(&pool, 0).state, SlotState::Leasing);
        assert_eq!(record(&pool, 0).memory_reservation_mib, Some(8320));
        assert!(!reprobe_startup_leasing_with(&pool, |_| LeaseLiveness::Live).unwrap());
        assert_eq!(record(&pool, 0).state, SlotState::Leased);
    }

    #[test]
    fn unready_host_defers_live_lease_health_without_spending_retry_budget() {
        let pool = test_pool(NetworkPoolConfig::new(1));
        pool.set_all_slots_ready_for_test();
        pool.allocate_pooled_slot(&SandboxId::new().to_string(), None, memory_admission())
            .unwrap();
        let info = record(&pool, 0).info;
        *pool.startup_leases.lock().unwrap() =
            query_startup_leases(&pool.db.lock().unwrap()).unwrap();
        for _ in 0..=MAX_SLOT_TRANSIENT_VALIDATION_RETRIES {
            let ValidationTaskResult::RuntimeUnknown(update) =
                validate_startup_runtime(info.clone(), false, LeaseLiveness::Live, false)
            else {
                panic!("host readiness must defer rather than validate the missing namespace");
            };
            apply_startup_lease_updates(&pool, &[update]).unwrap();
            let row = record(&pool, 0);
            assert_eq!(row.health, SlotHealth::Unknown);
            assert!(
                row.last_error
                    .unwrap()
                    .contains("host networking not ready")
            );
            assert_eq!(row.memory_reservation_mib, Some(8320));
            assert!(pool.validation_transient_failures.is_empty());
        }
    }

    #[tokio::test]
    async fn pool_shutdown_wakes_retries_and_stops_worker_without_starting_host_work() {
        let pool = test_pool(NetworkPoolConfig::new(1));
        schedule_reset_retry(pool.clone(), 0);
        schedule_topup_retry(pool.clone());
        let (_sender, receiver) = mpsc::channel(1);
        spawn_worker(pool.clone(), receiver);
        assert!(!pool.task_tracker.is_empty());
        pool.shutdown_token.cancel();
        pool.task_tracker.close();
        tokio::time::timeout(Duration::from_secs(1), pool.task_tracker.wait())
            .await
            .unwrap();
        assert!(claim_missing_for_create(&pool, false).is_none());
        assert!(claim_ready_for_destroy(&pool).unwrap().is_none());
        pool.claim_allocation(&SandboxId::new().to_string(), None, memory_admission())
            .expect_err("shutdown must reject allocation");
    }

    #[test]
    fn startup_leasing_reprobe_recovers_only_original_ownership() {
        for evidence in [
            LeaseLiveness::Live,
            LeaseLiveness::Gone,
            LeaseLiveness::Unknown,
        ] {
            for supersession in ["none", "generation", "release"] {
                let mut pool = test_pool(NetworkPoolConfig::new(2));
                let (sender, mut jobs) = mpsc::channel(1);
                std::sync::Arc::get_mut(&mut pool).unwrap().job_tx = sender;
                {
                    let conn = pool.db.lock().unwrap();
                    claim_ephemeral_slot(
                        &conn,
                        0,
                        7,
                        "sandbox-a",
                        net::sandbox_uid_for_slot(0),
                        8320,
                    );
                    *pool.startup_leasing.lock().unwrap() = query_startup_leasing(&conn).unwrap();
                    *pool.startup_leases.lock().unwrap() = query_startup_leases(&conn).unwrap();
                    // A request admitted after startup is not recovery work.
                    claim_ephemeral_slot(
                        &conn,
                        1,
                        1,
                        "sandbox-new",
                        net::sandbox_uid_for_slot(1),
                        4096,
                    );
                }
                assert!(reprobe_startup_leasing_with(&pool, |_| LeaseLiveness::Unknown).unwrap());
                assert_eq!(record(&pool, 0).state, SlotState::Leasing);
                assert_eq!(record(&pool, 0).memory_reservation_mib, Some(8320));
                assert!(jobs.try_recv().is_err());

                // A failed durable transition must keep its retry identity.
                if supersession == "none" && evidence != LeaseLiveness::Unknown {
                    pool.db
                        .lock()
                        .unwrap()
                        .raw()
                        .execute_batch(
                            "CREATE TRIGGER reject_recovery BEFORE UPDATE ON network_slots
                         BEGIN SELECT RAISE(ABORT, 'injected recovery write failure'); END;",
                        )
                        .unwrap();
                    reprobe_startup_leasing_with(&pool, |_| evidence).unwrap_err();
                    assert_eq!(record(&pool, 0).state, SlotState::Leasing);
                    assert_eq!(pool.startup_leasing.lock().unwrap().len(), 1);
                    assert!(jobs.try_recv().is_err());
                    pool.db
                        .lock()
                        .unwrap()
                        .raw()
                        .execute_batch("DROP TRIGGER reject_recovery")
                        .unwrap();
                }

                let retry = reprobe_startup_leasing_with(&pool, |info| {
                    assert_eq!(info.slot, 0);
                    // Supersede after the read/probe, before the guarded write.
                    let conn = pool.db.lock().unwrap();
                    match supersession {
                        // The lease is released and reset, and the sandbox
                        // takes the slot again at the next generation.
                        "generation" => {
                            release_slot(&conn, 0, 7, "sandbox-a");
                            reset_ephemeral_slot(&conn, 0, 7);
                            claim_ephemeral_slot(
                                &conn,
                                0,
                                8,
                                "sandbox-a",
                                net::sandbox_uid_for_slot(0),
                                8320,
                            );
                        }
                        "release" => release_slot(&conn, 0, 7, "sandbox-a"),
                        _ => {}
                    }
                    evidence
                })
                .unwrap();
                assert_eq!(retry, evidence == LeaseLiveness::Unknown);
                let recovered = record(&pool, 0);
                let expected = match (supersession, evidence) {
                    ("release", _) | ("none", LeaseLiveness::Gone) => SlotState::Dirty,
                    ("none", LeaseLiveness::Live) => SlotState::Leased,
                    _ => SlotState::Leasing,
                };
                assert_eq!(recovered.state, expected);
                let gone = supersession == "none" && evidence == LeaseLiveness::Gone;
                // A release clears the reservation itself, so only the gone
                // write's error shows whether recovery wrote the row.
                assert_eq!(
                    (
                        recovered.memory_reservation_mib,
                        recovered.last_error.as_deref()
                            == Some("interrupted lease runtime is gone after startup re-probe")
                    ),
                    (
                        if gone || supersession == "release" {
                            None
                        } else {
                            Some(8320)
                        },
                        gone
                    )
                );
                if gone {
                    assert!(matches!(jobs.try_recv(), Ok(())));
                }
                assert!(jobs.try_recv().is_err());
                assert_eq!(record(&pool, 1).state, SlotState::Leasing);
                assert_eq!(record(&pool, 1).memory_reservation_mib, Some(4096));
                if retry {
                    // Release resolves uncertainty without probing a newer owner.
                    // A lease the supersession already released stays dirty.
                    let held = record(&pool, 0).info;
                    slots::release_lease(
                        &pool.db.lock().unwrap(),
                        0,
                        held.generation,
                        &held.sandbox_id,
                        now_secs(),
                    )
                    .unwrap();
                    assert!(
                        !reprobe_startup_leasing_with(&pool, |_| panic!("released lease probed"))
                            .unwrap()
                    );
                }
                assert!(pool.startup_leasing.lock().unwrap().is_empty());
            }
        }
    }

    #[tokio::test]
    async fn unrelated_fill_wakeups_do_not_multiply_pending_retry_tasks() {
        let mut pool = test_pool(NetworkPoolConfig::new(1));
        let (sender, mut wake) = mpsc::channel(1);
        std::sync::Arc::get_mut(&mut pool).unwrap().job_tx = sender;
        pool.set_draining(true).unwrap();
        schedule_topup_retry(pool.clone());
        for _ in 0..5 {
            fill_ready_slots(pool.clone()).await;
            schedule_topup_retry(pool.clone());
        }
        assert_eq!(
            pool.task_tracker.len(),
            0,
            "retry requests must not create sleeper tasks"
        );
        for _ in 0..10_000 {
            pool.nudge_topup();
        }
        assert_eq!(wake.try_recv(), Ok(()));
        assert_eq!(wake.try_recv(), Err(mpsc::error::TryRecvError::Empty));
        assert!(
            pool.maintenance_failed.load(Ordering::Relaxed),
            "ordinary refill hints must not erase failure backoff"
        );
        pool.shutdown_token.cancel();
        pool.task_tracker.close();
        tokio::time::timeout(Duration::from_secs(1), pool.task_tracker.wait())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn startup_health_recovery_does_not_reclaim_fresh_allocations() {
        let pool = test_pool(NetworkPoolConfig::new(1));
        pool.set_all_slots_ready_for_test();
        let sandbox_id = SandboxId::new().to_string();
        pool.claim_allocation(&sandbox_id, None, memory_admission())
            .unwrap();
        assert_eq!(record(&pool, 0).state, SlotState::Leased);
        assert!(!validate_live_leased_slots(pool.clone()).await.unwrap());
        assert_eq!(record(&pool, 0).state, SlotState::Leased);
        assert_eq!(record(&pool, 0).health, SlotHealth::Healthy);
        assert!(record(&pool, 0).memory_reservation_mib.is_some());
    }

    /// A leased slot with no runtime, as an activation leaves it between its
    /// allocation and its launch, last written `age` before now.
    fn runtimeless_startup_lease(age: Duration) -> std::sync::Arc<NetworkPool> {
        let config = NetworkPoolConfig::new(1);
        let mut pool = test_pool(config.clone());
        let leases = {
            let mut conn = pool.db.lock().unwrap();
            lease_pooled_slot(
                &mut conn,
                0,
                7,
                &SandboxId::new().to_string(),
                8320,
                now_secs() - age.as_secs(),
            );
            // The startup steps NetworkPool::open runs on it.
            let young =
                query_startup_young_leases(&conn, now_secs(), STARTUP_YOUNG_LEASE_GRACE).unwrap();
            reconcile_runtime_state(&mut conn, &config, &young).unwrap();
            (query_startup_leases(&conn).unwrap(), young)
        };
        let mutable_pool = std::sync::Arc::get_mut(&mut pool).unwrap();
        mutable_pool.startup_leases = Mutex::new(leases.0);
        mutable_pool.startup_young_leases = leases.1;
        pool
    }

    // The runtime reconcile at open leaves a young lease without a runtime for
    // startup validation, and dirties one older than the grace as before.
    #[test]
    fn startup_reconcile_leaves_a_young_runtimeless_lease_leased() {
        let young = runtimeless_startup_lease(Duration::from_secs(1));
        assert_eq!(record(&young, 0).state, SlotState::Leased);
        let old = runtimeless_startup_lease(STARTUP_YOUNG_LEASE_GRACE + Duration::from_secs(1));
        assert_eq!(record(&old, 0).state, SlotState::Dirty);
    }

    // A lease the predecessor allocated moments before this process started
    // belongs to an activation that has not launched yet: startup validation
    // keeps it for that activation instead of resetting the slot under it, and
    // the activation launches on it after the grace ends.
    #[tokio::test]
    async fn startup_validation_keeps_a_lease_allocated_just_before_startup() {
        let mut pool = runtimeless_startup_lease(Duration::from_secs(1));
        assert!(
            validate_live_leased_slots(pool.clone()).await.unwrap(),
            "a young lease is rechecked later"
        );
        let row = record(&pool, 0);
        assert_eq!(row.state, SlotState::Leased);
        assert_eq!(row.memory_reservation_mib, Some(8320));
        // The recheck writes nothing: a successor's grace is still fixed by the
        // allocation, and the lease keeps the allocation's health.
        assert_eq!(row.health, SlotHealth::Healthy);
        assert_eq!(row.last_error, None);
        let regranted = {
            let conn = pool.db.lock().unwrap();
            query_startup_young_leases(&conn, now_secs(), STARTUP_YOUNG_LEASE_GRACE).unwrap()
        };
        let pid = std::process::id() + 1;
        pool.set_pid(&row.info.sandbox_id, pid).unwrap();
        // The grace was fixed when the pool opened; let it run out.
        let mutable_pool = std::sync::Arc::get_mut(&mut pool).unwrap();
        assert_eq!(regranted, mutable_pool.startup_young_leases);
        for grace_ends in mutable_pool.startup_young_leases.values_mut() {
            *grace_ends = now_secs();
        }
        assert!(!validate_live_leased_slots(pool.clone()).await.unwrap());
        let row = record(&pool, 0);
        assert_eq!(row.state, SlotState::Leased);
        assert_eq!(row.info.pid, Some(pid));
        assert_eq!(row.memory_reservation_mib, Some(8320));
    }

    // Inside its grace a lease without live runtime evidence is rechecked
    // without a write, whether the evidence says gone or cannot tell, so no
    // write renews the grace a successor computes. Live evidence is validated
    // as before.
    #[test]
    fn startup_validation_rechecks_a_young_lease_without_a_write_unless_it_is_live() {
        let pool = runtimeless_startup_lease(Duration::from_secs(1));
        let info = record(&pool, 0).info;
        for evidence in [LeaseLiveness::Gone, LeaseLiveness::Unknown] {
            assert!(matches!(
                validate_startup_runtime(info.clone(), true, evidence, true),
                ValidationTaskResult::Deferred
            ));
        }
        assert!(matches!(
            validate_startup_runtime(info.clone(), false, LeaseLiveness::Live, true),
            ValidationTaskResult::RuntimeUnknown(_)
        ));
        // Once the grace ends the same evidence is recorded and acted on.
        assert!(matches!(
            validate_startup_runtime(info.clone(), true, LeaseLiveness::Unknown, false),
            ValidationTaskResult::RuntimeUnknown(_)
        ));
        assert!(matches!(
            validate_startup_runtime(info, true, LeaseLiveness::Gone, false),
            ValidationTaskResult::Update(StartupLeaseUpdate::Gone(_))
        ));
    }

    // Once its grace ends, a lease that still has no runtime is an orphan and
    // is reset, as one older than the grace is at once.
    #[tokio::test]
    async fn startup_validation_resets_a_runtimeless_lease_once_its_grace_ends() {
        let old = runtimeless_startup_lease(STARTUP_YOUNG_LEASE_GRACE + Duration::from_secs(1));
        assert!(!validate_live_leased_slots(old.clone()).await.unwrap());
        assert_eq!(record(&old, 0).state, SlotState::Dirty);

        let mut young = runtimeless_startup_lease(Duration::from_secs(1));
        assert!(validate_live_leased_slots(young.clone()).await.unwrap());
        // The grace was fixed when the pool opened; let it run out.
        for grace_ends in std::sync::Arc::get_mut(&mut young)
            .unwrap()
            .startup_young_leases
            .values_mut()
        {
            *grace_ends = now_secs();
        }
        assert!(!validate_live_leased_slots(young.clone()).await.unwrap());
        assert_eq!(record(&young, 0).state, SlotState::Dirty);
    }

    #[test]
    fn only_leases_written_within_the_grace_are_young() {
        let pool = test_pool(NetworkPoolConfig::new(5));
        let mut conn = pool.db.lock().unwrap();
        let now = now_secs();
        let pid = std::process::id() + 1;
        // Each row is last written `age` seconds ago, with the clock its
        // writer passes.
        for (slot, age, state, pid) in [
            (0, 10, "leased", None),
            (1, 91, "leased", None),
            // Released: it keeps its sandbox as previous-lease metadata, so
            // only its state rules it out.
            (2, 10, "dirty", None),
            // Launched: a missing runtime means it died, not that it is pending.
            (3, 10, "leased", Some(pid)),
            // Interrupted mid-setup: its allocation failed, so it is repaired.
            (4, 10, "leasing", None),
        ] {
            let sandbox_id = format!("sandbox-{slot}");
            let written = now - age;
            if state == "leasing" {
                wrote_one(
                    "claim_ephemeral_lease",
                    slots::claim_ephemeral_lease(
                        &conn,
                        &slots::EphemeralClaim {
                            slot_id: slot,
                            read_generation: 0,
                            read_state: SlotState::Missing.as_str(),
                            generation: 1,
                            sandbox_id: &sandbox_id,
                            sandbox_uid: net::sandbox_uid_for_slot(slot),
                            pod_netns_path: None,
                            memory_reservation_mib: 8320,
                            now: written,
                        },
                    )
                    .unwrap(),
                );
                continue;
            }
            lease_pooled_slot(&mut conn, slot, 1, &sandbox_id, 8320, written);
            if let Some(pid) = pid {
                wrote_one(
                    "record_lease_pid",
                    slots::record_lease_pid(&conn, slot, 1, &sandbox_id, pid, written).unwrap(),
                );
            }
            if state == "dirty" {
                wrote_one(
                    "release_lease",
                    slots::release_lease(&conn, slot, 1, &sandbox_id, written).unwrap(),
                );
            }
        }
        let young = query_startup_young_leases(&conn, now, STARTUP_YOUNG_LEASE_GRACE).unwrap();
        let slots: Vec<_> = young
            .iter()
            .map(|(key, ends)| (key.slot_id, *ends))
            .collect();
        assert_eq!(slots, vec![(0, now - 10 + 90)]);
    }

    #[tokio::test(start_paused = true)]
    async fn startup_health_recovery_retries_uncertainty_without_releasing_ownership() {
        for resolution in ["gone", "generation", "release"] {
            let mut pool = test_pool(NetworkPoolConfig::new(1));
            let (sender, mut jobs) = mpsc::channel(1);
            let sandbox_id = SandboxId::new().to_string();
            let (startup_leases, startup_leasing) = {
                let conn = pool.db.lock().unwrap();
                // A lease whose setup startup finds unfinished; the live
                // re-probe below promotes it to leased with unknown health.
                claim_ephemeral_slot(&conn, 0, 7, &sandbox_id, net::sandbox_uid_for_slot(0), 8320);
                // An invalid tracked PID gives Unknown evidence without
                // relying on host processes.
                record_pid(&conn, 0, 7, &sandbox_id, 0);
                (
                    query_startup_leases(&conn).unwrap(),
                    query_startup_leasing(&conn).unwrap(),
                )
            };
            let mutable_pool = std::sync::Arc::get_mut(&mut pool).unwrap();
            mutable_pool.startup_leases = Mutex::new(startup_leases);
            *mutable_pool.startup_leasing.get_mut().unwrap() = startup_leasing;
            mutable_pool.job_tx = sender;
            assert!(!reprobe_startup_leasing_with(&pool, |_| LeaseLiveness::Live).unwrap());
            pool.lease_health_recovery_pending
                .store(true, Ordering::Relaxed);
            pool.set_draining(true).unwrap();
            // Runtime uncertainty must not exhaust the networking retry budget,
            // and drain must not suspend this recovery obligation.
            for _ in 0..=MAX_SLOT_TRANSIENT_VALIDATION_RETRIES {
                fill_ready_slots(pool.clone()).await;
                assert!(pool.lease_health_recovery_pending.load(Ordering::Relaxed));
                assert_eq!(record(&pool, 0).state, SlotState::Leased);
                assert_eq!(record(&pool, 0).memory_reservation_mib, Some(8320));
                assert!(pool.validation_transient_failures.is_empty());
                tokio::task::yield_now().await;
                tokio::time::advance(POOL_FILL_RETRY_DELAY).await;
                assert!(pool.maintenance_failed.swap(false, Ordering::Relaxed));
                assert!(jobs.try_recv().is_err());
            }
            {
                let mut conn = pool.db.lock().unwrap();
                match resolution {
                    "gone" => {
                        // A relaunch publishes a PID whose process has exited.
                        record_pid(&conn, 0, 7, &sandbox_id, EXITED_PID);
                        conn.raw()
                            .execute_batch(
                                "CREATE TRIGGER reject_recovery BEFORE UPDATE ON network_slots
                            BEGIN SELECT RAISE(ABORT, 'injected recovery write failure'); END;",
                            )
                            .unwrap();
                    }
                    // The ephemeral lease is released and torn down, the slot
                    // is created again, and the sandbox takes it at the next
                    // generation, not yet launched.
                    "generation" => {
                        release_slot(&conn, 0, 7, &sandbox_id);
                        reset_ephemeral_slot(&conn, 0, 7);
                        create_ready_slot(&conn, 0, None);
                        lease_ready_slot(&mut conn, 0, 8, &sandbox_id, 8320, now_secs());
                    }
                    "release" => release_slot(&conn, 0, 7, &sandbox_id),
                    _ => unreachable!(),
                }
            }
            if resolution == "gone" {
                validate_live_leased_slots(pool.clone()).await.unwrap_err();
                assert_eq!(record(&pool, 0).state, SlotState::Leased);
                assert_eq!(record(&pool, 0).memory_reservation_mib, Some(8320));
                assert!(jobs.try_recv().is_err());
                pool.db
                    .lock()
                    .unwrap()
                    .raw()
                    .execute_batch("DROP TRIGGER reject_recovery")
                    .unwrap();
            }
            fill_ready_slots(pool.clone()).await;
            assert!(!pool.lease_health_recovery_pending.load(Ordering::Relaxed));
            if resolution == "gone" {
                assert_eq!(record(&pool, 0).state, SlotState::Dirty);
                assert_eq!(record(&pool, 0).health, SlotHealth::Unknown);
                assert_eq!(record(&pool, 0).memory_reservation_mib, None);
                assert!(matches!(jobs.try_recv(), Ok(())));
            } else {
                // A release clears the reservation itself, so only the gone
                // write's error shows whether recovery wrote the row.
                let row = record(&pool, 0);
                assert_eq!(
                    (
                        row.memory_reservation_mib,
                        row.last_error.as_deref() == Some("startup runtime gone; cleanup queued")
                    ),
                    (
                        if resolution == "release" {
                            None
                        } else {
                            Some(8320)
                        },
                        false
                    )
                );
                // The new lease keeps the health its allocation wrote; a
                // release leaves the slot's health unknown.
                assert_eq!(
                    record(&pool, 0).health,
                    if resolution == "generation" {
                        SlotHealth::Healthy
                    } else {
                        SlotHealth::Unknown
                    }
                );
                assert_eq!(
                    record(&pool, 0).state,
                    if resolution == "generation" {
                        SlotState::Leased
                    } else {
                        SlotState::Dirty
                    }
                );
            }
            assert!(jobs.try_recv().is_err());
            assert!(!validate_live_leased_slots(pool.clone()).await.unwrap());
            assert!(
                jobs.try_recv().is_err(),
                "completed recovery must not enqueue duplicate reclamation"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn startup_leasing_reprobe_retries_while_draining_and_stops_after_release() {
        let mut pool = test_pool(NetworkPoolConfig::new(1));
        let (sender, mut jobs) = mpsc::channel(1);
        std::sync::Arc::get_mut(&mut pool).unwrap().job_tx = sender;
        {
            let conn = pool.db.lock().unwrap();
            let sandbox_id = SandboxId::new().to_string();
            claim_ephemeral_slot(&conn, 0, 7, &sandbox_id, net::sandbox_uid_for_slot(0), 8320);
            // Invalid tracked PID gives Unknown without relying on host processes.
            record_pid(&conn, 0, 7, &sandbox_id, 0);
            *pool.startup_leasing.lock().unwrap() = query_startup_leasing(&conn).unwrap();
            *pool.startup_leases.lock().unwrap() = query_startup_leases(&conn).unwrap();
        }
        pool.set_draining(true).unwrap();
        fill_ready_slots(pool.clone()).await;
        assert_eq!(record(&pool, 0).state, SlotState::Leasing);
        assert_eq!(record(&pool, 0).memory_reservation_mib, Some(8320));
        assert!(pool.maintenance_failed.swap(false, Ordering::Relaxed));
        assert!(
            jobs.try_recv().is_err(),
            "periodic pump, not a sleeper, owns retry"
        );
        let held = record(&pool, 0).info;
        release_slot(
            &pool.db.lock().unwrap(),
            0,
            held.generation,
            &held.sandbox_id,
        );
        fill_ready_slots(pool.clone()).await;
        assert!(pool.startup_leasing.lock().unwrap().is_empty());
        tokio::time::advance(POOL_FILL_RETRY_DELAY).await;
        assert!(jobs.try_recv().is_err());
    }

    #[test]
    fn startup_and_reset_share_the_live_gone_unknown_policy() {
        for state in [
            SlotState::Leasing,
            SlotState::Leased,
            SlotState::Quarantined,
        ] {
            for liveness in [
                LeaseLiveness::Live,
                LeaseLiveness::Gone,
                LeaseLiveness::Unknown,
            ] {
                let record = SlotRecord {
                    info: SlotInfo {
                        sandbox_id: SandboxId::new().to_string(),
                        slot: 0,
                        generation: 7,
                        sandbox_uid: net::sandbox_uid_for_slot(0),
                        pid: None,
                        pod_netns: None,
                    },
                    state,
                    health: SlotHealth::Unknown,
                    lease_kind: LeaseKind::Pooled,
                    last_error: None,
                    memory_reservation_mib: Some(8320),
                };
                assert_eq!(
                    assert_lease_process_stopped_with(&record.info, liveness).is_ok(),
                    liveness == LeaseLiveness::Gone
                );
                let updates = runtime_reconcile_updates(vec![record], |_| liveness, |_| false);
                match (state, liveness) {
                    (_, LeaseLiveness::Gone) => assert!(matches!(
                        updates.as_slice(),
                        [RuntimeReconcileUpdate::DirtyLease { generation: 7, .. }]
                    )),
                    (SlotState::Leasing, LeaseLiveness::Live) => assert!(matches!(
                        updates.as_slice(),
                        [RuntimeReconcileUpdate::PromoteLeasing { generation: 7, .. }]
                    )),
                    _ => assert!(
                        updates.is_empty(),
                        "{state:?}/{liveness:?} must preserve ownership"
                    ),
                }
            }
        }
    }

    #[tokio::test]
    async fn ephemeral_collision_does_not_persist_an_unowned_leasing_row() {
        let pool = test_pool(NetworkPoolConfig::new(1));
        let holder = ResetClaim::acquire(&pool, 0).unwrap();
        assert!(matches!(
            pool.claim_ephemeral_slot_for_setup("sandbox-a", None, memory_admission()),
            Err(AllocateSlotError::InProgress(_))
        ));
        let row = record(&pool, 0);
        assert_eq!(row.state, SlotState::Missing);
        assert!(row.info.sandbox_id.is_empty());
        holder.disarm();
    }

    #[tokio::test]
    async fn aborted_ephemeral_claim_does_not_schedule_reset() {
        for failure in ["admission", "execute", "unchanged", "commit"] {
            let pool = test_pool(NetworkPoolConfig::new(1));
            {
                let conn = pool.db.lock().unwrap();
                match failure {
                    "execute" => conn.raw().execute_batch(
                        "CREATE TRIGGER reject_claim BEFORE UPDATE ON network_slots
                         BEGIN SELECT RAISE(ABORT, 'injected failure'); END;",
                    ).unwrap(),
                    "unchanged" => conn.raw().execute_batch(
                        "CREATE TRIGGER ignore_claim BEFORE UPDATE ON network_slots
                         BEGIN SELECT RAISE(IGNORE); END;",
                    ).unwrap(),
                    "commit" => conn.raw().execute_batch(
                        "CREATE TABLE parent (id INTEGER PRIMARY KEY);
                         CREATE TABLE child (id INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED);
                         CREATE TRIGGER fail_commit AFTER UPDATE ON network_slots
                         BEGIN INSERT INTO child VALUES (1); END;",
                    ).unwrap(),
                    _ => {},
                }
            }
            assert!(
                pool.claim_ephemeral_slot_for_setup(
                    "sandbox-a",
                    None,
                    if failure == "admission" {
                        None
                    } else {
                        memory_admission()
                    },
                )
                .is_err(),
                "{failure}"
            );
            assert_eq!(record(&pool, 0).state, SlotState::Missing, "{failure}");
            assert!(pool.active_resets.lock().unwrap().is_empty(), "{failure}");
            assert!(pool.task_tracker.is_empty(), "{failure}");
        }
    }

    #[tokio::test]
    async fn cancelled_ephemeral_waiter_retains_ownership_until_durable_completion() {
        for fail in [false, true] {
            let pool = test_pool(NetworkPoolConfig::new(1));
            let EphemeralSlotClaimResult::Claimed(claim) = pool
                .claim_ephemeral_slot_for_setup("sandbox-a", None, memory_admission())
                .unwrap()
            else {
                panic!("expected a new lease");
            };
            let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel();
            let worker = pool.clone();
            let waiter = tokio::spawn(async move {
                worker
                    .run_ephemeral_setup(claim, move || {
                        entered_tx.send(()).unwrap();
                        release_rx.recv().unwrap();
                        if fail {
                            Err(EphemeralSetupError::Validation(
                                SlotValidationError::Missing("injected setup failure".into()),
                            ))
                        } else {
                            Ok(())
                        }
                    })
                    .await
            });
            entered_rx.await.unwrap();
            waiter.abort();
            assert!(waiter.await.unwrap_err().is_cancelled());
            assert!(ResetClaim::acquire(&pool, 0).is_none());
            assert_eq!(record(&pool, 0).state, SlotState::Leasing);
            release_tx.send(()).unwrap();
            pool.task_tracker.close();
            pool.task_tracker.wait().await;
            assert_eq!(
                record(&pool, 0).state,
                if fail {
                    SlotState::Quarantined
                } else {
                    SlotState::Leased
                }
            );
            assert!(pool.active_resets.lock().unwrap().is_empty());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn ephemeral_completion_storage_failure_retains_and_retries_cleanup_intent() {
        let pool = test_pool(NetworkPoolConfig::new(1));
        let EphemeralSlotClaimResult::Claimed(claim) = pool
            .claim_ephemeral_slot_for_setup("sandbox-a", None, memory_admission())
            .unwrap()
        else {
            panic!("expected a new lease");
        };
        pool.db
            .lock()
            .unwrap()
            .raw()
            .execute_batch(
                "CREATE TRIGGER reject_completion BEFORE UPDATE ON network_slots
             BEGIN SELECT RAISE(FAIL, 'injected storage failure'); END;",
            )
            .unwrap();
        assert!(matches!(
            pool.mark_ephemeral_slot_leased(&claim),
            Err(AllocateSlotError::Store(_))
        ));
        {
            let recovery = pool.recover_ephemeral_persistence_failure(&claim);
            tokio::pin!(recovery);
            assert!(futures_util::poll!(&mut recovery).is_pending());
            assert_eq!(record(&pool, 0).state, SlotState::Leasing);
            assert!(ResetClaim::acquire(&pool, 0).is_none());
            pool.db
                .lock()
                .unwrap()
                .raw()
                .execute_batch("DROP TRIGGER reject_completion")
                .unwrap();
            tokio::time::advance(POOL_FILL_RETRY_DELAY).await;
            recovery.await;
        }
        let row = record(&pool, 0);
        assert_eq!(row.state, SlotState::Dirty);
        assert_eq!(row.info.sandbox_id, "sandbox-a");
        assert_eq!(row.memory_reservation_mib, None);
        drop(claim);
        pool.shutdown_token.cancel();
        pool.task_tracker.close();
        pool.task_tracker.wait().await;
    }

    #[tokio::test]
    async fn reset_collision_keeps_a_retry_after_the_holder_observes_a_leased_row() {
        let pool = test_pool(NetworkPoolConfig::new(1));
        let holder = ResetClaim::acquire(&pool, 0).unwrap();
        holder.disarm();
        // The holder is about to exit after observing a non-resettable row.
        // A release can enqueue another attempt before that holder drops.
        // An ephemeral row reaches host networking only through the teardown.
        {
            let conn = pool.db.lock().unwrap();
            lease_ephemeral_slot(&conn, 0, 7, "sandbox-a", None, 8320);
            release_slot(&conn, 0, 7, "sandbox-a");
        }
        let (teardown, teardowns) = refusing_teardown!();
        reset_slot_with(pool.clone(), 0, teardown).await;
        assert_eq!(teardowns.load(Ordering::SeqCst), 0);
        assert!(
            reset_candidates(&pool, u32::MAX)
                .unwrap()
                .entries
                .is_empty()
        );
        drop(holder);
        assert_eq!(
            reset_candidates(&pool, u32::MAX).unwrap().entries,
            vec![(0, 7)]
        );
    }

    #[test]
    fn durable_work_scan_rotates_past_held_owners_without_reclaiming_them() {
        // More than one page of durable work, with the entire first page still
        // owned by blocking work whose async waiter may already have gone.
        for state in ["dirty", "resetting", "creating", "destroying"] {
            let pool = test_pool(NetworkPoolConfig::new(48));
            {
                // Every slot's generation-7 lease was released; the reset
                // worker then claimed it, or finished it and the maintenance
                // worker claimed the slot.
                let mut conn = pool.db.lock().unwrap();
                for slot in 0..48 {
                    let sandbox_id = format!("sandbox-{slot}");
                    lease_pooled_slot(&mut conn, slot, 7, &sandbox_id, 8320, now_secs());
                    release_slot(&conn, slot, 7, &sandbox_id);
                    match state {
                        "resetting" => wrote_one(
                            "begin_reset",
                            slots::reset::begin_reset(&conn, slot, 7, now_secs()).unwrap(),
                        ),
                        "creating" => {
                            reset_ephemeral_slot(&conn, slot, 7);
                            wrote_one(
                                "claim_missing_for_create",
                                slots::worker::claim_missing_for_create(
                                    &conn,
                                    slot,
                                    7,
                                    "unknown",
                                    now_secs(),
                                )
                                .unwrap(),
                            );
                        }
                        "destroying" => {
                            reset_pooled_slot(&conn, slot, 7);
                            wrote_one(
                                "claim_for_destroy",
                                slots::worker::claim_for_destroy(&conn, slot, now_secs()).unwrap(),
                            );
                        }
                        _ => {}
                    }
                }
            }
            // Neutral guards share the registry, so they hide slots the same way.
            let owners: Vec<_> = (0..20)
                .step_by(2)
                .map(|slot| ResetClaim::acquire(&pool, slot).unwrap())
                .collect();
            let neutral_owners: Vec<_> = (1..20)
                .step_by(2)
                .map(|slot| SlotGuard::try_acquire(&pool, slot).unwrap())
                .collect();
            let mut cursor = u32::MAX;
            let mut discovered = std::collections::BTreeSet::new();
            for _ in 0..8 {
                if matches!(state, "dirty" | "resetting") {
                    let page = reset_candidates(&pool, cursor).unwrap();
                    cursor = page.next_cursor;
                    discovered.extend(page.entries.into_iter().map(|(slot, _)| slot));
                } else {
                    let (next, slots) = recover_abandoned_work(&pool, cursor).unwrap();
                    cursor = next;
                    discovered.extend(slots);
                }
            }
            for slot in 0..20 {
                assert_eq!(
                    record(&pool, slot).state,
                    state.parse::<SlotState>().unwrap()
                );
                assert!(!discovered.contains(&slot));
            }
            if state == "creating" {
                for slot in 20..48 {
                    let recovered = record(&pool, slot);
                    assert_eq!(recovered.state, SlotState::Missing);
                    assert_eq!(recovered.health, SlotHealth::Degraded);
                    assert_eq!(recovered.info.generation, 7);
                }
            } else {
                assert_eq!(discovered, (20..48).collect());
            }
            for owner in owners {
                owner.disarm();
            }
            drop(neutral_owners);
        }
    }

    #[tokio::test]
    async fn reset_claim_survives_cancelled_waiter_until_blocking_work_finishes() {
        // A neutral guard is moved, not cloned, into the blocking work.
        for neutral in [false, true] {
            let mut pool = test_pool(NetworkPoolConfig::new(1));
            let (sender, mut jobs) = mpsc::channel(1);
            std::sync::Arc::get_mut(&mut pool).unwrap().job_tx = sender;
            let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel();
            let (finished_tx, finished_rx) = tokio::sync::oneshot::channel();
            let owned = pool.clone();
            let waiter = tokio::spawn(async move {
                let claim = (!neutral).then(|| ResetClaim::acquire(&owned, 0).unwrap());
                let guard = neutral.then(|| SlotGuard::try_acquire(&owned, 0).unwrap());
                let blocking_owner = (claim.clone(), guard);
                tokio::task::spawn_blocking(move || {
                    let _owner = blocking_owner;
                    entered_tx.send(()).unwrap();
                    release_rx.recv().unwrap();
                    drop(_owner);
                    finished_tx.send(()).unwrap();
                })
                .await
                .unwrap();
            });
            let held = || {
                ResetClaim::acquire(&pool, 0).is_none()
                    && SlotGuard::try_acquire(&pool, 0).is_none()
            };
            entered_rx.await.unwrap();
            assert!(held(), "neutral {neutral}");
            waiter.abort();
            assert!(waiter.await.unwrap_err().is_cancelled());
            assert!(held(), "host work still owns the slot; neutral {neutral}");
            assert!(jobs.try_recv().is_err(), "neutral {neutral}");
            release_tx.send(()).unwrap();
            finished_rx.await.unwrap();
            assert_eq!(
                jobs.try_recv().is_ok(),
                !neutral,
                "only the armed claim retries"
            );
            assert!(
                SlotGuard::try_acquire(&pool, 0).is_some(),
                "abandoned durable claim is recoverable; neutral {neutral}"
            );
        }
    }

    #[cfg(target_os = "linux")]
    struct SandboxMarkerProcess(std::process::Child);

    #[cfg(target_os = "linux")]
    impl SandboxMarkerProcess {
        fn spawn(sandbox_id: &str) -> Self {
            // Keep the marker in the tracked PID's command line. A shell may
            // exec a single external command and drop its own argv entirely.
            let marker = Self(
                std::process::Command::new("sh")
                    .arg("-c")
                    .arg("while :; do :; done")
                    .arg(sandbox_id)
                    .spawn()
                    .unwrap(),
            );
            // `spawn` returns once the child is inside exec, before the kernel
            // publishes the new argv. Until then `/proc/<pid>/cmdline` is
            // empty and the liveness probe reads the process as not owning
            // the sandbox, so wait for the token the probe matches.
            let cmdline = format!("/proc/{}/cmdline", marker.id());
            let give_up = std::time::Instant::now() + std::time::Duration::from_secs(30);
            while !std::fs::read(&cmdline)
                .unwrap_or_default()
                .split(|byte| *byte == 0)
                .any(|arg| arg == sandbox_id.as_bytes())
            {
                assert!(
                    std::time::Instant::now() < give_up,
                    "{cmdline} never showed the {sandbox_id} marker"
                );
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            marker
        }

        fn id(&self) -> u32 {
            self.0.id()
        }
    }

    #[cfg(target_os = "linux")]
    impl Drop for SandboxMarkerProcess {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    fn test_pool(config: NetworkPoolConfig) -> std::sync::Arc<NetworkPool> {
        NetworkPool::open_in_memory_for_test(config)
    }

    #[test]
    fn startup_preflight_rejects_unsafe_capacity_without_repairing_the_store() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("slots.db");
        let config = NetworkPoolConfig::new(2);
        // Preflight must not create a missing authoritative store.
        NetworkPool::validate_startup(&config, &path).unwrap_err();
        assert!(!path.exists());
        let mut conn = Connection::from_raw(rusqlite::Connection::open(&path).unwrap());
        init_in_memory_db(&mut conn, &config).unwrap();
        // Slot 1 is created, leased, then released and torn down, then holds
        // a state a newer release wrote.
        for state in ["creating", "ready", "leased", "missing", "future-state"] {
            match state {
                "creating" => wrote_one(
                    "claim_missing_for_create",
                    slots::worker::claim_missing_for_create(&conn, 1, 0, "unknown", now_secs())
                        .unwrap(),
                ),
                "ready" => wrote_one(
                    "mark_created_ready",
                    slots::worker::mark_created_ready(&conn, 1, 0, None, now_secs()).unwrap(),
                ),
                "leased" => lease_ready_slot(&mut conn, 1, 1, "sandbox-a", 8320, now_secs()),
                "missing" => {
                    release_slot(&conn, 1, 1, "sandbox-a");
                    reset_ephemeral_slot(&conn, 1, 1);
                }
                _ => {
                    conn.raw()
                        .execute(
                            "UPDATE network_slots SET state = ?1 WHERE slot_id = 1",
                            [state],
                        )
                        .unwrap();
                }
            }
            if state == "missing" {
                NetworkPool::validate_startup(&NetworkPoolConfig::new(1), &path).unwrap();
                continue;
            }
            NetworkPool::validate_startup(&NetworkPoolConfig::new(1), &path).unwrap_err();
            // Slot 0 stays missing, so slot 1's state is the only other one.
            let persisted: Vec<String> = slots::state_health_counts(&conn)
                .unwrap()
                .into_iter()
                .map(|(state, _, _)| state)
                .filter(|state| state != "missing")
                .collect();
            assert_eq!(persisted, [state]);
        }
    }

    #[test]
    fn startup_repair_does_not_turn_partial_host_work_into_safe_shrink() {
        for state in ["creating", "destroying", "missing", "old-schema"] {
            let pool = test_pool(NetworkPoolConfig::new(2));
            let mut conn = pool.db.lock().unwrap();
            match state {
                "creating" | "missing" => {
                    wrote_one(
                        "claim_missing_for_create",
                        slots::worker::claim_missing_for_create(&conn, 1, 0, "unknown", now_secs())
                            .unwrap(),
                    );
                    if state == "missing" {
                        wrote_one(
                            "degrade_failed_create",
                            slots::worker::degrade_failed_create(
                                &conn,
                                1,
                                0,
                                "create failed",
                                now_secs(),
                            )
                            .unwrap(),
                        );
                    }
                }
                "destroying" => {
                    create_ready_slot(&conn, 1, None);
                    wrote_one(
                        "claim_for_destroy",
                        slots::worker::claim_for_destroy(&conn, 1, now_secs()).unwrap(),
                    );
                }
                _ => {
                    // The pool's slots, as a binary on schema 0 stamps them.
                    create_ready_slot(&conn, 1, None);
                    slots::stamp_schema_version(&conn, 0, now_secs()).unwrap();
                }
            }
            init_db(&mut conn, &NetworkPoolConfig::new(2)).unwrap();
            let pending = query_record_by_slot(&conn, 1).unwrap().unwrap();
            assert_eq!(
                pending.state,
                if state == "destroying" {
                    SlotState::Destroying
                } else {
                    SlotState::Missing
                },
                "{state}"
            );
            // A destroy claim resets health to unknown, and repair keeps it.
            assert_eq!(
                pending.health,
                if state == "destroying" {
                    SlotHealth::Unknown
                } else {
                    SlotHealth::Degraded
                },
                "{state}"
            );
            assert!(
                init_db(&mut conn, &NetworkPoolConfig::new(1)).is_err(),
                "{state}"
            );
        }
    }

    #[test]
    fn startup_shrink_preserves_owned_slots() {
        for state in ["leasing", "leased", "dirty", "resetting", "quarantined"] {
            let pool = test_pool(NetworkPoolConfig::new(2));
            let mut conn = pool.db.lock().unwrap();
            if state == "leasing" {
                claim_ephemeral_slot(&conn, 1, 7, "sandbox-a", 1234, 8320);
            } else if state == "leased" {
                lease_pooled_slot(&mut conn, 1, 7, "sandbox-a", 8320, now_secs());
            } else {
                // Only a lease that recorded a pod namespace is retired for
                // losing it.
                lease_ephemeral_slot(&conn, 1, 7, "sandbox-a", Some("/run/netns/pod-a"), 8320);
            }
            // A lease whose pod namespace disappeared keeps its reservation
            // through cleanup, and a failed reset can quarantine it with the
            // lease still recorded.
            if matches!(state, "dirty" | "resetting" | "quarantined") {
                wrote_one(
                    "retire_stale_pod_namespace_lease",
                    slots::retire_stale_pod_namespace_lease(
                        &conn,
                        1,
                        7,
                        "sandbox-a",
                        "pod namespace disappeared",
                        now_secs(),
                    )
                    .unwrap(),
                );
            }
            if matches!(state, "resetting" | "quarantined") {
                wrote_one(
                    "begin_reset",
                    slots::reset::begin_reset(&conn, 1, 7, now_secs()).unwrap(),
                );
            }
            if state == "quarantined" {
                wrote_one(
                    "quarantine_reset_preserving_lease",
                    slots::reset::quarantine_reset_preserving_lease(
                        &conn,
                        1,
                        7,
                        "reset failed",
                        now_secs(),
                    )
                    .unwrap(),
                );
            }
            assert!(
                init_db(&mut conn, &NetworkPoolConfig::new(1)).is_err(),
                "{state}"
            );
            let row = query_record_by_slot(&conn, 1).unwrap().unwrap();
            assert_eq!(row.state.as_str(), state);
            assert_eq!(row.info.sandbox_id, "sandbox-a");
            assert_eq!(row.info.generation, 7);
            assert_eq!(row.memory_reservation_mib, Some(8320));
        }
        let pool = test_pool(NetworkPoolConfig::new(2));
        init_db(&mut pool.db.lock().unwrap(), &NetworkPoolConfig::new(1)).unwrap();
        // Unleased does not mean torn down: these states can still own netns,
        // veth and firewall resources even without a recorded pod namespace.
        for state in ["ready", "creating", "destroying"] {
            let pool = test_pool(NetworkPoolConfig::new(2));
            let mut conn = pool.db.lock().unwrap();
            if state == "creating" {
                wrote_one(
                    "claim_missing_for_create",
                    slots::worker::claim_missing_for_create(&conn, 1, 0, "unknown", now_secs())
                        .unwrap(),
                );
            } else {
                create_ready_slot(&conn, 1, None);
            }
            if state == "ready" {
                // Unknown health, as startup repair leaves a ready slot, so
                // only the state makes the shrink unsafe.
                slots::mark_ready_slots_unvalidated(&conn, now_secs()).unwrap();
            }
            if state == "destroying" {
                wrote_one(
                    "claim_for_destroy",
                    slots::worker::claim_for_destroy(&conn, 1, now_secs()).unwrap(),
                );
            }
            assert!(
                init_db(&mut conn, &NetworkPoolConfig::new(1)).is_err(),
                "{state}"
            );
            assert_eq!(
                query_record_by_slot(&conn, 1).unwrap().unwrap().state,
                state.parse::<SlotState>().unwrap()
            );
        }
    }

    #[test]
    fn store_read_failures_are_not_absence_or_empty_inventory() {
        let pool = test_pool(NetworkPoolConfig::new(1));
        assert!(pool.get("sandbox-a").unwrap().is_none());
        assert!(!pool.is_draining().unwrap());
        pool.db
            .lock()
            .unwrap()
            .raw()
            .execute_batch("DROP TABLE network_slots; DROP TABLE network_pool_meta;")
            .unwrap();
        pool.get("sandbox-a").unwrap_err();
        pool.get_record("sandbox-a").unwrap_err();
        pool.dirty_infos_for_sandbox("sandbox-a").unwrap_err();
        pool.all_records().unwrap_err();
        pool.counts().unwrap_err();
        pool.is_draining().unwrap_err();
        pool.release("sandbox-a").unwrap_err();
        assert!(matches!(
            pool.claim_allocation("sandbox-a", None, memory_admission()),
            Err(AllocateSlotError::Store(_))
        ));
    }

    #[test]
    fn unknown_persisted_vocabulary_blocks_startup_and_inventory() {
        for statement in [
            "UPDATE network_slots SET state = 'future-state'",
            "UPDATE network_slots SET health = 'future-health'",
            "UPDATE network_slots SET lease_kind = 'future-kind'",
        ] {
            let pool = test_pool(NetworkPoolConfig::new(1));
            pool.db
                .lock()
                .unwrap()
                .raw()
                .execute_batch(statement)
                .unwrap();
            assert!(pool.all_records().is_err(), "{statement}");
            assert!(
                init_db(&mut pool.db.lock().unwrap(), &NetworkPoolConfig::new(1)).is_err(),
                "{statement}"
            );
        }
    }

    async fn worker_hook_guard() -> tokio::sync::MutexGuard<'static, ()> {
        static LOCK: std::sync::OnceLock<tokio::sync::Mutex<()>> = std::sync::OnceLock::new();
        LOCK.get_or_init(|| tokio::sync::Mutex::new(()))
            .lock()
            .await
    }

    fn record(pool: &NetworkPool, slot_id: u32) -> SlotRecord {
        let conn = pool.db.lock().unwrap();
        query_record_by_slot(&conn, slot_id).unwrap().unwrap()
    }

    fn memory_admission() -> Option<NewLeaseMemoryReservation> {
        Some(NewLeaseMemoryReservation {
            memory_reservation_mib: 8320,
        })
    }

    /// A valid PID no process can have: Linux allocates PIDs below its
    /// `PID_MAX_LIMIT` of 2^22.
    const EXITED_PID: u32 = 1 << 22;

    /// Panics unless the guarded store write `what` matched one row.
    fn wrote_one(what: &str, rows: usize) {
        if rows != 1 {
            panic!("{what} matched {rows} rows");
        }
    }

    /// Makes missing slot `slot_id` a healthy ready pooled slot on
    /// `pod_netns_path`, as a pool fill creates it.
    fn create_ready_slot(conn: &Connection, slot_id: u32, pod_netns_path: Option<&str>) {
        let slot = slots::slot_by_id(conn, slot_id).unwrap().unwrap();
        let now = now_secs();
        wrote_one(
            "claim_missing_for_create",
            slots::worker::claim_missing_for_create(
                conn,
                slot_id,
                slot.generation,
                slot.health.as_str(),
                now,
            )
            .unwrap(),
        );
        wrote_one(
            "mark_created_ready",
            slots::worker::mark_created_ready(conn, slot_id, slot.generation, pod_netns_path, now)
                .unwrap(),
        );
    }

    /// Leases missing slot `slot_id` to `sandbox_id` at `generation` as a
    /// healthy pooled lease last written at `now`, as an allocation does:
    /// the slot is created, then leased as the lowest ready slot.
    fn lease_pooled_slot(
        conn: &mut Connection,
        slot_id: u32,
        generation: u64,
        sandbox_id: &str,
        memory_reservation_mib: u64,
        now: u64,
    ) {
        create_ready_slot(conn, slot_id, None);
        lease_ready_slot(
            conn,
            slot_id,
            generation,
            sandbox_id,
            memory_reservation_mib,
            now,
        );
    }

    /// Leases ready slot `slot_id`, the lowest ready one, to `sandbox_id` at
    /// `generation` as a healthy pooled lease last written at `now`, as an
    /// allocation does.
    fn lease_ready_slot(
        conn: &mut Connection,
        slot_id: u32,
        generation: u64,
        sandbox_id: &str,
        memory_reservation_mib: u64,
        now: u64,
    ) {
        let tx = Transaction::deferred(conn).unwrap();
        let ready = slots::ready_slot_to_lease(&tx, None)
            .unwrap()
            .filter(|ready| ready.slot_id() == slot_id)
            .expect("the slot is the lowest ready slot");
        ready
            .lease(&slots::PooledLease {
                generation,
                sandbox_id,
                sandbox_uid: net::sandbox_uid_for_slot(slot_id),
                memory_reservation_mib,
                now,
            })
            .unwrap();
        tx.commit().unwrap();
    }

    /// Claims missing slot `slot_id` for an ephemeral lease of `sandbox_id`
    /// at `generation`, keeping the namespace it read and leaving it
    /// `leasing`, as a dynamic allocation does.
    fn claim_ephemeral_slot(
        conn: &Connection,
        slot_id: u32,
        generation: u64,
        sandbox_id: &str,
        sandbox_uid: u32,
        memory_reservation_mib: u64,
    ) {
        let slot = slots::slot_by_id(conn, slot_id).unwrap().unwrap();
        wrote_one(
            "claim_ephemeral_lease",
            slots::claim_ephemeral_lease(
                conn,
                &slots::EphemeralClaim {
                    slot_id,
                    read_generation: slot.generation,
                    read_state: slot.state.as_str(),
                    generation,
                    sandbox_id,
                    sandbox_uid,
                    pod_netns_path: slot.pod_netns_path.as_deref(),
                    memory_reservation_mib,
                    now: now_secs(),
                },
            )
            .unwrap(),
        );
    }

    /// [`claim_ephemeral_slot`], then the completed setup: the network is
    /// handed off to `pod_netns_path` when one is given, and the slot is a
    /// healthy `leased` ephemeral lease.
    fn lease_ephemeral_slot(
        conn: &Connection,
        slot_id: u32,
        generation: u64,
        sandbox_id: &str,
        pod_netns_path: Option<&str>,
        memory_reservation_mib: u64,
    ) {
        claim_ephemeral_slot(
            conn,
            slot_id,
            generation,
            sandbox_id,
            net::sandbox_uid_for_slot(slot_id),
            memory_reservation_mib,
        );
        if let Some(target) = pod_netns_path {
            wrote_one(
                "hand_off_namespace",
                slots::hand_off_namespace(
                    conn,
                    slot_id,
                    generation,
                    SlotState::Leasing,
                    None,
                    Some(target),
                    now_secs(),
                )
                .unwrap(),
            );
        }
        wrote_one(
            "mark_ephemeral_leased",
            slots::mark_ephemeral_leased(conn, slot_id, generation, sandbox_id, now_secs())
                .unwrap(),
        );
    }

    /// Releases the lease `sandbox_id` holds on slot `slot_id` at
    /// `generation`: the slot turns dirty and keeps the lease's sandbox and
    /// UID for its reset.
    fn release_slot(conn: &Connection, slot_id: u32, generation: u64, sandbox_id: &str) {
        wrote_one(
            "release_lease",
            slots::release_lease(conn, slot_id, generation, sandbox_id, now_secs()).unwrap(),
        );
    }

    /// Resets dirty slot `slot_id` at `generation` as the reset worker tears
    /// down an ephemeral lease: the slot is a missing pooled slot again.
    fn reset_ephemeral_slot(conn: &Connection, slot_id: u32, generation: u64) {
        wrote_one(
            "begin_reset",
            slots::reset::begin_reset(conn, slot_id, generation, now_secs()).unwrap(),
        );
        wrote_one(
            "finish_ephemeral_reset",
            slots::reset::finish_ephemeral_reset(conn, slot_id, generation, now_secs()).unwrap(),
        );
    }

    /// Resets dirty slot `slot_id` at `generation` as the reset worker scrubs
    /// a pooled lease: the slot is a healthy ready pooled slot in the root
    /// namespace again.
    fn reset_pooled_slot(conn: &Connection, slot_id: u32, generation: u64) {
        wrote_one(
            "begin_reset",
            slots::reset::begin_reset(conn, slot_id, generation, now_secs()).unwrap(),
        );
        wrote_one(
            "finish_pooled_reset",
            slots::reset::finish_pooled_reset(conn, slot_id, generation, None, now_secs()).unwrap(),
        );
    }

    /// Records `pid` on the leasing or leased lease of `sandbox_id` on slot
    /// `slot_id` at `generation`, as a launch publishes it.
    fn record_pid(conn: &Connection, slot_id: u32, generation: u64, sandbox_id: &str, pid: u32) {
        wrote_one(
            "record_lease_pid",
            slots::record_lease_pid(conn, slot_id, generation, sandbox_id, pid, now_secs())
                .unwrap(),
        );
    }

    #[test]
    fn zero_warm_pool_config_is_valid() {
        let mut config = NetworkPoolConfig::new(4);
        config.target_ready_slots = 0;
        config.retained_ready_slots = 0;
        config.min_ready_slots = 0;

        validate_config(&config).unwrap();
        assert!(!config.warm_pool_enabled());
    }

    /// An update has to be answerable as publishable-or-not *before* a caller
    /// acts on it. The live slot-increase path creates kernel loop devices and
    /// `/dev` nodes for the new budget and never removes them, so validating
    /// only inside `update_config` would let a malformed admin request leave
    /// durable host state behind — repeatably, since the request can be retried.
    #[test]
    fn candidate_config_rejects_an_unpublishable_update_without_applying_it() {
        let mut config = NetworkPoolConfig::new(4);
        config.target_ready_slots = 0;
        config.retained_ready_slots = 0;
        config.min_ready_slots = 0;
        let pool = test_pool(config);

        // Ready slots above the ceiling: rejected by the same validation
        // `update_config` applies.
        let invalid = NetworkPoolConfigUpdate {
            max_slots: Some(8),
            target_ready_slots: Some(99),
            retained_ready_slots: None,
            min_ready_slots: None,
        };
        assert!(
            pool.candidate_config(&invalid).is_err(),
            "an update that update_config would reject must be rejectable up front"
        );
        assert_eq!(
            pool.config().max_slots,
            4,
            "validating a candidate must not publish it"
        );

        // A shrink is refused live, so the increase path must not act on one.
        let shrink = NetworkPoolConfigUpdate {
            max_slots: Some(2),
            target_ready_slots: None,
            retained_ready_slots: None,
            min_ready_slots: None,
        };
        pool.candidate_config(&shrink).unwrap_err();

        // The publishable increase resolves to the budget that will be applied,
        // which is what the capacity step must size devices from.
        let valid = NetworkPoolConfigUpdate {
            max_slots: Some(8),
            target_ready_slots: None,
            retained_ready_slots: None,
            min_ready_slots: None,
        };
        let candidate = pool
            .candidate_config(&valid)
            .expect("a valid increase yields a candidate");
        assert_eq!(candidate.max_slots, 8);
        assert_eq!(
            pool.config().max_slots,
            4,
            "still not published until update_config runs"
        );
        assert_eq!(pool.update_config(valid).unwrap().max_slots, 8);
        assert_eq!(pool.config().max_slots, 8);
    }

    #[test]
    fn dynamic_claim_records_ephemeral_requested_namespace() {
        let mut config = NetworkPoolConfig::new(2);
        config.target_ready_slots = 0;
        config.retained_ready_slots = 0;
        config.min_ready_slots = 0;
        let pool = test_pool(config);

        let claim = pool
            .claim_ephemeral_slot_for_setup(
                "sandbox-a",
                Some("pod-a".to_string()),
                memory_admission(),
            )
            .unwrap();
        let EphemeralSlotClaimResult::Claimed(claim) = claim else {
            panic!("expected a new dynamic claim");
        };

        assert_eq!(claim.info.slot, 0);
        assert_eq!(claim.info.pod_netns.as_deref(), Some("pod-a"));
        let record = record(&pool, 0);
        assert_eq!(record.state, SlotState::Leasing);
        assert_eq!(record.lease_kind, LeaseKind::Ephemeral);
        assert_eq!(record.info.sandbox_id, "sandbox-a");
        assert_eq!(
            record.info.pod_netns, None,
            "old namespace remains authoritative until teardown"
        );
        assert_eq!(record.memory_reservation_mib, Some(8320));
    }

    #[test]
    fn dynamic_claim_can_borrow_idle_ready_slot() {
        let mut config = NetworkPoolConfig::new(1);
        config.target_ready_slots = 0;
        config.retained_ready_slots = 0;
        config.min_ready_slots = 0;
        let pool = test_pool(config);
        create_ready_slot(&pool.db.lock().unwrap(), 0, Some("old-pod"));

        let claim = pool
            .claim_ephemeral_slot_for_setup(
                "sandbox-a",
                Some("pod-a".to_string()),
                memory_admission(),
            )
            .unwrap();
        let EphemeralSlotClaimResult::Claimed(claim) = claim else {
            panic!("expected a borrowed ready slot");
        };

        assert_eq!(claim.info.slot, 0);
        let current = record(&pool, 0);
        assert_eq!(current.state, SlotState::Leasing);
        assert_eq!(current.lease_kind, LeaseKind::Ephemeral);
        assert_eq!(current.info.pod_netns.as_deref(), Some("old-pod"));
        let error = pool
            .handoff_network_namespace_with(
                0,
                claim.info.generation,
                SlotState::Leasing,
                Some("pod-a"),
                |_, _, previous| {
                    assert_eq!(previous, Some("old-pod"));
                    Err(net::NetworkTeardownError::Remaining {
                        resource: "sveth".into(),
                    })
                },
            )
            .unwrap_err();
        pool.persist_ephemeral_setup_failure(
            &claim,
            SetupRetryKey::ephemeral(0),
            &EphemeralSetupError::Handoff(error),
        )
        .unwrap();
        drop(claim);
        {
            let conn = pool.db.lock().unwrap();
            reconcile_startup(&conn, &pool.config()).unwrap();
        }
        assert_eq!(record(&pool, 0).info.pod_netns.as_deref(), Some("old-pod"));
        let EphemeralSlotClaimResult::Claimed(claim) = pool
            .claim_ephemeral_slot_for_setup("sandbox-b", Some("pod-b".into()), memory_admission())
            .unwrap()
        else {
            panic!("expected retry claim")
        };
        // A superseded task cannot even enter teardown.
        assert!(
            pool.handoff_network_namespace_with(
                0,
                claim.info.generation - 1,
                SlotState::Leasing,
                Some("pod-b"),
                |_, _, _| panic!("stale teardown")
            )
            .is_err()
        );
        pool.handoff_network_namespace_with(
            0,
            claim.info.generation,
            SlotState::Leasing,
            Some("pod-b"),
            |_, _, previous| {
                assert_eq!(previous, Some("old-pod"));
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(record(&pool, 0).info.pod_netns.as_deref(), Some("pod-b"));
        let error = EphemeralSetupError::Setup(net::NetworkSetupError::HostVeth {
            source: net::NetworkOpError::transient("setup failed"),
        });
        pool.persist_ephemeral_setup_failure(&claim, SetupRetryKey::ephemeral(0), &error)
            .unwrap();
        drop(claim);
        pool.update_config(NetworkPoolConfigUpdate {
            target_ready_slots: Some(1),
            retained_ready_slots: Some(1),
            ..Default::default()
        })
        .unwrap();
        let (slot, generation) = claim_missing_for_create(&pool, true).unwrap();
        assert_eq!(record(&pool, slot).info.pod_netns.as_deref(), Some("pod-b"));
        pool.handoff_network_namespace_with(
            slot,
            generation,
            SlotState::Creating,
            None,
            |_, _, previous| {
                assert_eq!(previous, Some("pod-b"));
                Ok(())
            },
        )
        .unwrap();
        assert!(record(&pool, slot).info.pod_netns.is_none());
    }

    #[test]
    fn active_lease_rejects_requested_namespace_mismatch() {
        let info = SlotInfo {
            sandbox_id: "sandbox-a".to_string(),
            slot: 0,
            generation: 1,
            sandbox_uid: net::sandbox_uid_for_slot(0),
            pid: None,
            pod_netns: Some("pod-a".to_string()),
        };
        let record = SlotRecord {
            info,
            state: SlotState::Leased,
            health: SlotHealth::Healthy,
            lease_kind: LeaseKind::Ephemeral,
            last_error: None,
            memory_reservation_mib: Some(8320),
        };

        active_record_to_allocate_result(&record, &Some("pod-b".to_string())).unwrap_err();
        assert!(
            active_record_to_allocate_result(&record, &Some("pod-a".to_string()))
                .unwrap()
                .is_some()
        );
    }

    // Catches a node-manager that starts with a sandbox namespace directory
    // while a slot's namespace is still where it lived without one.
    #[test]
    fn a_slot_namespace_left_in_the_old_directory_refuses_startup() {
        let old = tempfile::tempdir().unwrap();
        let records: Vec<_> = [0, 1]
            .map(|slot| SlotRecord {
                info: SlotInfo {
                    sandbox_id: String::new(),
                    slot,
                    generation: 1,
                    sandbox_uid: net::sandbox_uid_for_slot(slot),
                    pid: None,
                    pod_netns: None,
                },
                state: SlotState::Ready,
                health: SlotHealth::Healthy,
                lease_kind: LeaseKind::Pooled,
                last_error: None,
                memory_reservation_mib: None,
            })
            .into();
        require_no_stranded_namespaces(&records, old.path()).unwrap();
        std::fs::write(old.path().join(records[1].info.ns_name()), "").unwrap();
        let refused = require_no_stranded_namespaces(&records, old.path()).unwrap_err();
        assert!(
            matches!(refused, PoolOpenError::StrandedNamespace { slot: 1, .. }),
            "{refused:?}"
        );
    }

    #[test]
    fn reset_guard_preserves_a_live_vm_without_a_tracked_pid() {
        let info = SlotInfo {
            sandbox_id: "sandbox-a".to_string(),
            slot: 0,
            generation: 1,
            sandbox_uid: net::sandbox_uid_for_slot(0),
            pid: None,
            pod_netns: Some("pod-a".to_string()),
        };

        let err = assert_lease_process_stopped_with(&info, LeaseLiveness::Live)
            .expect_err("live VM must block slot reset");

        assert!(matches!(
            err,
            SlotResetError::RuntimeNotGone {
                slot: 0,
                generation: 1,
                liveness: LeaseLiveness::Live,
                ..
            }
        ));
        assert_eq!(err.disposition(), SlotResetDisposition::WaitForLeaseProcess);
    }

    #[test]
    fn dynamic_claim_retires_dead_lease_when_pod_namespace_disappeared() {
        let mut config = NetworkPoolConfig::new(2);
        config.target_ready_slots = 0;
        config.retained_ready_slots = 0;
        config.min_ready_slots = 0;
        let pool = test_pool(config);
        lease_ephemeral_slot(
            &pool.db.lock().unwrap(),
            0,
            1,
            "sandbox-a",
            Some("space-test-missing-netns-old"),
            8320,
        );

        let claim = pool
            .claim_ephemeral_slot_for_setup(
                "sandbox-a",
                Some("space-test-missing-netns-new".to_string()),
                memory_admission(),
            )
            .unwrap();
        let EphemeralSlotClaimResult::Claimed(claim) = claim else {
            panic!("expected a fresh claim after retiring stale lease");
        };

        assert_eq!(claim.info.slot, 1);
        assert_eq!(
            claim.info.pod_netns.as_deref(),
            Some("space-test-missing-netns-new")
        );
        let stale = record(&pool, 0);
        assert_eq!(stale.state, SlotState::Dirty);
        assert_eq!(stale.health, SlotHealth::Degraded);
        assert_eq!(stale.info.sandbox_id, "sandbox-a");
        assert!(
            stale
                .last_error
                .as_deref()
                .unwrap()
                .contains("retired stale network lease for sandbox sandbox-a")
        );
        assert_eq!(pool.get("sandbox-a").unwrap().unwrap().slot, 1);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn dynamic_claim_keeps_live_lease_when_pod_namespace_mismatches() {
        let mut config = NetworkPoolConfig::new(2);
        config.target_ready_slots = 0;
        config.retained_ready_slots = 0;
        config.min_ready_slots = 0;
        let pool = test_pool(config);
        let child = SandboxMarkerProcess::spawn("sandbox-a");
        {
            let conn = pool.db.lock().unwrap();
            lease_ephemeral_slot(
                &conn,
                0,
                1,
                "sandbox-a",
                Some("space-test-missing-netns-old"),
                8320,
            );
            wrote_one(
                "record_lease_pid",
                slots::record_lease_pid(&conn, 0, 1, "sandbox-a", child.id(), now_secs()).unwrap(),
            );
        }

        let error = pool
            .claim_ephemeral_slot_for_setup(
                "sandbox-a",
                Some("space-test-missing-netns-new".to_string()),
                memory_admission(),
            )
            .unwrap_err();

        assert!(matches!(error, AllocateSlotError::FailedPrecondition(_)));
        assert_eq!(record(&pool, 0).state, SlotState::Leased);
    }

    #[test]
    fn allocation_ignores_previous_dirty_slot_for_same_sandbox() {
        let mut config = NetworkPoolConfig::new(2);
        config.target_ready_slots = 0;
        config.retained_ready_slots = 0;
        config.min_ready_slots = 0;
        let pool = test_pool(config);
        lease_pooled_slot(
            &mut pool.db.lock().unwrap(),
            0,
            1,
            "sandbox-a",
            8320,
            now_secs(),
        );
        let released = pool.release("sandbox-a").unwrap().unwrap();
        assert_eq!(released.slot, 0);
        assert_eq!(record(&pool, 0).info.sandbox_id, "sandbox-a");
        assert_eq!(record(&pool, 0).memory_reservation_mib, None);

        let claim = pool
            .claim_ephemeral_slot_for_setup(
                "sandbox-a",
                Some("pod-a".to_string()),
                memory_admission(),
            )
            .unwrap();
        let EphemeralSlotClaimResult::Claimed(claim) = claim else {
            panic!("expected a fresh claim while previous slot resets");
        };

        assert_eq!(claim.info.slot, 1);
        assert_eq!(pool.get("sandbox-a").unwrap().unwrap().slot, 1);
        assert_eq!(record(&pool, 0).state, SlotState::Dirty);
        assert_eq!(record(&pool, 1).state, SlotState::Leasing);
    }

    #[test]
    fn admitted_new_lease_is_not_rejected_by_an_existing_persisted_cap() {
        let mut config = NetworkPoolConfig::new(2);
        config.target_ready_slots = 0;
        config.retained_ready_slots = 0;
        config.min_ready_slots = 0;
        let pool = test_pool(config);

        pool.claim_ephemeral_slot_for_setup("sandbox-a", None, memory_admission())
            .expect("first reservation fits");

        pool.claim_ephemeral_slot_for_setup("sandbox-b", None, memory_admission())
            .expect("measured admission happens before persisting the new cap");

        assert_eq!(record(&pool, 0).memory_reservation_mib, Some(8320));
        assert_eq!(record(&pool, 1).memory_reservation_mib, Some(8320));
    }

    #[test]
    fn release_targets_current_lease_when_previous_slot_is_dirty() {
        let mut config = NetworkPoolConfig::new(2);
        config.target_ready_slots = 0;
        config.retained_ready_slots = 0;
        config.min_ready_slots = 0;
        let pool = test_pool(config);
        {
            let mut conn = pool.db.lock().unwrap();
            lease_pooled_slot(&mut conn, 0, 1, "sandbox-a", 8320, now_secs());
            release_slot(&conn, 0, 1, "sandbox-a");
            lease_ephemeral_slot(&conn, 1, 1, "sandbox-a", None, 8320);
        }

        let released = pool.release("sandbox-a").unwrap().unwrap();

        assert_eq!(released.slot, 1);
        assert_eq!(record(&pool, 0).state, SlotState::Dirty);
        assert_eq!(record(&pool, 1).state, SlotState::Dirty);
        assert_eq!(record(&pool, 0).info.sandbox_id, "sandbox-a");
        assert_eq!(record(&pool, 1).info.sandbox_id, "sandbox-a");
    }

    #[test]
    fn current_lease_prefix_lookup_matches_literally() {
        let mut config = NetworkPoolConfig::new(4);
        config.target_ready_slots = 0;
        config.retained_ready_slots = 0;
        config.min_ready_slots = 0;
        let pool = test_pool(config);
        let conn = pool.db.lock().unwrap();
        let lease = |slot_id: u32, sandbox_id: &str| {
            lease_ephemeral_slot(&conn, slot_id, 1, sandbox_id, None, 8320);
        };
        lease(0, "abcd1234-5678-4abc-8def-000000000001");
        lease(1, "feed0000-5678-4abc-8def-000000000001");
        lease(2, "feed0000-5678-4abc-8def-000000000002");
        lease(3, "ab\\cd_9");
        let slot = |lookup: &str| {
            query_current_lease_by_sandbox(&conn, lookup)
                .unwrap()
                .map(|record| record.info.slot)
        };

        assert_eq!(slot("abcd1234"), Some(0));
        assert_eq!(slot("ABCD1234"), Some(0));
        assert_eq!(slot("abcd_234"), None);
        assert_eq!(slot("abcd%234"), None);
        assert_eq!(slot("abc%"), None);
        assert_eq!(slot("abcd1234-5678-4abc-8def-00000000000_"), None);
        assert_eq!(slot("feed0000"), None);
        assert_eq!(slot("feed0000-5678-4abc-8def-000000000002"), Some(2));
        assert_eq!(slot("ab\\cd_"), Some(3));
        assert_eq!(slot("ab\\c"), Some(3));
        assert_eq!(slot("ab\\"), Some(3));
        assert_eq!(slot("ab\\cd%"), None);
    }

    #[test]
    fn startup_reconcile_does_not_dirty_pidless_lease_before_runtime_reconcile() {
        let mut config = NetworkPoolConfig::new(1);
        config.target_ready_slots = 0;
        config.retained_ready_slots = 0;
        config.min_ready_slots = 0;
        let pool = test_pool(config.clone());
        {
            let mut conn = pool.db.lock().unwrap();
            lease_pooled_slot(&mut conn, 0, 1, "sandbox-a", 8320, now_secs());

            reconcile_startup(&conn, &config).unwrap();
        }

        let lease = record(&pool, 0);
        assert_eq!(lease.state, SlotState::Leased);
        assert_eq!(lease.info.sandbox_id, "sandbox-a");
        assert_eq!(lease.info.pid, None);
    }

    #[test]
    fn runtime_reconcile_keeps_dead_lease_uid_reserved_while_allowing_new_lease() {
        let mut config = NetworkPoolConfig::new(2);
        config.target_ready_slots = 0;
        config.retained_ready_slots = 0;
        config.min_ready_slots = 0;
        let pool = test_pool(config.clone());
        {
            let mut conn = pool.db.lock().unwrap();
            lease_pooled_slot(&mut conn, 0, 1, "sandbox-a", 8320, now_secs());

            reconcile_startup(&conn, &config).unwrap();
            reconcile_runtime_state(&mut conn, &config, &HashMap::new()).unwrap();
        }

        let stale = record(&pool, 0);
        assert_eq!(stale.state, SlotState::Dirty);
        assert_eq!(stale.info.sandbox_id, "sandbox-a");
        assert_eq!(stale.info.sandbox_uid, net::sandbox_uid_for_slot(0));
        assert!(pool.get("sandbox-a").unwrap().is_none());

        let claim = pool
            .claim_ephemeral_slot_for_setup("sandbox-a", None, memory_admission())
            .unwrap();
        let EphemeralSlotClaimResult::Claimed(claim) = claim else {
            panic!("expected a fresh claim while reconciled dead lease is dirty");
        };

        assert_eq!(claim.info.slot, 1);
        assert_eq!(claim.info.sandbox_uid, net::sandbox_uid_for_slot(1));
        assert_eq!(pool.get("sandbox-a").unwrap().unwrap().slot, 1);
    }

    #[test]
    fn runtime_reconcile_dirties_interrupted_leasing_slot() {
        let mut config = NetworkPoolConfig::new(1);
        config.target_ready_slots = 0;
        config.retained_ready_slots = 0;
        config.min_ready_slots = 0;
        let pool = test_pool(config.clone());
        {
            let mut conn = pool.db.lock().unwrap();
            claim_ephemeral_slot(&conn, 0, 1, "sandbox-a", net::sandbox_uid_for_slot(0), 8320);

            reconcile_startup(&conn, &config).unwrap();
            reconcile_runtime_state(&mut conn, &config, &HashMap::new()).unwrap();
        }

        let stale = record(&pool, 0);
        assert_eq!(stale.state, SlotState::Dirty);
        assert_eq!(stale.info.sandbox_id, "sandbox-a");
        assert_eq!(stale.info.sandbox_uid, net::sandbox_uid_for_slot(0));
        assert!(pool.get("sandbox-a").unwrap().is_none());
    }

    #[test]
    fn runtime_reconcile_preserves_pidless_leasing_slot_with_live_vm_evidence() {
        let info = SlotInfo {
            sandbox_id: "sandbox-a".to_string(),
            slot: 0,
            generation: 1,
            sandbox_uid: net::sandbox_uid_for_slot(0),
            pid: None,
            pod_netns: Some("pod-a".to_string()),
        };
        let record = SlotRecord {
            info,
            state: SlotState::Leasing,
            health: SlotHealth::Unknown,
            lease_kind: LeaseKind::Ephemeral,
            last_error: None,
            memory_reservation_mib: Some(8320),
        };

        let updates = runtime_reconcile_updates(vec![record], |_| LeaseLiveness::Live, |_| false);

        assert!(matches!(
            updates.as_slice(),
            [RuntimeReconcileUpdate::PromoteLeasing { slot_id: 0, .. }]
        ));
    }

    #[test]
    fn stale_create_completion_does_not_overwrite_reclaimed_slot() {
        let mut config = NetworkPoolConfig::new(1);
        config.target_ready_slots = 0;
        config.retained_ready_slots = 0;
        config.min_ready_slots = 0;
        let pool = test_pool(config.clone());
        {
            let conn = pool.db.lock().unwrap();
            lease_ephemeral_slot(&conn, 0, 8, "sandbox-new", Some("pod-new"), 4096);
            wrote_one(
                "record_lease_pid",
                slots::record_lease_pid(&conn, 0, 8, "sandbox-new", 4242, now_secs()).unwrap(),
            );
        }

        let stale_generation = 7;
        {
            let conn = pool.db.lock().unwrap();
            assert_eq!(
                persist_created_slot(&conn, &config, 0, stale_generation).unwrap(),
                0
            );
            assert_eq!(
                persist_transient_create_failure(&conn, 0, stale_generation, "transient").unwrap(),
                0
            );
            assert_eq!(
                persist_create_quarantine(&conn, 0, stale_generation, "quarantine").unwrap(),
                0
            );
        }

        let current = record(&pool, 0);
        assert_eq!(current.info.generation, 8);
        assert_eq!(current.state, SlotState::Leased);
        assert_eq!(current.health, SlotHealth::Healthy);
        assert_eq!(current.info.sandbox_id, "sandbox-new");
        assert_eq!(current.info.sandbox_uid, net::sandbox_uid_for_slot(0));
        assert_eq!(current.info.pid, Some(4242));
        assert_eq!(current.info.pod_netns.as_deref(), Some("pod-new"));
        assert_eq!(current.lease_kind, LeaseKind::Ephemeral);
        assert_eq!(current.memory_reservation_mib, Some(4096));
        assert_eq!(current.last_error, None);
    }

    #[test]
    fn runtime_reconcile_promotes_live_leasing_slot_with_persisted_pid() {
        let info = SlotInfo {
            sandbox_id: "sandbox-a".to_string(),
            slot: 0,
            generation: 1,
            sandbox_uid: net::sandbox_uid_for_slot(0),
            pid: Some(1234),
            pod_netns: Some("pod-a".to_string()),
        };
        let record = SlotRecord {
            info,
            state: SlotState::Leasing,
            health: SlotHealth::Unknown,
            lease_kind: LeaseKind::Ephemeral,
            last_error: None,
            memory_reservation_mib: Some(8320),
        };

        let updates = runtime_reconcile_updates(vec![record], |_| LeaseLiveness::Live, |_| false);

        assert!(matches!(
            updates.as_slice(),
            [RuntimeReconcileUpdate::PromoteLeasing { slot_id: 0, .. }]
        ));
    }

    #[test]
    fn startup_reconcile_normalizes_interrupted_create_for_worker_recovery() {
        let mut config = NetworkPoolConfig::new(1);
        config.target_ready_slots = 1;
        config.retained_ready_slots = 1;
        config.min_ready_slots = 0;
        let pool = test_pool(config.clone());
        {
            let conn = pool.db.lock().unwrap();
            // A create the previous process claimed and never finished.
            wrote_one(
                "claim_missing_for_create",
                slots::worker::claim_missing_for_create(&conn, 0, 0, "unknown", now_secs())
                    .unwrap(),
            );

            reconcile_startup(&conn, &config).unwrap();
            let candidates = query_startup_recoverable_idle_records(&conn, &config).unwrap();
            assert_eq!(candidates.len(), 1);
            assert_eq!(candidates[0].state, SlotState::Missing);
        }

        let recovered = record(&pool, 0);
        assert_eq!(recovered.state, SlotState::Missing);
        assert_eq!(recovered.health, SlotHealth::Degraded);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn worker_recovery_uses_fresh_validation_error_for_kubernetes_slot() {
        let mut config = NetworkPoolConfig::new(1);
        config.target_ready_slots = 1;
        config.retained_ready_slots = 1;
        config.min_ready_slots = 0;
        config.pod_netns_path = Some("space-test-missing-pod-netns".to_string());
        let pool = test_pool(config.clone());
        let candidates = {
            let conn = pool.db.lock().unwrap();
            // A create claimed on the pod namespace after an ephemeral setup
            // at generation 4 failed, keeping that failure's error.
            claim_ephemeral_slot(&conn, 0, 4, "sandbox-a", net::sandbox_uid_for_slot(0), 8320);
            wrote_one(
                "fail_ephemeral_setup",
                slots::fail_ephemeral_setup(
                    &conn,
                    &slots::EphemeralSetupFailure {
                        slot_id: 0,
                        generation: 4,
                        sandbox_id: "sandbox-a",
                        state: SlotState::Missing,
                        health: SlotHealth::Unknown,
                        error: "root cause from interrupted create",
                        now: now_secs(),
                    },
                )
                .unwrap(),
            );
            wrote_one(
                "claim_missing_for_create",
                slots::worker::claim_missing_for_create(&conn, 0, 4, "unknown", now_secs())
                    .unwrap(),
            );
            wrote_one(
                "hand_off_namespace",
                slots::hand_off_namespace(
                    &conn,
                    0,
                    4,
                    SlotState::Creating,
                    None,
                    Some("space-test-missing-pod-netns"),
                    now_secs(),
                )
                .unwrap(),
            );

            reconcile_startup(&conn, &config).unwrap();
            query_startup_recoverable_idle_records(&conn, &config).unwrap()
        };
        assert_eq!(candidates.len(), 1);

        let RecoverableValidationResult::Update(update) =
            validate_recoverable_idle_record_with(&config, candidates[0].clone(), |slot_id, _| {
                Err(SlotValidationError::Missing(format!(
                    "missing namespace {}",
                    NetId::from_slot(slot_id).ns()
                )))
            })
            .await
        else {
            panic!("missing slot namespace should produce a degraded update");
        };

        {
            let mut conn = pool.db.lock().unwrap();
            apply_ready_validation_updates(&mut conn, &config, &[update]).unwrap();
        }

        let recovered = record(&pool, 0);
        assert_eq!(recovered.state, SlotState::Missing);
        assert_eq!(recovered.health, SlotHealth::Degraded);
        assert_ne!(
            recovered.last_error.as_deref(),
            Some("root cause from interrupted create")
        );
        assert!(
            recovered
                .last_error
                .as_deref()
                .unwrap()
                .starts_with("missing namespace sns-")
        );
    }

    #[test]
    fn startup_recovery_unwedges_interrupted_idle_slot_without_warm_pool() {
        let mut config = NetworkPoolConfig::new(1);
        config.target_ready_slots = 0;
        config.retained_ready_slots = 0;
        config.min_ready_slots = 0;
        let pool = test_pool(config.clone());
        {
            let conn = pool.db.lock().unwrap();
            // A failed create left its error; the retry's create was claimed
            // and never finished.
            wrote_one(
                "claim_missing_for_create",
                slots::worker::claim_missing_for_create(&conn, 0, 0, "unknown", now_secs())
                    .unwrap(),
            );
            wrote_one(
                "degrade_failed_create",
                slots::worker::degrade_failed_create(
                    &conn,
                    0,
                    0,
                    "original interrupted create error",
                    now_secs(),
                )
                .unwrap(),
            );
            wrote_one(
                "claim_missing_for_create",
                slots::worker::claim_missing_for_create(&conn, 0, 0, "degraded", now_secs())
                    .unwrap(),
            );

            reconcile_startup(&conn, &config).unwrap();
        }

        let recovered = record(&pool, 0);
        assert_eq!(recovered.state, SlotState::Missing);
        assert_eq!(recovered.health, SlotHealth::Degraded);
        assert_eq!(
            recovered.last_error.as_deref(),
            Some("original interrupted create error")
        );

        let claim = pool
            .claim_ephemeral_slot_for_setup("sandbox-a", None, memory_admission())
            .unwrap();
        assert!(matches!(claim, EphemeralSlotClaimResult::Claimed(_)));
    }

    #[tokio::test]
    async fn startup_reconcile_preserves_interrupted_destroy_cleanup_obligation() {
        for schema_version in [0, NETWORK_POOL_SCHEMA_VERSION] {
            let mut config = NetworkPoolConfig::new(1);
            config.target_ready_slots = 0;
            config.retained_ready_slots = 0;
            config.min_ready_slots = 0;
            let pool = test_pool(config.clone());
            create_ready_slot(&pool.db.lock().unwrap(), 0, Some("old-pod"));
            assert_eq!(claim_ready_for_destroy(&pool).unwrap(), Some(0));
            {
                let conn = pool.db.lock().unwrap();
                // The pool's one slot, as a binary on `schema_version` stamps it.
                slots::stamp_schema_version(&conn, schema_version, now_secs()).unwrap();
                reconcile_startup(&conn, &config).unwrap();
                let candidates = query_startup_recoverable_idle_records(&conn, &config).unwrap();
                assert!(candidates.is_empty());
            }

            let recovered = record(&pool, 0);
            assert_eq!(recovered.state, SlotState::Destroying);
            assert_eq!(recover_abandoned_work(&pool, u32::MAX).unwrap().1, vec![0]);
            super::super::worker::destroy_slot_with(pool.clone(), 0, |_, _, namespace| {
                assert_eq!(namespace, Some("old-pod"));
                Err(net::NetworkTeardownError::Remaining {
                    resource: "sveth".into(),
                })
            })
            .await;
            let pending = record(&pool, 0);
            assert_eq!(pending.state, SlotState::Destroying);
            assert_eq!(pending.info.pod_netns.as_deref(), Some("old-pod"));
            assert!(pending.last_error.unwrap().contains("sveth"));
            assert!(pool.maintenance_failed.load(Ordering::Relaxed));
            {
                let conn = pool.db.lock().unwrap();
                reconcile_startup(&conn, &config).unwrap();
            }
            assert_eq!(recover_abandoned_work(&pool, u32::MAX).unwrap().1, vec![0]);
            super::super::worker::destroy_slot_with(pool.clone(), 0, |_, _, namespace| {
                assert_eq!(namespace, Some("old-pod"));
                Ok(())
            })
            .await;
            assert_eq!(record(&pool, 0).state, SlotState::Missing);
            assert!(record(&pool, 0).info.pod_netns.is_none());
            assert!(claim_ready_for_destroy(&pool).unwrap().is_none());
            assert!(
                recover_abandoned_work(&pool, u32::MAX)
                    .unwrap()
                    .1
                    .is_empty()
            );
        }
    }

    #[tokio::test]
    async fn retirement_progresses_while_drained_without_rebuilding_capacity() {
        for (state, health) in [
            ("ready", "healthy"),
            ("ready", "unknown"),
            ("missing", "degraded"),
            ("creating", "unknown"),
        ] {
            let pool = test_pool(NetworkPoolConfig::new(2));
            {
                let conn = pool.db.lock().unwrap();
                if state == "creating" {
                    wrote_one(
                        "claim_missing_for_create",
                        slots::worker::claim_missing_for_create(&conn, 0, 0, "unknown", now_secs())
                            .unwrap(),
                    );
                    wrote_one(
                        "hand_off_namespace",
                        slots::hand_off_namespace(
                            &conn,
                            0,
                            0,
                            SlotState::Creating,
                            None,
                            Some("old-pod"),
                            now_secs(),
                        )
                        .unwrap(),
                    );
                } else {
                    create_ready_slot(&conn, 0, Some("old-pod"));
                    match health {
                        "unknown" => {
                            slots::mark_ready_slots_unvalidated(&conn, now_secs()).unwrap()
                        }
                        "degraded" => slots::degrade_slot_for_rebuild(
                            &conn,
                            0,
                            2,
                            "slot needs rebuild",
                            now_secs(),
                        )
                        .unwrap(),
                        _ => {}
                    }
                }
            }
            pool.set_draining(true).unwrap();
            pool.update_config(NetworkPoolConfigUpdate {
                target_ready_slots: Some(0),
                retained_ready_slots: Some(0),
                min_ready_slots: Some(0),
                ..Default::default()
            })
            .unwrap();
            super::super::scheduler::reconcile_pool_with(
                pool.clone(),
                u32::MAX,
                |_, _, namespace| {
                    assert_eq!(namespace, Some("old-pod"));
                    Ok(())
                },
            )
            .await;
            let retired = record(&pool, 0);
            assert_eq!(retired.state, SlotState::Missing);
            assert_eq!(retired.health, SlotHealth::Unknown);
            assert!(retired.info.pod_netns.is_none());
            assert!(pool.is_draining().unwrap());
            assert!(matches!(
                pool.claim_allocation(&SandboxId::new().to_string(), None, memory_admission())
                    .unwrap_err(),
                AllocateSlotError::ResourceExhausted(_)
            ));
        }
    }

    #[test]
    fn recurring_adoption_does_not_revalidate_rebuild_candidates() {
        let mut config = NetworkPoolConfig::new(3);
        config.target_ready_slots = 1;
        config.retained_ready_slots = 1;
        config.min_ready_slots = 0;
        let pool = test_pool(config.clone());
        {
            let conn = pool.db.lock().unwrap();
            create_ready_slot(&conn, 0, None);
            slots::mark_ready_slots_unvalidated(&conn, now_secs()).unwrap();
            wrote_one(
                "claim_missing_for_create",
                slots::worker::claim_missing_for_create(&conn, 1, 0, "unknown", now_secs())
                    .unwrap(),
            );
            slots::degrade_slot_for_rebuild(&conn, 2, 3, "slot needs rebuild", now_secs()).unwrap();

            let recurring = query_adoptable_ready_records(&conn, &config).unwrap();
            assert_eq!(recurring.len(), 1);
            assert_eq!(recurring[0].info.slot, 0);

            let startup = query_startup_recoverable_idle_records(&conn, &config).unwrap();
            assert_eq!(startup.len(), 2);
        }
    }

    #[test]
    fn startup_adoption_write_is_generation_fenced() {
        let mut config = NetworkPoolConfig::new(1);
        config.target_ready_slots = 1;
        config.retained_ready_slots = 1;
        config.min_ready_slots = 0;
        let pool = test_pool(config.clone());
        {
            let mut conn = pool.db.lock().unwrap();
            // An unowned create at generation 9, after an ephemeral setup at
            // that generation failed, so a validation for generation 8 is stale.
            claim_ephemeral_slot(&conn, 0, 9, "sandbox-a", net::sandbox_uid_for_slot(0), 8320);
            wrote_one(
                "fail_ephemeral_setup",
                slots::fail_ephemeral_setup(
                    &conn,
                    &slots::EphemeralSetupFailure {
                        slot_id: 0,
                        generation: 9,
                        sandbox_id: "sandbox-a",
                        state: SlotState::Missing,
                        health: SlotHealth::Unknown,
                        error: "ephemeral setup failed",
                        now: now_secs(),
                    },
                )
                .unwrap(),
            );
            wrote_one(
                "claim_missing_for_create",
                slots::worker::claim_missing_for_create(&conn, 0, 9, "unknown", now_secs())
                    .unwrap(),
            );

            apply_ready_validation_updates(
                &mut conn,
                &config,
                &[ReadyValidationUpdate::Healthy {
                    slot_id: 0,
                    generation: 8,
                    previous_state: SlotState::Creating,
                }],
            )
            .unwrap();
        }

        let unchanged = record(&pool, 0);
        assert_eq!(unchanged.state, SlotState::Creating);
        assert_eq!(unchanged.health, SlotHealth::Unknown);
    }

    #[test]
    fn live_lease_health_validation_updates_are_generation_fenced() {
        let mut config = NetworkPoolConfig::new(1);
        config.target_ready_slots = 0;
        config.retained_ready_slots = 0;
        config.min_ready_slots = 0;
        let pool = test_pool(config);
        {
            let conn = pool.db.lock().unwrap();
            // A leased lease whose health startup has not validated yet.
            claim_ephemeral_slot(&conn, 0, 7, "sandbox-a", net::sandbox_uid_for_slot(0), 8320);
            wrote_one(
                "promote_live_startup_leasing",
                slots::worker::promote_live_startup_leasing(
                    &conn,
                    0,
                    7,
                    "sandbox-a",
                    None,
                    now_secs(),
                )
                .unwrap(),
            );

            apply_live_lease_validation_updates(
                &conn,
                &[LeaseHealthValidationUpdate {
                    slot_id: 0,
                    generation: 7,
                    sandbox_id: "sandbox-a".to_string(),
                    health: SlotHealth::Degraded,
                    last_error: Some("missing route for 10.12.128.1".to_string()),
                }],
            )
            .unwrap();

            apply_live_lease_validation_updates(
                &conn,
                &[LeaseHealthValidationUpdate {
                    slot_id: 0,
                    generation: 6,
                    sandbox_id: "sandbox-a".to_string(),
                    health: SlotHealth::Healthy,
                    last_error: None,
                }],
            )
            .unwrap();
        }

        let record = record(&pool, 0);
        assert_eq!(record.state, SlotState::Leased);
        assert_eq!(record.health, SlotHealth::Degraded);
        assert_eq!(
            record.last_error.as_deref(),
            Some("missing route for 10.12.128.1")
        );
    }

    #[test]
    fn cleanup_reset_attempts_are_persisted_in_slot_row() {
        let mut config = NetworkPoolConfig::new(1);
        config.target_ready_slots = 0;
        config.retained_ready_slots = 0;
        config.min_ready_slots = 0;
        let pool = test_pool(config);
        let reset_key = {
            let conn = pool.db.lock().unwrap();
            claim_ephemeral_slot(&conn, 0, 5, "sandbox-a", net::sandbox_uid_for_slot(0), 8320);
            release_slot(&conn, 0, 5, "sandbox-a");
            wrote_one(
                "begin_reset",
                slots::reset::begin_reset(&conn, 0, 5, now_secs()).unwrap(),
            );
            ResetKey::from_record(&query_record_by_slot(&conn, 0).unwrap().unwrap())
        };

        {
            let conn = pool.db.lock().unwrap();
            assert_eq!(record_cleanup_reset_failure(&conn, &reset_key).unwrap(), 1);
            assert_eq!(record_cleanup_reset_failure(&conn, &reset_key).unwrap(), 2);
        }

        // No read verb returns the counter; only the write above returns it.
        let conn = pool.db.lock().unwrap();
        assert_eq!(
            conn.raw()
                .query_row(
                    "SELECT cleanup_reset_attempts FROM network_slots WHERE slot_id = 0",
                    [],
                    |row| row.get::<_, u32>(0),
                )
                .unwrap(),
            2
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn fill_failure_waits_for_launched_setup_and_repair_work_before_retry() {
        let _guard = worker_hook_guard().await;
        set_test_host_ready_for_pool_fill(true);
        assert_fill_failure_waits_for_launched_work(false).await;
        assert_fill_failure_waits_for_launched_work(true).await;
        set_test_host_ready_for_pool_fill(false);
        set_test_create_slot_outcomes(Vec::new());
    }

    async fn assert_fill_failure_waits_for_launched_work(repair: bool) {
        let completed = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        set_test_create_slot_outcomes(vec![
            TestCreateSlotOutcome {
                delay: Duration::from_millis(1),
                success: false,
                completed: std::sync::Arc::clone(&completed),
            },
            TestCreateSlotOutcome {
                delay: Duration::from_millis(20),
                success: true,
                completed: std::sync::Arc::clone(&completed),
            },
        ]);

        let mut config = NetworkPoolConfig::new(2);
        config.target_ready_slots = 2;
        config.retained_ready_slots = 2;
        config.min_ready_slots = 0;
        let pool = test_pool(config);
        if repair {
            let conn = pool.db.lock().unwrap();
            for slot_id in [0, 1] {
                slots::degrade_slot_for_rebuild(
                    &conn,
                    slot_id,
                    2,
                    "slot needs rebuild",
                    now_secs(),
                )
                .unwrap();
            }
        }

        fill_ready_slots(pool).await;
        assert_eq!(completed.load(std::sync::atomic::Ordering::SeqCst), 2);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn startup_recovery_db_failure_keeps_recovery_pending() {
        let _guard = worker_hook_guard().await;
        set_test_host_ready_for_pool_fill(true);
        let mut config = NetworkPoolConfig::new(1);
        config.target_ready_slots = 0;
        config.retained_ready_slots = 0;
        config.min_ready_slots = 0;
        let pool = test_pool(config);
        pool.startup_recovery_pending
            .store(true, std::sync::atomic::Ordering::SeqCst);
        {
            let conn = pool.db.lock().unwrap();
            conn.raw().execute("DROP TABLE network_slots", []).unwrap();
        }

        fill_ready_slots(pool.clone()).await;
        set_test_host_ready_for_pool_fill(false);

        assert!(
            pool.startup_recovery_pending
                .load(std::sync::atomic::Ordering::SeqCst)
        );
    }

    #[test]
    fn cleanup_reset_db_failure_counter_reaches_quarantine_cap() {
        let mut config = NetworkPoolConfig::new(1);
        config.target_ready_slots = 0;
        config.retained_ready_slots = 0;
        config.min_ready_slots = 0;
        let pool = test_pool(config);
        let reset_key = ResetKey {
            slot_id: 0,
            generation: 1,
            sandbox_id: Some("sandbox-a".to_string()),
        };

        for attempt in 1..=MAX_SLOT_CLEANUP_RESET_RETRIES {
            assert_eq!(record_cleanup_reset_db_failure(&pool, &reset_key), attempt);
        }

        clear_cleanup_reset_db_failure(&pool, &reset_key);
        assert_eq!(record_cleanup_reset_db_failure(&pool, &reset_key), 1);
    }

    #[test]
    fn transient_validation_cap_degrades_idle_slot() {
        let mut config = NetworkPoolConfig::new(1);
        config.target_ready_slots = 0;
        config.retained_ready_slots = 0;
        config.min_ready_slots = 0;
        let pool = test_pool(config.clone());
        let key = ValidationRetryKey {
            domain: ValidationRetryDomain::StartupIdle,
            slot_id: 0,
            generation: 0,
            sandbox_id: None,
        };

        for attempt in 1..MAX_SLOT_TRANSIENT_VALIDATION_RETRIES {
            assert!(matches!(
                transient_validation_decision(&pool, &key, "netlink timeout".to_string()),
                TransientValidationDecision::Retry { attempts } if attempts == attempt
            ));
        }
        let (attempts, error) =
            match transient_validation_decision(&pool, &key, "netlink timeout".to_string()) {
                TransientValidationDecision::Exhausted { attempts, error } => (attempts, error),
                TransientValidationDecision::Retry { .. } => {
                    panic!("transient validation should exhaust at retry cap")
                }
            };
        {
            let mut conn = pool.db.lock().unwrap();
            apply_ready_validation_updates(
                &mut conn,
                &config,
                &[ReadyValidationUpdate::Degraded {
                    slot_id: 0,
                    generation: 0,
                    previous_state: SlotState::Missing,
                    error: format!(
                        "transient validation failed after {attempts} attempts: {error}"
                    ),
                }],
            )
            .unwrap();
        }

        let degraded = record(&pool, 0);
        assert_eq!(degraded.state, SlotState::Missing);
        assert_eq!(degraded.health, SlotHealth::Degraded);
        assert!(degraded.last_error.unwrap().contains("netlink timeout"));
        assert!(!pool.validation_transient_failures.contains_key(&key));
    }

    #[test]
    fn validation_transient_failure_sweep_drops_stale_generations() {
        let mut config = NetworkPoolConfig::new(1);
        config.target_ready_slots = 0;
        config.retained_ready_slots = 0;
        config.min_ready_slots = 0;
        let pool = test_pool(config);
        let stale_key = ValidationRetryKey {
            domain: ValidationRetryDomain::StartupIdle,
            slot_id: 0,
            generation: 1,
            sandbox_id: None,
        };
        let current_key = ValidationRetryKey {
            domain: ValidationRetryDomain::StartupIdle,
            slot_id: 0,
            generation: 2,
            sandbox_id: None,
        };
        let other_domain_key = ValidationRetryKey {
            domain: ValidationRetryDomain::LiveLease,
            slot_id: 0,
            generation: 1,
            sandbox_id: Some("sandbox-a".to_string()),
        };

        assert_eq!(record_validation_transient_failure(&pool, &stale_key), 1);
        assert_eq!(record_validation_transient_failure(&pool, &current_key), 1);
        assert_eq!(
            record_validation_transient_failure(&pool, &other_domain_key),
            1
        );
        retain_validation_transient_failures(
            &pool,
            ValidationRetryDomain::StartupIdle,
            &HashSet::from([current_key.clone()]),
        );

        assert!(!pool.validation_transient_failures.contains_key(&stale_key));
        assert!(
            pool.validation_transient_failures
                .contains_key(&current_key)
        );
        assert!(
            pool.validation_transient_failures
                .contains_key(&other_domain_key)
        );
    }

    #[test]
    fn ephemeral_transient_setup_failure_retries_across_claim_generations() {
        let mut config = NetworkPoolConfig::new(1);
        config.target_ready_slots = 0;
        config.retained_ready_slots = 0;
        config.min_ready_slots = 0;
        let pool = test_pool(config);
        let key = SetupRetryKey::ephemeral(0);
        let error = EphemeralSetupError::Setup(net::NetworkSetupError::HostVeth {
            source: net::NetworkOpError::transient("netlink operation timed out"),
        });

        for attempt in 1..MAX_SLOT_TRANSIENT_SETUP_RETRIES {
            let claim = pool
                .claim_ephemeral_slot_for_setup("sandbox-a", None, memory_admission())
                .unwrap();
            let EphemeralSlotClaimResult::Claimed(claim) = claim else {
                panic!("expected dynamic claim");
            };
            assert_eq!(claim.info.generation, attempt as u64);

            pool.persist_ephemeral_setup_failure(&claim, key, &error)
                .unwrap();

            let retryable = record(&pool, 0);
            assert_eq!(retryable.state, SlotState::Missing);
            assert_eq!(retryable.health, SlotHealth::Degraded);
            assert_eq!(*pool.transient_setup_failures.get(&key).unwrap(), attempt);
        }

        let claim = pool
            .claim_ephemeral_slot_for_setup("sandbox-a", None, memory_admission())
            .unwrap();
        let EphemeralSlotClaimResult::Claimed(claim) = claim else {
            panic!("expected dynamic claim");
        };
        pool.persist_ephemeral_setup_failure(&claim, key, &error)
            .unwrap();

        let quarantined = record(&pool, 0);
        assert_eq!(quarantined.state, SlotState::Quarantined);
        assert_eq!(quarantined.health, SlotHealth::Invalid);
        assert!(
            quarantined
                .last_error
                .unwrap()
                .contains("exhausted transient retries")
        );
        assert!(!pool.transient_setup_failures.contains_key(&key));
    }

    #[test]
    fn claim_missing_for_create_sweeps_stale_setup_failure_keys() {
        let mut config = NetworkPoolConfig::new(2);
        config.target_ready_slots = 0;
        config.retained_ready_slots = 0;
        config.min_ready_slots = 0;
        let pool = test_pool(config);
        let stale_generation = SetupRetryKey::pooled(0, 1);
        let current_generation = SetupRetryKey::pooled(0, 2);
        let stale_ephemeral = SetupRetryKey::ephemeral(0);
        let other_slot = SetupRetryKey::pooled(1, 1);

        assert_eq!(
            record_transient_setup_failure_for_key(&pool, stale_generation),
            1
        );
        assert_eq!(
            record_transient_setup_failure_for_key(&pool, current_generation),
            1
        );
        assert_eq!(
            record_transient_setup_failure_for_key(&pool, stale_ephemeral),
            1
        );
        assert_eq!(record_transient_setup_failure_for_key(&pool, other_slot), 1);
        {
            // A failed ephemeral setup leaves the slot missing at its claim's
            // generation.
            let conn = pool.db.lock().unwrap();
            claim_ephemeral_slot(&conn, 0, 2, "sandbox-a", net::sandbox_uid_for_slot(0), 8320);
            wrote_one(
                "fail_ephemeral_setup",
                slots::fail_ephemeral_setup(
                    &conn,
                    &slots::EphemeralSetupFailure {
                        slot_id: 0,
                        generation: 2,
                        sandbox_id: "sandbox-a",
                        state: SlotState::Missing,
                        health: SlotHealth::Unknown,
                        error: "ephemeral setup failed",
                        now: now_secs(),
                    },
                )
                .unwrap(),
            );
        }

        pool.update_config(NetworkPoolConfigUpdate {
            target_ready_slots: Some(1),
            retained_ready_slots: Some(1),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(claim_missing_for_create(&pool, false), Some((0, 2)));

        assert!(
            !pool
                .transient_setup_failures
                .contains_key(&stale_generation)
        );
        assert!(
            pool.transient_setup_failures
                .contains_key(&current_generation)
        );
        assert!(!pool.transient_setup_failures.contains_key(&stale_ephemeral));
        assert!(pool.transient_setup_failures.contains_key(&other_slot));
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "current_thread")]
    async fn reset_retry_accounting_db_failure_schedules_retry_without_quarantine() {
        let sandbox_id = "sandbox-retry-accounting-db-failure";
        let temp_root = std::env::temp_dir().join(format!(
            "space-slot-pool-retry-accounting-db-failure-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let sandbox_cache = temp_root.join(sandbox_id);
        std::fs::create_dir_all(&sandbox_cache).unwrap();
        let retained_file = sandbox_cache.join("owned-by-old-uid");
        std::fs::write(&retained_file, b"stale cache").unwrap();
        let lease_uid = std::fs::symlink_metadata(&retained_file).unwrap().uid();

        let mut config = NetworkPoolConfig::new(1);
        config.target_ready_slots = 0;
        config.retained_ready_slots = 0;
        config.min_ready_slots = 0;
        config.sandbox_cache_dir = temp_root.clone();
        let pool = test_pool(config);
        {
            let conn = pool.db.lock().unwrap();
            claim_ephemeral_slot(&conn, 0, 1, sandbox_id, lease_uid, 8320);
            release_slot(&conn, 0, 1, sandbox_id);
            conn.raw()
                .execute(
                    "ALTER TABLE network_slots DROP COLUMN cleanup_reset_attempts",
                    [],
                )
                .unwrap();
        }

        let (teardown, teardowns) = refusing_teardown!();
        reset_slot_with(std::sync::Arc::clone(&pool), 0, teardown).await;
        assert_eq!(teardowns.load(Ordering::SeqCst), 0);

        let stale = record(&pool, 0);
        assert_eq!(stale.state, SlotState::Resetting);
        assert_eq!(stale.health, SlotHealth::Unknown);
        assert!(
            reset_candidates(&pool, 0)
                .unwrap()
                .entries
                .contains(&(0, 1))
        );

        let _ = std::fs::remove_dir_all(temp_root);
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "current_thread")]
    async fn reset_slot_keeps_dirty_when_retained_cache_is_still_owned_by_lease_uid() {
        let sandbox_id = "sandbox-retained-cache";
        let temp_root = std::env::temp_dir().join(format!(
            "space-slot-pool-cache-gate-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let sandbox_cache = temp_root.join(sandbox_id);
        std::fs::create_dir_all(&sandbox_cache).unwrap();
        let retained_file = sandbox_cache.join("owned-by-old-uid");
        std::fs::write(&retained_file, b"stale cache").unwrap();
        let lease_uid = std::fs::symlink_metadata(&retained_file).unwrap().uid();

        let mut config = NetworkPoolConfig::new(1);
        config.target_ready_slots = 0;
        config.retained_ready_slots = 0;
        config.min_ready_slots = 0;
        config.sandbox_cache_dir = temp_root.clone();
        let pool = test_pool(config);
        {
            let conn = pool.db.lock().unwrap();
            claim_ephemeral_slot(&conn, 0, 1, sandbox_id, lease_uid, 8320);
            release_slot(&conn, 0, 1, sandbox_id);
        }

        let (teardown, teardowns) = refusing_teardown!();
        reset_slot_with(std::sync::Arc::clone(&pool), 0, teardown).await;
        assert_eq!(teardowns.load(Ordering::SeqCst), 0);

        let stale = record(&pool, 0);
        assert_eq!(stale.state, SlotState::Dirty);
        assert_eq!(stale.health, SlotHealth::Degraded);
        assert_eq!(stale.info.sandbox_id, sandbox_id);
        assert_eq!(stale.info.sandbox_uid, lease_uid);
        let error = stale
            .last_error
            .as_deref()
            .expect("expected retained-cache cleanup error");
        assert!(error.contains("cleanup required before resetting slot 0 generation 1"));
        assert!(error.contains(sandbox_id));
        assert!(error.contains(&format!("sandbox uid {lease_uid}")));
        assert!(error.contains(&sandbox_cache.display().to_string()));

        let _ = std::fs::remove_dir_all(temp_root);
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "current_thread")]
    async fn reset_slot_quarantines_after_cleanup_retry_exhaustion() {
        let sandbox_id = "sandbox-retained-cache-exhaustion";
        let temp_root = std::env::temp_dir().join(format!(
            "space-slot-pool-cache-exhaustion-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let sandbox_cache = temp_root.join(sandbox_id);
        std::fs::create_dir_all(&sandbox_cache).unwrap();
        let retained_file = sandbox_cache.join("owned-by-old-uid");
        std::fs::write(&retained_file, b"stale cache").unwrap();
        let lease_uid = std::fs::symlink_metadata(&retained_file).unwrap().uid();

        let mut config = NetworkPoolConfig::new(1);
        config.target_ready_slots = 0;
        config.retained_ready_slots = 0;
        config.min_ready_slots = 0;
        config.sandbox_cache_dir = temp_root.clone();
        let pool = test_pool(config);
        {
            let conn = pool.db.lock().unwrap();
            claim_ephemeral_slot(&conn, 0, 1, sandbox_id, lease_uid, 8320);
            release_slot(&conn, 0, 1, sandbox_id);
        }

        let (teardown, teardowns) = refusing_teardown!();
        for _ in 1..MAX_SLOT_CLEANUP_RESET_RETRIES {
            reset_slot_with(std::sync::Arc::clone(&pool), 0, teardown).await;
            assert_eq!(teardowns.load(Ordering::SeqCst), 0);
            let stale = record(&pool, 0);
            assert_eq!(stale.state, SlotState::Dirty);
            assert_eq!(stale.health, SlotHealth::Degraded);
        }

        reset_slot_with(std::sync::Arc::clone(&pool), 0, teardown).await;
        assert_eq!(teardowns.load(Ordering::SeqCst), 0);

        let quarantined = record(&pool, 0);
        let expected_error = format!(
            "network slot reset exhausted cleanup retries after {MAX_SLOT_CLEANUP_RESET_RETRIES} attempts: cleanup required before resetting slot 0 generation 1 for sandbox {sandbox_id}: retained cache artifact is still owned by sandbox uid {lease_uid}: {}",
            sandbox_cache.display()
        );
        assert_eq!(quarantined.state, SlotState::Quarantined);
        assert_eq!(quarantined.health, SlotHealth::Invalid);
        assert_eq!(quarantined.info.sandbox_id, sandbox_id);
        assert_eq!(quarantined.info.sandbox_uid, lease_uid);
        assert_eq!(quarantined.info.pid, None);
        assert_eq!(
            quarantined.last_error.as_deref(),
            Some(expected_error.as_str())
        );

        let _ = std::fs::remove_dir_all(temp_root);
    }

    /// Cleanup releases the slot while it still holds the sandbox's mutation
    /// claim, so the first reset attempt defers. That deferral is not a reset
    /// failure: the reset runs once the claim drops, not after the backoff,
    /// and not when the scan cursor next reaches the slot.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn released_slot_resets_once_the_cleanup_claim_drops() {
        // Ten scan pages of dirty rows, so most scans miss slot 0.
        const BACKLOG: u32 = 10 * 2 * RESET_CONCURRENCY as u32;
        let cache_root = tempfile::tempdir().unwrap();
        let mut config = NetworkPoolConfig::new(BACKLOG + 1);
        config.target_ready_slots = 0;
        config.retained_ready_slots = 0;
        config.min_ready_slots = 0;
        config.sandbox_cache_dir = cache_root.path().to_path_buf();
        let mut pool = test_pool(config);
        let (sender, wake) = mpsc::channel(1);
        std::sync::Arc::get_mut(&mut pool).unwrap().job_tx = sender;
        let sandbox_id = SandboxId::new().to_string();
        lease_ephemeral_slot(&pool.db.lock().unwrap(), 0, 1, &sandbox_id, None, 8320);
        // Long-running owners hold the backlog of released leases, so scans
        // page past it.
        {
            let conn = pool.db.lock().unwrap();
            for slot in 1..=BACKLOG {
                let released = format!("released-{slot}");
                lease_ephemeral_slot(&conn, slot, 1, &released, None, 8320);
                release_slot(&conn, slot, 1, &released);
            }
        }
        pool.active_resets.lock().unwrap().extend(1..=BACKLOG);
        // With no ready-slot target and an ephemeral lease, the reset and
        // maintenance reach host networking only through this teardown.
        spawn_worker_with(pool.clone(), wake, |_, _, _| Ok(()));

        let cleanup = pool.try_claim_sandbox_mutation(&sandbox_id).unwrap();
        pool.release(&sandbox_id).unwrap();
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(record(&pool, 0).state, SlotState::Dirty);

        drop(cleanup);
        let released = tokio::time::Instant::now();
        while record(&pool, 0).state != SlotState::Missing {
            assert!(
                released.elapsed() < 2 * POOL_FILL_RETRY_DELAY,
                "the reset never ran"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            released.elapsed() < Duration::from_secs(1),
            "the reset waited {:?} after the claim dropped",
            released.elapsed()
        );
        pool.shutdown_token.cancel();
        pool.task_tracker.close();
        tokio::time::timeout(Duration::from_secs(1), pool.task_tracker.wait())
            .await
            .unwrap();
    }

    #[test]
    fn set_pid_fails_without_active_lease() {
        let mut config = NetworkPoolConfig::new(1);
        config.target_ready_slots = 0;
        config.retained_ready_slots = 0;
        config.min_ready_slots = 0;
        let pool = test_pool(config);

        assert!(pool.set_pid("missing-sandbox", 1).is_err());
    }
}

/// A malformed packaged policy fails identically for every namespace on the
/// node, so it must fence the slot and retry rather than quarantine it: a
/// rebuild cannot repair a bad file, and quarantining takes the pool to zero.
#[test]
fn malformed_packaged_policy_fences_the_slot_instead_of_quarantining_it() {
    let parse = serde_json::from_str::<Vec<serde_json::Value>>("[{\"add\":]")
        .expect_err("a trailing comma must not parse");
    let error = super::reset::SlotValidationError::PackagedPolicy(
        crate::firewall::PackagedPolicyError(parse),
    );

    assert!(
        error.is_transient(),
        "a host-level policy fault must be retried, not quarantined: {error}"
    );
}
