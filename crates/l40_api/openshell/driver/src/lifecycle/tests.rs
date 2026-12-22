use pplx_space_net_common::NetworkPolicyV1;
use pplx_space_public_api::PublicSandboxMetadata;

use super::*;
use crate::test_support::{FakeSpace, binding};

fn id(sandbox_id: &str) -> OpenShellSandboxId {
    OpenShellSandboxId::parse(sandbox_id).unwrap()
}

/// A driver process talking to `space`; a second one stands for a restart.
fn driver(space: &FakeSpace) -> SandboxLifecycle {
    SandboxLifecycle::new(space.api(), LifecycleTiming::default())
}

#[tokio::test]
async fn repeated_create_returns_the_same_space_sandbox() {
    let space = FakeSpace::new();
    let lifecycle = driver(&space);

    let first = lifecycle.create(binding("sb-1")).await.unwrap();
    let repeat = lifecycle.create(binding("sb-1")).await.unwrap();
    let after_restart = driver(&space).create(binding("sb-1")).await.unwrap();

    assert_eq!(repeat.sandbox.id, first.sandbox.id);
    assert_eq!(after_restart.sandbox.id, first.sandbox.id);
    assert_eq!(space.sandboxes().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn create_retried_before_the_sandbox_is_readable_does_not_create_a_second_one() {
    let space = FakeSpace::new();
    space.hold_creates();
    let lifecycle = driver(&space);

    let timed_out = lifecycle.create(binding("sb-1")).await;
    assert!(
        matches!(timed_out, Err(CreateError::TimedOut { .. })),
        "{timed_out:?}"
    );

    let retry = lifecycle.create(binding("sb-1"));
    tokio::pin!(retry);
    assert!(futures_util::poll!(&mut retry).is_pending());
    assert_eq!(space.create_requests().len(), 2);
    space.finish_creates();
    let created = retry.await.unwrap();

    assert_eq!(
        space.sandboxes().iter().map(|s| s.id).collect::<Vec<_>>(),
        [created.sandbox.id]
    );
}

#[tokio::test]
async fn create_records_the_binding_and_denies_egress() {
    let space = FakeSpace::new();

    let created = driver(&space).create(binding("sb-1")).await.unwrap();

    let sent = space.create_requests().remove(0);
    assert_eq!(sent.network_policy, Some(NetworkPolicyV1::deny_all()));
    assert_eq!(sent.template, "seed:latest".parse().unwrap());
    let stored = &space.sandboxes()[0];
    assert_eq!(stored.id, created.sandbox.id);
    assert_eq!(
        Binding::from_metadata(&stored.metadata),
        Ok(Some(binding("sb-1")))
    );
}

#[tokio::test]
async fn set_network_policy_replaces_the_policy_with_a_fresh_key_each_time() {
    let space = FakeSpace::new();
    let lifecycle = driver(&space);
    let created = lifecycle.create(binding("sb-1")).await.unwrap();
    let mut allow = NetworkPolicyV1::deny_all();
    allow.egress = pplx_space_net_common::EgressPolicyV1::new(
        pplx_space_net_common::EgressDefaultAction::Deny,
        vec![pplx_space_net_common::EgressDestinationV1::Domain(
            "api.github.com".parse().unwrap(),
        )],
        Vec::new(),
    )
    .unwrap();

    lifecycle
        .set_network_policy(created.sandbox.id, &allow)
        .await
        .unwrap();
    lifecycle
        .set_network_policy(created.sandbox.id, &NetworkPolicyV1::deny_all())
        .await
        .unwrap();

    assert_eq!(
        space.network_policies(),
        [
            (created.sandbox.id, allow),
            (created.sandbox.id, NetworkPolicyV1::deny_all())
        ]
    );
    let keys: Vec<_> = space
        .mutations()
        .into_iter()
        .filter_map(|mutation| match mutation {
            crate::test_support::Mutation::SetNetworkPolicy { key, .. } => Some(key),
            _ => None,
        })
        .collect();
    assert_ne!(keys[0], keys[1]);
}

#[tokio::test]
async fn set_network_policy_on_a_missing_sandbox_reports_not_found() {
    let space = FakeSpace::new();

    let error = driver(&space)
        .set_network_policy(PublicSandboxId::new(), &NetworkPolicyV1::deny_all())
        .await
        .unwrap_err();

    assert!(
        matches!(&error, NetworkPolicyError::Space(cause) if cause.code() == Some(&PublicErrorCode::NotFound)),
        "{error:?}"
    );
}

#[tokio::test]
async fn create_refuses_an_id_already_bound_with_another_definition() {
    let space = FakeSpace::new();
    let lifecycle = driver(&space);
    lifecycle.create(binding("sb-1")).await.unwrap();
    let mut other_template = binding("sb-1");
    other_template.template = "python:3".parse().unwrap();

    // The binding SPACE holds decides, before and after a restart, without
    // sending SPACE another create.
    for lifecycle in [&lifecycle, &driver(&space)] {
        for other in [
            Binding {
                name: "other".into(),
                ..binding("sb-1")
            },
            Binding {
                workspace: "other".into(),
                ..binding("sb-1")
            },
            other_template.clone(),
        ] {
            let refused = lifecycle.create(other).await;
            assert!(
                matches!(refused, Err(CreateError::Conflict { .. })),
                "{refused:?}"
            );
        }
    }
    assert_eq!(space.create_requests().len(), 1);
    assert_eq!(space.sandboxes().len(), 1);
}

#[tokio::test]
async fn create_does_not_replace_a_sandbox_that_is_gone() {
    let space = FakeSpace::new();
    let lifecycle = driver(&space);
    let created = lifecycle.create(binding("sb-1")).await.unwrap();
    space.remove(created.sandbox.id);

    // Once while the driver still remembers the pairing, once after it has
    // dropped it, and once from a driver that never knew it.
    for lifecycle in [&lifecycle, &lifecycle, &driver(&space)] {
        let gone = lifecycle.create(binding("sb-1")).await;
        assert!(
            matches!(gone, Err(CreateError::BoundSandboxGone { space_id, .. }) if space_id == created.sandbox.id),
            "{gone:?}"
        );
    }
    // The ID stays reserved for the definition it was first created with.
    let other_workspace = lifecycle
        .create(Binding {
            workspace: "other".into(),
            ..binding("sb-1")
        })
        .await;
    assert!(
        matches!(other_workspace, Err(CreateError::Conflict { .. })),
        "{other_workspace:?}"
    );
    assert!(space.sandboxes().is_empty());
}

#[tokio::test]
async fn create_refuses_a_sandbox_that_is_being_or_has_been_deleted() {
    let space = FakeSpace::new();
    let lifecycle = driver(&space);
    let created = lifecycle.create(binding("sb-1")).await.unwrap();

    // A restarted driver does not list a deleted sandbox, so it learns of it
    // from SPACE's answer to the repeated create.
    for (state, lifecycle) in [
        (SandboxLifecycleState::Deleting, &lifecycle),
        (SandboxLifecycleState::Deleted, &driver(&space)),
    ] {
        space.set_state(created.sandbox.id, state);
        let leaving = lifecycle.create(binding("sb-1")).await;
        assert!(
            matches!(leaving, Err(CreateError::BoundSandboxGone { .. })),
            "{leaving:?}"
        );
    }
    assert_eq!(space.sandboxes().len(), 1);
}

#[tokio::test]
async fn create_reports_why_the_space_operation_failed_and_binds_nothing() {
    let space = FakeSpace::new();
    space.exhaust_capacity();
    let lifecycle = driver(&space);

    let failed = lifecycle.create(binding("sb-1")).await;

    assert!(
        matches!(
            failed,
            Err(CreateError::OperationFailed {
                code: Some(PublicErrorCode::CapacityUnavailable),
                ..
            })
        ),
        "{failed:?}"
    );
    assert!(lifecycle.get(&id("sb-1")).await.unwrap().is_none());
}

#[tokio::test]
async fn restart_rebuilds_bindings_from_space_without_changing_it() {
    let space = FakeSpace::new();
    let before_restart = driver(&space);
    let mut created = Vec::new();
    for sandbox_id in ["sb-1", "sb-2", "sb-3"] {
        let bound = before_restart.create(binding(sandbox_id)).await.unwrap();
        created.push((sandbox_id, bound.sandbox.id));
    }
    // Another caller's sandbox in the same organization.
    space.insert(PublicSandboxMetadata::new());
    let mutations = space.mutations();
    let sandboxes = space.sandboxes();

    let restarted = driver(&space);
    let listed: Vec<_> = restarted
        .list()
        .await
        .unwrap()
        .into_iter()
        .map(|bound| (bound.binding.sandbox_id.to_string(), bound.sandbox.id))
        .collect();

    let expected: Vec<_> = created
        .iter()
        .map(|(sandbox_id, space_id)| ((*sandbox_id).to_owned(), *space_id))
        .collect();
    assert_eq!(listed, expected);
    for (sandbox_id, space_id) in created {
        let bound = restarted.get(&id(sandbox_id)).await.unwrap().unwrap();
        assert_eq!(bound.sandbox.id, space_id);
        assert_eq!(bound.binding, binding(sandbox_id));
    }
    assert_eq!(space.mutations(), mutations);
    assert_eq!(space.sandboxes(), sandboxes);
}

#[tokio::test]
async fn list_fails_rather_than_return_part_of_the_inventory() {
    let space = FakeSpace::new();
    let lifecycle = driver(&space);
    for sandbox_id in ["sb-1", "sb-2", "sb-3"] {
        lifecycle.create(binding(sandbox_id)).await.unwrap();
    }
    space.fail_listing_after(1);

    let listed = lifecycle.list().await;

    assert!(
        matches!(listed, Err(InventoryError::Space(_))),
        "{listed:?}"
    );
}

#[tokio::test]
async fn get_reports_a_sandbox_removed_from_space_as_absent() {
    let space = FakeSpace::new();
    let lifecycle = driver(&space);
    let created = lifecycle.create(binding("sb-1")).await.unwrap();
    space.remove(created.sandbox.id);

    assert!(lifecycle.get(&id("sb-1")).await.unwrap().is_none());
}

#[tokio::test]
async fn delete_releases_the_sandbox_and_repeats_find_nothing() {
    let space = FakeSpace::new();
    let lifecycle = driver(&space);
    lifecycle.create(binding("sb-1")).await.unwrap();
    lifecycle.create(binding("sb-2")).await.unwrap();

    assert_eq!(
        lifecycle.delete(&id("sb-1")).await.unwrap(),
        DeleteOutcome::Released
    );
    assert_eq!(
        lifecycle.delete(&id("sb-1")).await.unwrap(),
        DeleteOutcome::NotBound
    );
    // A restarted driver finds the sandbox it has to delete in SPACE.
    assert_eq!(
        driver(&space).delete(&id("sb-2")).await.unwrap(),
        DeleteOutcome::Released
    );
    assert!(space.sandboxes().is_empty());
}

#[tokio::test]
async fn delete_of_a_sandbox_space_already_removed_drops_the_binding() {
    let space = FakeSpace::new();
    let lifecycle = driver(&space);
    let created = lifecycle.create(binding("sb-1")).await.unwrap();
    space.remove(created.sandbox.id);

    assert_eq!(
        lifecycle.delete(&id("sb-1")).await.unwrap(),
        DeleteOutcome::AlreadyGone
    );
    assert_eq!(
        lifecycle.delete(&id("sb-1")).await.unwrap(),
        DeleteOutcome::NotBound
    );
}

#[tokio::test(start_paused = true)]
async fn delete_starts_a_new_operation_after_one_fails() {
    let space = FakeSpace::new();
    let lifecycle = driver(&space);
    lifecycle.create(binding("sb-1")).await.unwrap();
    space.fail_deletes(1);
    let started = Instant::now();

    assert_eq!(
        lifecycle.delete(&id("sb-1")).await.unwrap(),
        DeleteOutcome::Released
    );

    let keys = space.delete_keys();
    assert_eq!(keys.len(), 2);
    assert_ne!(keys[0], keys[1]);
    assert!(space.sandboxes().is_empty());
    // The second operation waited one interval rather than follow at once.
    assert_eq!(started.elapsed(), LifecycleTiming::default().poll_interval);
}

#[tokio::test(start_paused = true)]
async fn delete_that_keeps_failing_reports_the_failure_and_the_next_delete_starts_after_it() {
    let space = FakeSpace::new();
    let lifecycle = driver(&space);
    let created = lifecycle.create(binding("sb-1")).await.unwrap();
    space.fail_deletes(MAX_DELETE_OPERATIONS);

    let failed = lifecycle.delete(&id("sb-1")).await;

    assert!(
        matches!(failed, Err(DeleteError::OperationFailed { .. })),
        "{failed:?}"
    );
    let bound = lifecycle.get(&id("sb-1")).await.unwrap().unwrap();
    assert_eq!(bound.sandbox.id, created.sandbox.id);

    // SPACE still answers the keys used so far with the operations that
    // failed, so the next delete must not spend its attempts on them.
    assert_eq!(
        lifecycle.delete(&id("sb-1")).await.unwrap(),
        DeleteOutcome::Released
    );
    let mut keys = space.delete_keys();
    keys.dedup();
    assert_eq!(keys.len(), MAX_DELETE_OPERATIONS + 1);
    assert!(space.sandboxes().is_empty());
}

#[tokio::test(start_paused = true)]
async fn restarted_drivers_do_not_spend_new_delete_attempts_on_recorded_failures() {
    let space = FakeSpace::new();
    driver(&space).create(binding("sb-1")).await.unwrap();
    space.fail_deletes(2 * MAX_DELETE_OPERATIONS);

    for round in 1..=2 {
        let result = driver(&space).delete(&id("sb-1")).await;
        assert!(matches!(result, Err(DeleteError::OperationFailed { .. })));
        let unique: std::collections::HashSet<_> = space.delete_keys().into_iter().collect();
        assert_eq!(unique.len(), round * MAX_DELETE_OPERATIONS);
    }

    assert_eq!(
        driver(&space).delete(&id("sb-1")).await.unwrap(),
        DeleteOutcome::Released
    );
    assert!(space.sandboxes().is_empty());
}

#[tokio::test(start_paused = true)]
async fn delete_retried_while_space_is_still_deleting_joins_the_same_operation() {
    let space = FakeSpace::new();
    let lifecycle = driver(&space);
    lifecycle.create(binding("sb-1")).await.unwrap();
    space.hold_deletes();

    let timed_out = lifecycle.delete(&id("sb-1")).await;
    assert!(
        matches!(timed_out, Err(DeleteError::TimedOut { .. })),
        "{timed_out:?}"
    );
    // Still bound, so the retry can find it.
    assert!(lifecycle.get(&id("sb-1")).await.unwrap().is_some());

    space.finish_deletes();
    assert_eq!(
        lifecycle.delete(&id("sb-1")).await.unwrap(),
        DeleteOutcome::Released
    );
    let keys = space.delete_keys();
    assert_eq!(keys.len(), 2);
    assert_eq!(keys[0], keys[1]);
}

#[tokio::test(start_paused = true)]
async fn delete_is_not_reported_until_space_no_longer_has_the_sandbox() {
    let space = FakeSpace::new();
    let lifecycle = driver(&space);
    lifecycle.create(binding("sb-1")).await.unwrap();
    space.hold_deletes();
    let poll_interval = LifecycleTiming::default().poll_interval;

    let delete = tokio::spawn(async move { lifecycle.delete(&id("sb-1")).await });
    tokio::time::sleep(poll_interval).await;
    // The operation succeeds while the sandbox is still readable.
    space.succeed_held_delete_operations();
    tokio::time::sleep(poll_interval * 3).await;
    assert!(!delete.is_finished());

    space.finish_deletes();
    assert_eq!(delete.await.unwrap().unwrap(), DeleteOutcome::Released);
}

#[tokio::test]
async fn list_leaves_out_a_sandbox_space_reports_as_deleted() {
    let space = FakeSpace::new();
    let lifecycle = driver(&space);
    let created = lifecycle.create(binding("sb-1")).await.unwrap();
    space.set_state(created.sandbox.id, SandboxLifecycleState::Deleted);

    assert!(lifecycle.list().await.unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn delete_cancels_a_create_that_timed_out_before_its_sandbox_was_readable() {
    let space = FakeSpace::new();
    space.hold_creates();
    let lifecycle = driver(&space);
    let timed_out = lifecycle.create(binding("sb-1")).await;
    assert!(
        matches!(timed_out, Err(CreateError::TimedOut { .. })),
        "{timed_out:?}"
    );
    // SPACE does not list the sandbox yet; a listing must not lose it.
    assert!(lifecycle.list().await.unwrap().is_empty());

    assert_eq!(
        lifecycle.delete(&id("sb-1")).await.unwrap(),
        DeleteOutcome::Released
    );

    space.finish_creates();
    assert!(space.sandboxes().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_read_that_never_answers_does_not_outlast_the_deadline() {
    let space = FakeSpace::new();
    space.hold_creates();
    let lifecycle = driver(&space);
    lifecycle.list().await.unwrap();
    space.stall_reads();
    let started = Instant::now();

    let timed_out =
        tokio::time::timeout(Duration::from_secs(3600), lifecycle.create(binding("sb-1")))
            .await
            .expect("the create should end");

    assert!(
        matches!(timed_out, Err(CreateError::TimedOut { .. })),
        "{timed_out:?}"
    );
    assert_eq!(
        started.elapsed(),
        LifecycleTiming::default().create_deadline
    );
}

#[tokio::test]
async fn a_sandbox_whose_binding_was_changed_in_space_is_no_longer_the_drivers() {
    let space = FakeSpace::new();
    let lifecycle = driver(&space);
    for sandbox_id in ["sb-1", "sb-2", "sb-3"] {
        let created = lifecycle.create(binding(sandbox_id)).await.unwrap();
        // The driver still has the pairing cached.
        space.set_metadata(created.sandbox.id, PublicSandboxMetadata::new());
    }

    assert_eq!(
        lifecycle.delete(&id("sb-1")).await.unwrap(),
        DeleteOutcome::NotBound
    );
    assert!(lifecycle.get(&id("sb-2")).await.unwrap().is_none());
    let recreated = lifecycle.create(binding("sb-3")).await;
    assert!(
        matches!(recreated, Err(CreateError::BoundSandboxGone { .. })),
        "{recreated:?}"
    );
    assert!(space.delete_keys().is_empty());
    assert_eq!(space.sandboxes().len(), 3);
}

#[tokio::test]
async fn only_delete_lists_space_again_for_an_id_the_cache_does_not_know() {
    let space = FakeSpace::new();
    let lifecycle = driver(&space);
    lifecycle.list().await.unwrap();
    // A sandbox whose create outlived the driver process that sent it.
    space.insert(binding("sb-1").to_metadata());

    assert!(lifecycle.get(&id("sb-1")).await.unwrap().is_none());
    assert!(lifecycle.get(&id("sb-1")).await.unwrap().is_none());
    assert_eq!(space.listings(), 1);

    assert_eq!(
        lifecycle.delete(&id("sb-1")).await.unwrap(),
        DeleteOutcome::Released
    );
    assert!(space.sandboxes().is_empty());
}

#[tokio::test]
async fn concurrent_first_creates_share_one_inventory_scan() {
    let space = FakeSpace::new();
    let lifecycle = driver(&space);
    let late = space.delay_next_listing();
    let mut first = Box::pin(lifecycle.create(binding("sb-1")));
    let mut second = Box::pin(lifecycle.create(binding("sb-2")));
    assert!(futures_util::poll!(&mut first).is_pending());
    assert!(futures_util::poll!(&mut second).is_pending());
    late.release();
    let (a, b) = tokio::try_join!(first, second).unwrap();
    assert_ne!(a.sandbox.id, b.sandbox.id);
    assert_eq!(space.listings(), 1);
}

#[tokio::test]
async fn a_listing_that_answers_late_does_not_replace_what_a_newer_one_showed() {
    let space = FakeSpace::new();
    let lifecycle = Arc::new(driver(&space));
    let late = space.delay_next_listing();
    let stale = tokio::spawn({
        let lifecycle = lifecycle.clone();
        async move { lifecycle.list().await }
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while space.listings() == 0 {
            assert!(!stale.is_finished());
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("listing did not start");
    lifecycle.create(binding("sb-1")).await.unwrap();
    assert_eq!(lifecycle.list().await.unwrap().len(), 1);

    late.release();

    assert!(matches!(
        stale.await.unwrap(),
        Err(InventoryError::Superseded)
    ));
    assert!(lifecycle.get(&id("sb-1")).await.unwrap().is_some());
}

#[tokio::test(start_paused = true)]
async fn a_listing_that_never_answers_fails_at_its_deadline() {
    let space = FakeSpace::new();
    let lifecycle = driver(&space);
    space.stall_reads();
    let started = Instant::now();

    // Bounded here too, so a listing without a deadline fails this test
    // instead of hanging it.
    let listed = tokio::time::timeout(Duration::from_secs(3600), lifecycle.list())
        .await
        .expect("the listing should end");

    assert!(
        matches!(listed, Err(InventoryError::TimedOut { .. })),
        "{listed:?}"
    );
    assert_eq!(started.elapsed(), LifecycleTiming::default().list_deadline);
}

#[tokio::test]
async fn replayed_delete_cannot_release_a_second_claimant_after_restart() {
    let space = FakeSpace::new();
    space.insert(binding("sb-1").to_metadata());
    let survivor = space.insert(binding("sb-1").to_metadata());
    // Lose the first reply. A new driver now lists only the survivor.
    driver(&space).delete(&id("sb-1")).await.unwrap();
    let retry = driver(&space).delete(&id("sb-1")).await;
    assert!(matches!(retry, Err(DeleteError::Space(error))
        if error.code() == Some(&PublicErrorCode::IdempotencyConflict)));
    assert_eq!(space.sandboxes().len(), 1);
    assert_eq!(space.sandboxes()[0].id, survivor);
}

#[tokio::test(start_paused = true)]
async fn delete_stops_retrying_once_the_binding_is_removed_in_space() {
    let space = FakeSpace::new();
    let lifecycle = Arc::new(driver(&space));
    let created = lifecycle.create(binding("sb-1")).await.unwrap();
    space.fail_deletes(1);
    let deleting = tokio::spawn({
        let lifecycle = lifecycle.clone();
        async move { lifecycle.delete(&id("sb-1")).await }
    });
    // Between the delete operation that fails and the one that would follow.
    tokio::time::sleep(LifecycleTiming::default().poll_interval / 2).await;
    space.set_metadata(created.sandbox.id, PublicSandboxMetadata::new());

    assert_eq!(deleting.await.unwrap().unwrap(), DeleteOutcome::NotBound);
    assert_eq!(space.delete_keys().len(), 1);
    assert_eq!(space.sandboxes().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn an_interrupted_create_replays_the_same_request() {
    let space = FakeSpace::new();
    space.lose_create_responses(1);
    let created = driver(&space).create(binding("sb-1")).await.unwrap();
    assert_eq!(space.create_requests().len(), 2);
    assert_eq!(space.sandboxes().len(), 1);
    assert_eq!(space.sandboxes()[0].id, created.sandbox.id);
}

#[tokio::test(start_paused = true)]
async fn replay_is_not_submitted_when_the_pause_ends_at_the_deadline() {
    let space = FakeSpace::new();
    space.lose_create_responses(1);
    let timing = LifecycleTiming::default();
    let lifecycle = SandboxLifecycle::new(
        space.api(),
        LifecycleTiming {
            create_deadline: timing.poll_interval,
            ..timing
        },
    );
    assert!(matches!(
        lifecycle.create(binding("sb-1")).await,
        Err(CreateError::TimedOut { .. })
    ));
    assert_eq!(space.create_requests().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn overlapping_create_and_cleanup_wait_until_submission_settles() {
    let space = FakeSpace::new();
    space.hold_creates();
    space.lose_create_responses(1);
    let lifecycle = driver(&space);
    let first = lifecycle.create(binding("sb-1"));
    let second = lifecycle.create(binding("sb-1"));
    let sandbox_id = id("sb-1");
    let cleanup = lifecycle.delete(&sandbox_id);
    tokio::pin!(first, second, cleanup);
    assert!(futures_util::poll!(&mut first).is_pending());
    assert!(futures_util::poll!(&mut second).is_pending());
    assert!(futures_util::poll!(&mut cleanup).is_pending());
    assert_eq!(space.create_requests().len(), 1);
    tokio::time::advance(LifecycleTiming::default().poll_interval).await;
    assert!(futures_util::poll!(&mut first).is_pending());
    assert!(futures_util::poll!(&mut second).is_pending());
    assert_eq!(cleanup.await.unwrap(), DeleteOutcome::Released);
    space.finish_creates();
    assert!(space.sandboxes().is_empty());
}

#[tokio::test(start_paused = true)]
async fn cleanup_resolves_an_ambiguous_refusal_without_provisioning() {
    let space = FakeSpace::new();
    space.refuse_creates();
    space.lose_create_responses(1);
    let lifecycle = driver(&space);
    assert!(matches!(
        lifecycle.create(binding("sb-1")).await,
        Err(CreateError::Space(_))
    ));
    assert_eq!(
        lifecycle.delete(&id("sb-1")).await.unwrap(),
        DeleteOutcome::NotBound
    );
    assert_eq!(space.create_requests().len(), 2);
    assert!(space.delete_keys().is_empty());
    assert!(lifecycle.pairings().submitting.is_empty());
}

#[tokio::test(start_paused = true)]
async fn cleanup_recovers_the_id_of_an_accepted_but_unlisted_create() {
    let space = FakeSpace::new();
    space.hold_creates();
    space.lose_create_responses(2);
    let lifecycle = driver(&space);
    assert!(matches!(
        lifecycle.create(binding("sb-1")).await,
        Err(CreateError::Space(_))
    ));
    assert_eq!(
        lifecycle.delete(&id("sb-1")).await.unwrap(),
        DeleteOutcome::Released
    );
    space.finish_creates();
    assert_eq!(space.create_requests().len(), 2);
    assert!(space.sandboxes().is_empty());
}

#[tokio::test]
async fn a_stale_cache_does_not_extend_an_expired_create_key() {
    let space = FakeSpace::new();
    let lifecycle = driver(&space);
    let old = lifecycle.create(binding("sb-1")).await.unwrap();
    space.remove(old.sandbox.id);
    space.expire_keys();
    let replacement = lifecycle
        .create(Binding {
            name: "other".into(),
            ..binding("sb-1")
        })
        .await
        .unwrap();
    assert_ne!(old.sandbox.id, replacement.sandbox.id);
}

#[tokio::test(start_paused = true)]
async fn lifecycle_budgets_include_inventory_and_cached_reads() {
    let space = FakeSpace::new();
    let budget = Duration::from_secs(1);
    let lifecycle = SandboxLifecycle::new(
        space.api(),
        LifecycleTiming {
            create_deadline: budget,
            delete_deadline: budget,
            ..LifecycleTiming::default()
        },
    );
    let first = lifecycle.create(binding("known")).await.unwrap();
    space.stall_reads();
    let started = Instant::now();
    assert!(matches!(
        lifecycle.create(first.binding).await,
        Err(CreateError::TimedOut { .. })
    ));
    assert_eq!(started.elapsed(), budget);
    let started = Instant::now();
    assert!(matches!(
        lifecycle.delete(&id("unknown")).await,
        Err(DeleteError::TimedOut { .. })
    ));
    assert_eq!(started.elapsed(), budget);
}

#[tokio::test(start_paused = true)]
async fn a_failed_binding_read_cannot_authorize_a_delete_retry() {
    let space = FakeSpace::new();
    let lifecycle = driver(&space);
    lifecycle.create(binding("sb-1")).await.unwrap();
    space.fail_deletes(1);
    let target = id("sb-1");
    let delete = lifecycle.delete(&target);
    tokio::pin!(delete);
    assert!(futures_util::poll!(&mut delete).is_pending());
    assert_eq!(space.delete_keys().len(), 1);
    space.fail_next_sandbox_read();
    assert!(matches!(delete.await, Err(DeleteError::Space(_))));
    assert_eq!(space.delete_keys().len(), 1);
}

// Neither create needs a listing of its own: one read of SPACE answers both,
// and the later answer of two would otherwise fail the create that waited
// for the earlier.
#[tokio::test]
#[ignore = "red-first test from b10ce3304; fixed by the binding-record rework (SPACE#3604-#3606, PLA-8985)"]
async fn creates_that_start_before_space_was_listed_share_one_listing() {
    let space = FakeSpace::new();
    let lifecycle = Arc::new(driver(&space));
    let late = space.delay_next_listing();
    let create = |sandbox_id: &'static str| {
        let lifecycle = lifecycle.clone();
        tokio::spawn(async move { lifecycle.create(binding(sandbox_id)).await })
    };
    let waiting = create("sb-1");
    tokio::time::timeout(Duration::from_secs(2), async {
        while space.listings() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("listing did not start");
    let other = create("sb-2");
    // Long enough for the second create to list SPACE itself and finish.
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }

    late.release();

    let waiting = waiting.await.unwrap();
    assert!(waiting.is_ok(), "{waiting:?}");
    let other = other.await.unwrap();
    assert!(other.is_ok(), "{other:?}");
    assert_eq!(space.listings(), 1);
}
