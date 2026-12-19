use pplx_space_net_common::NetworkPolicyV1;
use pplx_space_public_api::PublicSandboxMetadata;

use super::*;
use crate::test_support::{FakeSpace, binding};

fn request(sandbox_id: &str, owner: &str) -> CreateSandbox {
    CreateSandbox {
        binding: binding(sandbox_id, owner),
        template: "seed".parse().unwrap(),
    }
}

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

    let first = lifecycle.create(request("sb-1", "user-1")).await.unwrap();
    let repeat = lifecycle.create(request("sb-1", "user-1")).await.unwrap();
    let after_restart = driver(&space)
        .create(request("sb-1", "user-1"))
        .await
        .unwrap();

    assert_eq!(repeat.sandbox.id, first.sandbox.id);
    assert_eq!(after_restart.sandbox.id, first.sandbox.id);
    assert_eq!(space.sandboxes().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn create_retried_before_the_sandbox_is_readable_does_not_create_a_second_one() {
    let space = FakeSpace::new();
    space.hold_creates();
    let lifecycle = driver(&space);

    let timed_out = lifecycle.create(request("sb-1", "user-1")).await;
    assert!(
        matches!(timed_out, Err(CreateError::TimedOut { .. })),
        "{timed_out:?}"
    );

    space.finish_creates();
    let created = lifecycle.create(request("sb-1", "user-1")).await.unwrap();

    assert_eq!(
        space.sandboxes().iter().map(|s| s.id).collect::<Vec<_>>(),
        [created.sandbox.id]
    );
}

#[tokio::test]
async fn create_records_the_binding_and_owner_and_denies_egress() {
    let space = FakeSpace::new();

    let created = driver(&space)
        .create(request("sb-1", "user-1"))
        .await
        .unwrap();

    let sent = space.create_requests().remove(0);
    assert_eq!(sent.network_policy, Some(NetworkPolicyV1::deny_all()));
    assert_eq!(sent.template, "seed:latest".parse().unwrap());
    let stored = &space.sandboxes()[0];
    assert_eq!(stored.id, created.sandbox.id);
    assert_eq!(
        Binding::from_metadata(&stored.metadata),
        Ok(Some(binding("sb-1", "user-1")))
    );
}

#[tokio::test]
async fn create_refuses_an_id_already_bound_for_another_owner() {
    let space = FakeSpace::new();
    let lifecycle = driver(&space);
    lifecycle.create(request("sb-1", "user-1")).await.unwrap();

    let other_owner = lifecycle.create(request("sb-1", "user-2")).await;

    assert!(
        matches!(other_owner, Err(CreateError::Conflict { .. })),
        "{other_owner:?}"
    );
    assert_eq!(space.sandboxes().len(), 1);
}

#[tokio::test]
async fn create_does_not_replace_a_sandbox_that_is_gone() {
    let space = FakeSpace::new();
    let lifecycle = driver(&space);
    let created = lifecycle.create(request("sb-1", "user-1")).await.unwrap();
    space.remove(created.sandbox.id);

    // Once while the driver still remembers the pairing, once after it has
    // dropped it, and once from a driver that never knew it.
    for lifecycle in [&lifecycle, &lifecycle, &driver(&space)] {
        let gone = lifecycle.create(request("sb-1", "user-1")).await;
        assert!(
            matches!(gone, Err(CreateError::BoundSandboxGone { space_id, .. }) if space_id == created.sandbox.id),
            "{gone:?}"
        );
    }
    // The ID stays reserved for the definition it was first created with.
    let other_owner = lifecycle.create(request("sb-1", "user-2")).await;
    assert!(
        matches!(other_owner, Err(CreateError::Conflict { .. })),
        "{other_owner:?}"
    );
    assert!(space.sandboxes().is_empty());
}

#[tokio::test]
async fn create_refuses_a_sandbox_that_is_being_deleted() {
    let space = FakeSpace::new();
    let lifecycle = driver(&space);
    let created = lifecycle.create(request("sb-1", "user-1")).await.unwrap();
    space.set_state(created.sandbox.id, SandboxLifecycleState::Deleting);

    let leaving = lifecycle.create(request("sb-1", "user-1")).await;

    assert!(
        matches!(leaving, Err(CreateError::BoundSandboxGone { .. })),
        "{leaving:?}"
    );
}

#[tokio::test]
async fn create_reports_why_the_space_operation_failed_and_binds_nothing() {
    let space = FakeSpace::new();
    space.exhaust_capacity();
    let lifecycle = driver(&space);

    let failed = lifecycle.create(request("sb-1", "user-1")).await;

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
        let bound = before_restart
            .create(request(sandbox_id, "user-1"))
            .await
            .unwrap();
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
        assert_eq!(bound.binding, binding(sandbox_id, "user-1"));
    }
    assert_eq!(space.mutations(), mutations);
    assert_eq!(space.sandboxes(), sandboxes);
}

#[tokio::test]
async fn list_fails_rather_than_return_part_of_the_inventory() {
    let space = FakeSpace::new();
    let lifecycle = driver(&space);
    for sandbox_id in ["sb-1", "sb-2", "sb-3"] {
        lifecycle
            .create(request(sandbox_id, "user-1"))
            .await
            .unwrap();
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
    let created = lifecycle.create(request("sb-1", "user-1")).await.unwrap();
    space.remove(created.sandbox.id);

    assert!(lifecycle.get(&id("sb-1")).await.unwrap().is_none());
}

#[tokio::test]
async fn delete_releases_the_sandbox_and_repeats_find_nothing() {
    let space = FakeSpace::new();
    let lifecycle = driver(&space);
    lifecycle.create(request("sb-1", "user-1")).await.unwrap();
    lifecycle.create(request("sb-2", "user-1")).await.unwrap();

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
    let created = lifecycle.create(request("sb-1", "user-1")).await.unwrap();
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

#[tokio::test]
async fn delete_starts_a_new_operation_after_one_fails() {
    let space = FakeSpace::new();
    let lifecycle = driver(&space);
    lifecycle.create(request("sb-1", "user-1")).await.unwrap();
    space.fail_deletes(1);

    assert_eq!(
        lifecycle.delete(&id("sb-1")).await.unwrap(),
        DeleteOutcome::Released
    );

    let keys = space.delete_keys();
    assert_eq!(keys.len(), 2);
    assert_ne!(keys[0], keys[1]);
    assert!(space.sandboxes().is_empty());
}

#[tokio::test]
async fn delete_that_keeps_failing_reports_the_failure_and_keeps_the_binding() {
    let space = FakeSpace::new();
    let lifecycle = driver(&space);
    let created = lifecycle.create(request("sb-1", "user-1")).await.unwrap();
    space.fail_deletes(usize::MAX);

    let failed = lifecycle.delete(&id("sb-1")).await;

    assert!(
        matches!(failed, Err(DeleteError::OperationFailed { .. })),
        "{failed:?}"
    );
    let bound = lifecycle.get(&id("sb-1")).await.unwrap().unwrap();
    assert_eq!(bound.sandbox.id, created.sandbox.id);
}

#[tokio::test(start_paused = true)]
async fn delete_retried_while_space_is_still_deleting_joins_the_same_operation() {
    let space = FakeSpace::new();
    let lifecycle = driver(&space);
    lifecycle.create(request("sb-1", "user-1")).await.unwrap();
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
    lifecycle.create(request("sb-1", "user-1")).await.unwrap();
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
    let created = lifecycle.create(request("sb-1", "user-1")).await.unwrap();
    space.set_state(created.sandbox.id, SandboxLifecycleState::Deleted);

    assert!(lifecycle.list().await.unwrap().is_empty());
}
