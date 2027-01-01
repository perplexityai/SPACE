//! Start with an expected policy reference: the reference must name the
//! sandbox's persisted network policy, or an earlier cluster generation of
//! it, before anything launches.

use pplx_space_net_common::{
    EffectiveNetworkPolicyRef, EffectiveNetworkPolicyRefScope, NetworkPolicyV1, network_policy_hash,
};
use pplx_space_sandbox_model::SandboxId;
use tonic::Status;

use super::{materialize_stopped_request_for, stop_pinning_disk_artifact};
use crate::db::PolicyAuthority;
use crate::proto::StartRequest;
use crate::service::SandboxManagerService;
use crate::service::network_policy::EffectiveNetworkPolicy;
use crate::service::policy_refresh::test_support::Recorder;
use crate::service::recovery::tests::insert_suspended_test_sandbox;
use crate::state::SandboxState;
use tokio_util::task::TaskTracker;

const TEMPLATE: &str = "seed";

pub(super) fn policy(allowed: &str) -> NetworkPolicyV1 {
    serde_json::from_value(serde_json::json!({
        "version": "v1",
        "egress": {"default_action": "deny", "allow": [{"domain": allowed}]}
    }))
    .unwrap()
}

fn cluster(
    scope: EffectiveNetworkPolicyRefScope,
    owner: &str,
    generation: u64,
    hash: &str,
) -> String {
    EffectiveNetworkPolicyRef::cluster(scope, owner, generation, hash)
        .unwrap()
        .to_string()
}

fn local(scope: EffectiveNetworkPolicyRefScope, owner: &str, hash: &str) -> String {
    EffectiveNetworkPolicyRef::local(scope, owner, hash)
        .unwrap()
        .to_string()
}

/// A `Failed` row of `TEMPLATE` owned by `owner`, with `policy` as its
/// override when given. Start answers a `Failed` row only after every check
/// before a launch, with a refusal no launch precedes.
fn insert_failed_sandbox(
    conn: &crate::db::Connection,
    owner: &str,
    policy: Option<(&NetworkPolicyV1, u64, PolicyAuthority)>,
) -> String {
    insert_sandbox_in(conn, SandboxState::Failed, owner, policy)
}

/// A row of `TEMPLATE` in `state`, as [`insert_failed_sandbox`].
fn insert_sandbox_in(
    conn: &crate::db::Connection,
    state: SandboxState,
    owner: &str,
    policy: Option<(&NetworkPolicyV1, u64, PolicyAuthority)>,
) -> String {
    let id = SandboxId::new().to_string();
    let uuid8 = pplx_space_sandbox_model::SandboxRuntimeLabel::from_sandbox_id(id.parse().unwrap());
    let user = pplx_space_accounts::SandboxOwner::parse(owner).unwrap();
    crate::db::insert_sandbox(
        conn,
        crate::db::InsertSandboxParams {
            guest_image: Default::default(),
            id: &id,
            uuid8: &uuid8,
            state: state.into(),
            template: TEMPLATE,
            template_hash: Some("hash"),
            user: &user,
            runtime: "fc",
            snapshots_enabled: false,
            rootfs_size_mb: None,
            disk_io_limits: Default::default(),
            pool_template: None,
            volume_encryption: false,
            process_env: &std::collections::BTreeMap::new(),
            auto_lifecycle: &pplx_space_auto_lifecycle::AutoLifecyclePolicy::disabled(),
            network_policy_override: None,
            network_policy_generation: 0,
            network_policy_authority: PolicyAuthority::Cluster,
            auto_lifecycle_authority: PolicyAuthority::Cluster,
        },
    )
    .unwrap();
    if let Some((policy, generation, authority)) = policy {
        crate::db::set_network_policy_fields(conn, &id, Some(policy), generation, authority)
            .unwrap();
    }
    id
}

/// A Start that got past every check before a launch.
fn passed_the_checks(error: &Status) -> bool {
    error
        .message()
        .contains("requires explicit deletion before cold start")
}

/// `TEMPLATE`'s default is `policy` at cluster `generation`, so inherited
/// lookups never fetch from Template Manager.
async fn seed_template_default(
    service: &SandboxManagerService,
    policy: &NetworkPolicyV1,
    generation: u64,
) {
    seed_template_default_of(service, TEMPLATE, policy, generation).await;
}

/// `template`'s default, as [`seed_template_default`].
pub(super) async fn seed_template_default_of(
    service: &SandboxManagerService,
    template: &str,
    policy: &NetworkPolicyV1,
    generation: u64,
) {
    let default =
        EffectiveNetworkPolicy::new(policy.clone(), generation, PolicyAuthority::Cluster, true);
    service
        .template_network_policies
        .get_or_fetch_with(template, move |_| async move { Ok(default) })
        .await
        .unwrap();
}

async fn start_expecting(service: &SandboxManagerService, id: &str, reference: &str) -> Status {
    service
        .start_sandbox(
            StartRequest {
                sandbox_id: id.to_string(),
                expected_policy_ref: reference.to_string(),
                ..Default::default()
            },
            false,
        )
        .await
        .expect_err("a failed row never starts")
}

/// A reference passes when it names the persisted policy, or an earlier
/// cluster generation of it with the same scope and owner. Anything else is
/// refused as a policy reference mismatch before the row is looked at
/// further.
#[tokio::test(start_paused = true)]
async fn a_guarded_start_passes_only_the_persisted_policy_or_an_earlier_generation_of_it() {
    use EffectiveNetworkPolicyRefScope::{Sandbox, Template};
    let stored = policy("api.example.test");
    let hash = network_policy_hash(&stored);
    let other_hash = network_policy_hash(&policy("other.example.test"));
    let default = policy("default.example.test");
    let default_hash = network_policy_hash(&default);
    let other_id = SandboxId::new().to_string();

    // (case, stored override, reference for the row's id, passes)
    type Reference = fn(&str, &str, &str, &str, &str) -> String;
    type Case = (
        &'static str,
        Option<(u64, PolicyAuthority)>,
        Reference,
        bool,
    );
    let cases: [Case; 16] = [
        (
            "equal",
            Some((5, PolicyAuthority::Cluster)),
            |id, hash, _, _, _| cluster(Sandbox, id, 5, hash),
            true,
        ),
        (
            "earlier generation, other digest",
            Some((5, PolicyAuthority::Cluster)),
            |id, _, other, _, _| cluster(Sandbox, id, 3, other),
            true,
        ),
        (
            "later generation",
            Some((5, PolicyAuthority::Cluster)),
            |id, hash, _, _, _| cluster(Sandbox, id, 6, hash),
            false,
        ),
        (
            "same generation, other digest",
            Some((5, PolicyAuthority::Cluster)),
            |id, _, other, _, _| cluster(Sandbox, id, 5, other),
            false,
        ),
        (
            "earlier generation, other owner",
            Some((5, PolicyAuthority::Cluster)),
            |_, hash, _, other_id, _| cluster(Sandbox, other_id, 3, hash),
            false,
        ),
        (
            "earlier generation, template scope",
            Some((5, PolicyAuthority::Cluster)),
            |_, hash, _, _, _| cluster(Template, TEMPLATE, 3, hash),
            false,
        ),
        (
            "local reference to a cluster policy",
            Some((5, PolicyAuthority::Cluster)),
            |id, hash, _, _, _| local(Sandbox, id, hash),
            false,
        ),
        (
            "local equal",
            Some((1, PolicyAuthority::Local)),
            |id, hash, _, _, _| local(Sandbox, id, hash),
            true,
        ),
        (
            "local other digest",
            Some((1, PolicyAuthority::Local)),
            |id, _, other, _, _| local(Sandbox, id, other),
            false,
        ),
        (
            "cluster reference to a local policy",
            Some((1, PolicyAuthority::Local)),
            |id, hash, _, _, _| cluster(Sandbox, id, 0, hash),
            false,
        ),
        (
            "inherited equal",
            None,
            |_, _, _, _, default| cluster(Template, TEMPLATE, 4, default),
            true,
        ),
        (
            "inherited earlier generation",
            None,
            |_, _, other, _, _| cluster(Template, TEMPLATE, 2, other),
            true,
        ),
        (
            "inherited, sandbox scope",
            None,
            |id, _, _, _, default| cluster(Sandbox, id, 2, default),
            false,
        ),
        (
            "seed, equal",
            Some((0, PolicyAuthority::Cluster)),
            |id, hash, _, _, _| cluster(Sandbox, id, 0, hash),
            true,
        ),
        // A generation-0 cluster override seeds the template's default; a
        // reference to that default is compared by digest.
        (
            "seed, template default with its digest",
            Some((0, PolicyAuthority::Cluster)),
            |_, hash, _, _, _| cluster(Template, TEMPLATE, 9, hash),
            true,
        ),
        (
            "seed, template default with another digest",
            Some((0, PolicyAuthority::Cluster)),
            |_, _, other, _, _| cluster(Template, TEMPLATE, 9, other),
            false,
        ),
    ];
    for (case, stored_override, reference, passes) in cases {
        let conn = crate::db::test_conn();
        let id = insert_failed_sandbox(
            &conn,
            "user",
            stored_override.map(|(generation, authority)| (&stored, generation, authority)),
        );
        let refresh = Recorder::answering(Some(Ok(())));
        let service = SandboxManagerService {
            policy_refresh: refresh.refresh(TaskTracker::new()),
            ..SandboxManagerService::for_test(conn)
        };
        seed_template_default(&service, &default, 4).await;
        let reference = reference(&id, &hash, &other_hash, &other_id, &default_hash);

        let error = start_expecting(&service, &id, &reference).await;

        // A mismatch asks node-ctl to refresh the sandbox's policy, unless
        // the row is stored under local authority.
        let local =
            stored_override.is_some_and(|(_, authority)| authority == PolicyAuthority::Local);
        let refreshed = if passes || local {
            Vec::new()
        } else {
            vec![id.parse::<SandboxId>().unwrap()]
        };
        assert_eq!(refresh.sent(), refreshed, "{case}");
        if passes {
            assert!(passed_the_checks(&error), "{case}: {error:?}");
        } else {
            assert!(
                pplx_space_sbx_mgr_client::is_policy_ref_mismatch(&error),
                "{case}: {error:?}"
            );
            assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{case}");
        }
    }
}

/// A mismatch on a sandbox that inherits a template default under local
/// authority sends a refresh when the row is stored under cluster
/// authority, since a cluster override can still land on it. It sends none
/// when the row is stored under local authority, which a cluster write
/// doesn't change, or when the sandbox is orphaned.
#[tokio::test(start_paused = true)]
async fn a_mismatch_under_a_local_template_default_follows_the_stored_authority() {
    let default = policy("default.example.test");
    let wanted = policy("wanted.example.test");
    let cases: [(&str, PolicyAuthority, bool, bool); 3] = [
        ("stored cluster", PolicyAuthority::Cluster, false, true),
        ("stored local", PolicyAuthority::Local, false, false),
        ("orphaned", PolicyAuthority::Cluster, true, false),
    ];
    for (case, stored_authority, orphaned, refreshes) in cases {
        let conn = crate::db::test_conn();
        let id = insert_failed_sandbox(&conn, "user", None);
        crate::db::set_network_policy_fields(&conn, &id, None, 0, stored_authority).unwrap();
        if orphaned {
            conn.execute(
                "UPDATE sandboxes SET template = ?1 WHERE id = ?2",
                [pplx_space_template_model::ORPHANED_SANDBOX_TEMPLATE, &id],
            )
            .unwrap();
        }
        // The recorder goes in through the service options.
        let refresh = Recorder::answering(Some(Ok(())));
        let service = SandboxManagerService::new_with_options(
            conn,
            crate::service::SandboxManagerServiceOptions {
                policy_refresh_sender: Some(refresh.sender()),
                ..crate::service::SandboxManagerServiceOptions::for_test()
            },
        );
        let local_default =
            EffectiveNetworkPolicy::new(default.clone(), 0, PolicyAuthority::Local, true);
        service
            .template_network_policies
            .get_or_fetch_with(TEMPLATE, move |_| async move { Ok(local_default) })
            .await
            .unwrap();
        let reference = cluster(
            EffectiveNetworkPolicyRefScope::Sandbox,
            &id,
            3,
            &network_policy_hash(&wanted),
        );

        let error = start_expecting(&service, &id, &reference).await;

        assert!(
            pplx_space_sbx_mgr_client::is_policy_ref_mismatch(&error),
            "{case}: {error:?}"
        );
        let expected = if refreshes {
            vec![id.parse::<SandboxId>().unwrap()]
        } else {
            Vec::new()
        };
        assert_eq!(refresh.sent(), expected, "{case}");
    }
}

/// While a sandbox's refresh is in flight, another mismatch sends none.
/// Once it times out, the next mismatch sends one again. A refresh that's
/// late or refused leaves the answer the mismatch.
#[tokio::test(start_paused = true)]
async fn a_mismatch_sends_one_refresh_at_a_time_and_keeps_its_answer() {
    let stored = policy("api.example.test");
    for answer in [None, Some(Err(tonic::Code::Unavailable))] {
        let conn = crate::db::test_conn();
        let id = insert_failed_sandbox(&conn, "user", Some((&stored, 5, PolicyAuthority::Cluster)));
        let later = cluster(
            EffectiveNetworkPolicyRefScope::Sandbox,
            &id,
            6,
            &network_policy_hash(&stored),
        );
        let refresh = Recorder::answering(answer);
        let tracker = TaskTracker::new();
        let service = SandboxManagerService {
            policy_refresh: refresh.refresh(tracker.clone()),
            ..SandboxManagerService::for_test(conn)
        };

        for _ in 0..2 {
            let error = start_expecting(&service, &id, &later).await;
            assert!(
                pplx_space_sbx_mgr_client::is_policy_ref_mismatch(&error),
                "{answer:?}: {error:?}"
            );
            // Lets the request run, short of its timeout.
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        let sent_while_waiting = refresh.sent().len();
        tracker.close();
        tracker.wait().await;
        let error = start_expecting(&service, &id, &later).await;
        assert!(
            pplx_space_sbx_mgr_client::is_policy_ref_mismatch(&error),
            "{answer:?}: {error:?}"
        );

        let id = id.parse::<SandboxId>().unwrap();
        match answer {
            // In flight until it times out.
            None => {
                assert_eq!(sent_while_waiting, 1);
                assert_eq!(refresh.sent(), vec![id, id]);
            }
            // Answered at once, so nothing is in flight at the next mismatch.
            Some(_) => assert_eq!(refresh.sent(), vec![id, id, id]),
        }
    }
}

/// A Start without a reference sends no refresh.
#[tokio::test(start_paused = true)]
async fn an_unguarded_start_sends_no_refresh() {
    let stored = policy("api.example.test");
    let conn = crate::db::test_conn();
    let id = insert_failed_sandbox(&conn, "user", Some((&stored, 5, PolicyAuthority::Cluster)));
    let refresh = Recorder::answering(Some(Ok(())));
    let service = SandboxManagerService {
        policy_refresh: refresh.refresh(TaskTracker::new()),
        ..SandboxManagerService::for_test(conn)
    };

    let _ = service
        .start_sandbox(
            StartRequest {
                sandbox_id: id,
                ..Default::default()
            },
            false,
        )
        .await;

    assert!(refresh.sent().is_empty());
}

/// A seed of one template's default doesn't pass for a reference to
/// another template's default with the same digest.
#[tokio::test(start_paused = true)]
async fn a_seed_passes_only_for_its_own_template() {
    let stored = policy("api.example.test");
    let conn = crate::db::test_conn();
    let id = insert_failed_sandbox(&conn, "user", Some((&stored, 0, PolicyAuthority::Cluster)));
    let service = SandboxManagerService::for_test(conn);
    let reference = cluster(
        EffectiveNetworkPolicyRefScope::Template,
        "another-template",
        9,
        &network_policy_hash(&stored),
    );

    let error = start_expecting(&service, &id, &reference).await;

    assert!(
        pplx_space_sbx_mgr_client::is_policy_ref_mismatch(&error),
        "{error:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_malformed_reference_is_an_invalid_argument() {
    let conn = crate::db::test_conn();
    let id = insert_failed_sandbox(&conn, "user", None);
    let service = SandboxManagerService::for_test(conn);

    let error = start_expecting(&service, &id, "cluster:sandbox").await;

    assert_eq!(error.code(), tonic::Code::InvalidArgument, "{error:?}");
    assert!(error.message().contains("expected_policy_ref"), "{error:?}");
}

/// A pool member holds no policy until adoption, so a reference can't name
/// it.
#[tokio::test(start_paused = true)]
async fn a_guarded_start_of_a_pool_member_is_an_invalid_argument() {
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    insert_suspended_test_sandbox(&conn, &id);
    let service = SandboxManagerService::for_test(conn);
    let reference = cluster(
        EffectiveNetworkPolicyRefScope::Sandbox,
        &id,
        1,
        &network_policy_hash(&NetworkPolicyV1::deny_all()),
    );

    let error = start_expecting(&service, &id, &reference).await;

    assert_eq!(error.code(), tonic::Code::InvalidArgument, "{error:?}");
    assert!(error.message().contains("pool member"), "{error:?}");
    assert_eq!(
        service.lookup_sandbox(&id).unwrap().state,
        crate::state::SandboxStatus::from(SandboxState::Suspended)
    );
}

/// A Start that answers answers the reference it accepted, which is the
/// persisted one even when the request named an earlier generation; a Start
/// without a reference answers none.
#[tokio::test]
async fn a_guarded_start_answers_the_reference_it_accepted() {
    let stored = policy("api.example.test");
    let hash = network_policy_hash(&stored);
    for expected_generation in [None, Some(5), Some(3)] {
        let conn = crate::db::test_conn();
        let id = SandboxId::new().to_string();
        insert_suspended_test_sandbox(&conn, &id);
        crate::db::set_pool_template(&conn, &id, None).unwrap();
        crate::db::set_network_policy_fields(
            &conn,
            &id,
            Some(&stored),
            5,
            PolicyAuthority::Cluster,
        )
        .unwrap();
        let pin = pplx_space_snapshot_model::LocalArtifactId::new();
        stop_pinning_disk_artifact(&conn, &id, pin);
        let service = SandboxManagerService::new_with_options(
            conn,
            crate::service::SandboxManagerServiceOptions {
                sandbox_runtime_live: std::sync::Arc::new(|_| false),
                sandbox_rootfs_present: std::sync::Arc::new(|_| Ok(true)),
                ..crate::service::SandboxManagerServiceOptions::for_test()
            },
        );
        let mut request = materialize_stopped_request_for(&id);
        request.expected_local_artifact_id = Some(pin.to_string());
        if let Some(generation) = expected_generation {
            request.expected_policy_ref = cluster(
                EffectiveNetworkPolicyRefScope::Sandbox,
                &id,
                generation,
                &hash,
            );
        }

        let response = tokio::time::timeout(
            std::time::Duration::from_secs(20),
            service.start_sandbox(request, false),
        )
        .await
        .expect("a stopped target must not wait on a launch")
        .expect("the stopped row is materialized")
        .into_inner();

        let accepted = match expected_generation {
            Some(_) => cluster(EffectiveNetworkPolicyRefScope::Sandbox, &id, 5, &hash),
            None => String::new(),
        };
        assert_eq!(
            response.accepted_policy_ref, accepted,
            "{expected_generation:?}"
        );
    }
}

/// A stopped-target Start whose reference names a policy the sandbox no
/// longer holds is refused with the materialized row left as it was; the
/// retry with the current reference confirms the disk without staging again
/// and is answered with that reference.
#[tokio::test]
async fn a_refused_stopped_target_is_confirmed_with_the_current_reference() {
    let stored = policy("api.example.test");
    let hash = network_policy_hash(&stored);
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    insert_suspended_test_sandbox(&conn, &id);
    crate::db::set_pool_template(&conn, &id, None).unwrap();
    crate::db::set_network_policy_fields(&conn, &id, Some(&stored), 5, PolicyAuthority::Cluster)
        .unwrap();
    let pin = pplx_space_snapshot_model::LocalArtifactId::new();
    stop_pinning_disk_artifact(&conn, &id, pin);
    let service = SandboxManagerService::new_with_options(
        conn,
        crate::service::SandboxManagerServiceOptions {
            sandbox_runtime_live: std::sync::Arc::new(|_| false),
            sandbox_rootfs_present: std::sync::Arc::new(|_| Ok(true)),
            ..crate::service::SandboxManagerServiceOptions::for_test()
        },
    );
    let confirm = |reference: String| {
        let mut request = materialize_stopped_request_for(&id);
        request.expected_local_artifact_id = Some(pin.to_string());
        request.expected_policy_ref = reference;
        request
    };
    let before = service.lookup_sandbox(&id).unwrap();

    let refused = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        service.start_sandbox(
            confirm(cluster(
                EffectiveNetworkPolicyRefScope::Template,
                TEMPLATE,
                4,
                &network_policy_hash(&policy("default.example.test")),
            )),
            false,
        ),
    )
    .await
    .expect("a stopped target must not wait on a launch")
    .expect_err("the template default is no longer the sandbox's policy");

    assert!(
        pplx_space_sbx_mgr_client::is_policy_ref_mismatch(&refused),
        "{refused:?}"
    );
    let row = service.lookup_sandbox(&id).unwrap();
    assert_eq!(row.state, before.state);
    assert_eq!(
        row.current_local_artifact_id,
        before.current_local_artifact_id
    );
    let current = cluster(EffectiveNetworkPolicyRefScope::Sandbox, &id, 5, &hash);
    let response = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        service.start_sandbox(confirm(current.clone()), false),
    )
    .await
    .expect("a stopped target must not wait on a launch")
    .expect("the materialized disk is confirmed")
    .into_inner();
    assert_eq!(response.sandbox_id, id);
    assert_eq!(response.accepted_policy_ref, current);
    assert_eq!(service.lookup_sandbox(&id).unwrap().state, before.state);
}

/// A suspend-checkpoint Start that finds the sandbox already started with a
/// live runtime reattaches only when the reference passes, and then answers
/// the persisted one; a mismatch is refused instead of reattached.
#[tokio::test]
async fn a_guarded_checkpoint_reattach_answers_the_persisted_reference() {
    use crate::service::tests::service_tests::{
        insert_test_sandbox_with_runtime, service_with_runtime_probe,
    };
    let stored = policy("api.example.test");
    let hash = network_policy_hash(&stored);
    let other_hash = network_policy_hash(&policy("other.example.test"));
    // (expected generation, expected hash, reattaches)
    for (generation, expected_hash, reattaches) in [
        (5, &hash, true),
        (3, &hash, true),
        (5, &other_hash, false),
        (6, &hash, false),
    ] {
        let conn = crate::db::test_conn();
        let id = SandboxId::new().to_string();
        insert_test_sandbox_with_runtime(&conn, &id, SandboxState::Started);
        crate::db::set_network_policy_fields(
            &conn,
            &id,
            Some(&stored),
            5,
            PolicyAuthority::Cluster,
        )
        .unwrap();
        let service = service_with_runtime_probe(conn, true);
        let request = StartRequest {
            sandbox_id: id.clone(),
            checkpoint: Some(crate::service::create_support::SUSPEND_CHECKPOINT.to_owned()),
            expected_policy_ref: cluster(
                EffectiveNetworkPolicyRefScope::Sandbox,
                &id,
                generation,
                expected_hash,
            ),
            ..Default::default()
        };

        let result = service.start_sandbox(request, false).await;

        let case = format!(
            "generation {generation}, stored hash {}",
            *expected_hash == hash
        );
        if reattaches {
            let response = result.expect(&case).into_inner();
            assert_eq!(response.sandbox_id, id, "{case}");
            assert_eq!(
                response.accepted_policy_ref,
                cluster(EffectiveNetworkPolicyRefScope::Sandbox, &id, 5, &hash),
                "{case}"
            );
        } else {
            let error = result.expect_err(&case);
            assert!(
                pplx_space_sbx_mgr_client::is_policy_ref_mismatch(&error),
                "{case}: {error:?}"
            );
        }
        assert_eq!(
            service.lookup_sandbox(&id).unwrap().state,
            crate::state::SandboxStatus::from(SandboxState::Started),
            "{case}"
        );
    }
}

/// A checkpoint Start that reattached, but whose answer the caller lost, is
/// followed by a network policy update that moves the sandbox from its
/// template's default to an override. The same retry is then a mismatch and
/// leaves the sandbox started; a retry with the current reference reattaches
/// and is answered with it.
#[tokio::test]
async fn a_lost_reattach_answer_is_recovered_with_the_current_reference() {
    use crate::service::tests::service_tests::{
        insert_test_sandbox_with_runtime, service_with_runtime_probe,
    };
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    insert_test_sandbox_with_runtime(&conn, &id, SandboxState::Started);
    let service = service_with_runtime_probe(conn, true);
    let default = policy("default.example.test");
    seed_template_default(&service, &default, 4).await;
    let inherited = cluster(
        EffectiveNetworkPolicyRefScope::Template,
        TEMPLATE,
        4,
        &network_policy_hash(&default),
    );
    let reattach = |reference: &str| StartRequest {
        sandbox_id: id.clone(),
        checkpoint: Some(crate::service::create_support::SUSPEND_CHECKPOINT.to_owned()),
        expected_policy_ref: reference.to_owned(),
        ..Default::default()
    };
    let lost = service
        .start_sandbox(reattach(&inherited), false)
        .await
        .expect("the first retry reattaches")
        .into_inner();
    assert_eq!(lost.accepted_policy_ref, inherited);
    let current = policy("current.example.test");
    service
        .set_network_policy(crate::service::activation_support::internal_request(
            crate::proto::SetNetworkPolicyRequest {
                sandbox_id: id.clone(),
                policy: Some(pplx_space_net_common::proto::NetworkPolicyV1::from(
                    &current,
                )),
                policy_generation: 7,
                authority: pplx_space_net_common::proto::PolicyAuthority::Cluster as i32,
                sync_to_gateway: false,
                ..Default::default()
            },
        ))
        .await
        .expect("a started sandbox takes a network policy update");

    let refused = service
        .start_sandbox(reattach(&inherited), false)
        .await
        .expect_err("the template default is no longer the sandbox's policy");

    assert!(
        pplx_space_sbx_mgr_client::is_policy_ref_mismatch(&refused),
        "{refused:?}"
    );
    assert_eq!(
        service.lookup_sandbox(&id).unwrap().state,
        crate::state::SandboxStatus::from(SandboxState::Started)
    );
    let override_ref = cluster(
        EffectiveNetworkPolicyRefScope::Sandbox,
        &id,
        7,
        &network_policy_hash(&current),
    );
    let response = service
        .start_sandbox(reattach(&override_ref), false)
        .await
        .expect("the current reference reattaches")
        .into_inner();
    assert_eq!(response.sandbox_id, id);
    assert_eq!(response.accepted_policy_ref, override_ref);
    assert_eq!(
        service.lookup_sandbox(&id).unwrap().state,
        crate::state::SandboxStatus::from(SandboxState::Started)
    );
}

/// A guarded retry of an interrupted restore whose persisted policy is older
/// than the reference is refused and leaves the row as it was. A network
/// policy update still lands on the restoring row, and the same retry then
/// passes the check and goes on to restore staging, which keeps the row
/// restoring when it can't reach the snapshot.
#[tokio::test(start_paused = true)]
async fn a_refused_restoring_retry_reaches_restore_staging_once_the_policy_is_updated() {
    use crate::restore_operation::{RestoreOrigin, RestorePhase};
    use crate::service::tests::service_tests::{
        checkpoint_start_request, direct_route_identity_proto, insert_remote_restoring_sandbox,
        service_with_runtime_probe,
    };
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    insert_remote_restoring_sandbox(
        &conn,
        &id,
        &pplx_space_accounts::SandboxOwner::parse("user").unwrap(),
    );
    let saved = policy("saved.example.test");
    crate::db::set_network_policy_fields(&conn, &id, Some(&saved), 2, PolicyAuthority::Cluster)
        .unwrap();
    let service = service_with_runtime_probe(conn, false);
    let current = policy("current.example.test");
    let reference = cluster(
        EffectiveNetworkPolicyRefScope::Sandbox,
        &id,
        3,
        &network_policy_hash(&current),
    );
    let retry = || StartRequest {
        expected_policy_ref: reference.clone(),
        ..checkpoint_start_request(
            id.clone(),
            crate::service::create_support::SUSPEND_CHECKPOINT,
            Some(direct_route_identity_proto(1)),
        )
    };
    let before = service.lookup_sandbox(&id).unwrap();

    let refused = service
        .start_sandbox(retry(), false)
        .await
        .expect_err("an older persisted policy is a mismatch");

    assert!(
        pplx_space_sbx_mgr_client::is_policy_ref_mismatch(&refused),
        "{refused:?}"
    );
    let row = service.lookup_sandbox(&id).unwrap();
    assert_eq!(row.state, before.state);
    assert_eq!(row.restore_operation, before.restore_operation);
    service
        .set_network_policy(crate::service::activation_support::internal_request(
            crate::proto::SetNetworkPolicyRequest {
                sandbox_id: id.clone(),
                policy: Some(pplx_space_net_common::proto::NetworkPolicyV1::from(
                    &current,
                )),
                policy_generation: 3,
                authority: pplx_space_net_common::proto::PolicyAuthority::Cluster as i32,
                expected_policy_ref: reference.clone(),
                sync_to_gateway: false,
                ..Default::default()
            },
        ))
        .await
        .expect("a restoring row takes a network policy update");
    assert_eq!(
        service.lookup_sandbox(&id).unwrap().state,
        before.state,
        "the update leaves the restore where it was"
    );

    let error = service
        .start_sandbox(retry(), false)
        .await
        .expect_err("the test has no reachable snapshot to stage");

    assert_eq!(error.code(), tonic::Code::Unavailable, "{error:?}");
    assert!(
        error
            .message()
            .starts_with("resume interrupted cross-node restore staging failed"),
        "{error:?}"
    );
    let row = service.lookup_sandbox(&id).unwrap();
    assert_eq!(
        row.state,
        crate::state::SandboxStatus::from(SandboxState::Restoring)
    );
    let operation = row
        .restore_operation
        .as_ref()
        .expect("the restore stays persisted");
    assert_eq!(operation.origin(), RestoreOrigin::Remote);
    assert_eq!(operation.phase(), RestorePhase::ArtifactStaging);
}

/// The Start RPC without a reference is refused, marked for this sandbox,
/// when the stored cluster override has forward rules, except from Template
/// Manager for its own sandbox. A rule-free or local override, and a Start
/// from inside Sandbox Manager, aren't refused.
#[test]
fn an_unguarded_start_rpc_over_stored_forward_rules_is_refused() {
    if !crate::service::tests::enter_route_test_process(&[]) {
        return;
    }
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let rules = crate::service::host_control::tests::forward_rule_policy();
            let rule_free = policy("api.example.test");
            // (case, owner, override, from Template Manager, refused)
            let cases = [
                (
                    "forward rules",
                    "root@local",
                    Some((&rules, PolicyAuthority::Cluster)),
                    false,
                    true,
                ),
                (
                    "rule-free",
                    "root@local",
                    Some((&rule_free, PolicyAuthority::Cluster)),
                    false,
                    false,
                ),
                (
                    "local forward rules",
                    "root@local",
                    Some((&rules, PolicyAuthority::Local)),
                    false,
                    false,
                ),
                ("inherited", "root@local", None, false, false),
                (
                    "template manager",
                    "tmplmgr@local",
                    Some((&rules, PolicyAuthority::Cluster)),
                    true,
                    false,
                ),
            ];
            for (case, owner, stored, from_template_manager, refused) in cases {
                let conn = crate::db::test_conn();
                let id = insert_failed_sandbox(
                    &conn,
                    owner,
                    stored.map(|(policy, authority)| (policy, 2, authority)),
                );
                let service = crate::service::tests::service_tests::service_for_teardown_test(conn);
                let request = StartRequest {
                    sandbox_id: id.clone(),
                    ..Default::default()
                };
                let request = if from_template_manager {
                    crate::service::tests::service_tests::tmplmgr_request(request)
                } else {
                    crate::service::activation_support::internal_request(request)
                };

                let error = service
                    .start(request)
                    .await
                    .expect_err("a failed row never starts");

                if refused {
                    assert!(
                        pplx_space_sbx_mgr_client::is_unguarded_forward_rules_refusal(&error),
                        "{case}: {error:?}"
                    );
                    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{case}");
                } else {
                    assert!(passed_the_checks(&error), "{case}: {error:?}");
                }
                let internal = service
                    .start_sandbox(
                        StartRequest {
                            sandbox_id: id,
                            ..Default::default()
                        },
                        false,
                    )
                    .await
                    .expect_err("a failed row never starts");
                assert!(
                    passed_the_checks(&internal),
                    "{case} internal: {internal:?}"
                );
            }
        });
}

/// Once Sandbox Manager accepts forward rules an inheriting sandbox's
/// template default is read too; until then only a stored override is.
#[tokio::test(start_paused = true)]
async fn an_unguarded_start_reads_the_template_default_only_once_rules_are_accepted() {
    let rules = crate::service::host_control::tests::forward_rule_policy();
    let conn = crate::db::test_conn();
    let id = insert_failed_sandbox(&conn, "user", None);
    let service = SandboxManagerService::for_test(conn);
    seed_template_default(&service, &rules, 3).await;
    let sandbox = service.lookup_sandbox(&id).unwrap();

    service
        .refuse_unguarded_start_forward_rules(false, &sandbox)
        .await
        .expect("the default isn't read while rules aren't accepted");
    let refused = service
        .refuse_unguarded_start_forward_rules(true, &sandbox)
        .await
        .expect_err("the default has forward rules");
    assert!(
        pplx_space_sbx_mgr_client::is_unguarded_forward_rules_refusal(&refused),
        "{refused:?}"
    );
}

fn requiring(service: SandboxManagerService) -> SandboxManagerService {
    SandboxManagerService {
        requires_guarded_cluster_policy_writes: true,
        ..service
    }
}

/// While guarded cluster writes are required, the Start RPC without a
/// reference is refused, marked as needing one, when the sandbox's policy,
/// its override or else its template's default, is under cluster authority.
/// A local override, Template Manager's Start of its own sandbox, a Start
/// with a passing reference, a Start from inside Sandbox Manager and the
/// setting off all get past the check.
#[test]
fn an_unguarded_cluster_start_rpc_is_refused_while_guarded_writes_are_required() {
    if !crate::service::tests::enter_route_test_process(&[]) {
        return;
    }
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap()
        .block_on(async {
            let stored = policy("api.example.test");
            let default = policy("default.example.test");
            // (case, owner, override, from Template Manager, setting on, refused)
            let cases = [
                ("inheriting", "root@local", None, false, true, true),
                (
                    "cluster override",
                    "root@local",
                    Some(PolicyAuthority::Cluster),
                    false,
                    true,
                    true,
                ),
                (
                    "local override",
                    "root@local",
                    Some(PolicyAuthority::Local),
                    false,
                    true,
                    false,
                ),
                (
                    "template manager",
                    "tmplmgr@local",
                    Some(PolicyAuthority::Cluster),
                    true,
                    true,
                    false,
                ),
                ("setting off", "root@local", None, false, false, false),
            ];
            for (case, owner, stored_authority, from_template_manager, on, refused) in cases {
                let conn = crate::db::test_conn();
                let id = insert_failed_sandbox(
                    &conn,
                    owner,
                    stored_authority.map(|authority| (&stored, 2, authority)),
                );
                let service = crate::service::tests::service_tests::service_for_teardown_test(conn);
                let service = if on { requiring(service) } else { service };
                seed_template_default(&service, &default, 3).await;
                let request = StartRequest {
                    sandbox_id: id.clone(),
                    ..Default::default()
                };
                let request = if from_template_manager {
                    crate::service::tests::service_tests::tmplmgr_request(request)
                } else {
                    crate::service::activation_support::internal_request(request)
                };

                let error = service
                    .start(request)
                    .await
                    .expect_err("a failed row never starts");

                if refused {
                    assert!(
                        pplx_space_sbx_mgr_client::is_guarded_policy_write_required(&error),
                        "{case}: {error:?}"
                    );
                    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{case}");
                    assert!(
                        !pplx_space_sbx_mgr_client::is_policy_ref_mismatch(&error),
                        "{case}"
                    );
                } else {
                    assert!(passed_the_checks(&error), "{case}: {error:?}");
                }
                let internal = service
                    .start_sandbox(
                        StartRequest {
                            sandbox_id: id.clone(),
                            ..Default::default()
                        },
                        false,
                    )
                    .await
                    .expect_err("a failed row never starts");
                assert!(
                    passed_the_checks(&internal),
                    "{case} internal: {internal:?}"
                );
                if refused {
                    let reference = match stored_authority {
                        Some(_) => cluster(
                            EffectiveNetworkPolicyRefScope::Sandbox,
                            &id,
                            2,
                            &network_policy_hash(&stored),
                        ),
                        None => cluster(
                            EffectiveNetworkPolicyRefScope::Template,
                            TEMPLATE,
                            3,
                            &network_policy_hash(&default),
                        ),
                    };
                    let guarded = service
                        .start(crate::service::activation_support::internal_request(
                            StartRequest {
                                sandbox_id: id,
                                expected_policy_ref: reference,
                                ..Default::default()
                            },
                        ))
                        .await
                        .expect_err("a failed row never starts");
                    assert!(passed_the_checks(&guarded), "{case} guarded: {guarded:?}");
                }
            }
        });
}

/// A Start that restores an artifact as a new sandbox for a named owner,
/// over the row an earlier attempt materialized, is refused without a
/// reference before anything launches. The row stays as it was, so the same
/// Start with a reference gets past the check to its next step, and a Delete
/// hands the row to cleanup. The test starts from a present row:
/// materializing a missing one needs the cluster API's snapshot location, the
/// artifact download and node-manager's disk restore, which these unit
/// fixtures don't run end to end.
#[test]
fn an_unguarded_restore_as_new_start_is_refused_and_leaves_a_retryable_row() {
    if !crate::service::tests::enter_route_test_process(&[]) {
        return;
    }
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap()
        .block_on(async {
            let default = policy("default.example.test");
            let owner = format!("user:{}", uuid::Uuid::now_v7());
            let conn = crate::db::test_conn();
            let id = insert_sandbox_in(&conn, SandboxState::Stopped, &owner, None);
            let service =
                requiring(crate::service::tests::service_tests::service_for_teardown_test(conn));
            seed_template_default(&service, &default, 3).await;
            let source = SandboxId::new();
            let snapshot = pplx_space_snapshot_model::SnapshotId::new();
            let restore = |expected_policy_ref: String| StartRequest {
                sandbox_id: id.clone(),
                suspend_restore_storage_uri: Some(format!(
                    "s3://snapshots/suspend/{source}/{snapshot}?region=us-east-1"
                )),
                route_identity: Some(crate::proto::SpaceApiRouteIdentity {
                    execution_generation: Some(7),
                    ..Default::default()
                }),
                restore_artifact_as_new: Some(crate::proto::RestoreArtifactAsNewContext {
                    source_sandbox_id: source.to_string(),
                    artifact_snapshot_id: snapshot.to_string(),
                    target_owner: owner.clone(),
                    artifact_kind: crate::proto::ArtifactKind::Disk as i32,
                    ..Default::default()
                }),
                expected_policy_ref,
                ..Default::default()
            };
            let before = service.lookup_sandbox(&id).unwrap();

            let refused = service
                .start(crate::service::activation_support::internal_request(
                    restore(String::new()),
                ))
                .await
                .expect_err("a restore as new without a reference");
            assert!(
                pplx_space_sbx_mgr_client::is_guarded_policy_write_required(&refused),
                "{refused:?}"
            );
            let row = service.lookup_sandbox(&id).unwrap();
            assert_eq!(row.state, before.state);
            assert_eq!(row.user, before.user);
            assert!(row.network_policy_override.is_none());
            assert_eq!(
                row.network_policy_generation,
                before.network_policy_generation
            );

            let reference = cluster(
                EffectiveNetworkPolicyRefScope::Template,
                TEMPLATE,
                3,
                &network_policy_hash(&default),
            );
            // Past the check the restore asks Template Manager, which this
            // fixture doesn't run.
            let next = service
                .start(crate::service::activation_support::internal_request(
                    restore(reference),
                ))
                .await
                .expect_err("Template Manager isn't running");
            assert_eq!(next.code(), tonic::Code::Internal, "{next:?}");
            assert!(
                next.message()
                    .starts_with("cannot connect to template-manager: "),
                "{next:?}"
            );

            // A Delete is admitted and hands the row to durable cleanup. A
            // unit test has no node-manager to finish it with, so the row
            // waits for the cleanup pass.
            let cleanup = service
                .delete(crate::service::activation_support::internal_request(
                    crate::proto::DeleteRequest {
                        sandbox_id: id.clone(),
                        template_filter: None,
                        blocking: true,
                        discard_retained_filesystem_reason: None,
                    },
                ))
                .await
                .expect_err("a unit test has no node-manager");
            assert!(
                cleanup.message().contains("durable sandbox cleanup"),
                "{cleanup:?}"
            );
            service
                .lookup_sandbox(&id)
                .expect("the row waits for the cleanup pass");
        });
}

/// A pool member holds no policy until adoption, so the cluster check
/// passes it even over a cluster override that refuses the same row outside
/// the pool; an inheriting sandbox under a local default passes too.
#[tokio::test(start_paused = true)]
async fn the_cluster_start_check_reads_the_held_policy() {
    let conn = crate::db::test_conn();
    let id = insert_failed_sandbox(&conn, "root@local", None);
    let service = SandboxManagerService::for_test(conn);
    let local_default = EffectiveNetworkPolicy::new(
        policy("default.example.test"),
        0,
        PolicyAuthority::Local,
        true,
    );
    service
        .template_network_policies
        .get_or_fetch_with(TEMPLATE, move |_| async move { Ok(local_default) })
        .await
        .unwrap();
    let sandbox = service.lookup_sandbox(&id).unwrap();
    service
        .refuse_unguarded_cluster_start(&sandbox)
        .await
        .expect("a local default");

    let mut cluster_override = sandbox.clone();
    cluster_override.network_policy_override = Some(policy("override.example.test"));
    cluster_override.network_policy_generation = 2;
    cluster_override.network_policy_authority = PolicyAuthority::Cluster;
    let error = service
        .refuse_unguarded_cluster_start(&cluster_override)
        .await
        .expect_err("a cluster override outside the pool");
    assert!(
        pplx_space_sbx_mgr_client::is_guarded_policy_write_required(&error),
        "{error:?}"
    );
    let mut member = cluster_override;
    member.pool_template = Some(TEMPLATE.to_string());
    service
        .refuse_unguarded_cluster_start(&member)
        .await
        .expect("a pool member");
}

/// GuardedStart answers as Start does for a request with a reference, and
/// refuses one without a reference before anything runs. Only root and the
/// local operator role may send it.
#[test]
fn guarded_start_is_start_with_a_required_reference() {
    if !crate::service::tests::enter_route_test_process(&[]) {
        return;
    }
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            use crate::service::tests::service_tests::{
                node_api_trusted_lifecycle_request, node_ctl_request, service_for_teardown_test,
                tmplmgr_request,
            };
            use EffectiveNetworkPolicyRefScope::Sandbox;
            let stored = policy("api.example.test");
            let other_hash = network_policy_hash(&policy("other.example.test"));
            let conn = crate::db::test_conn();
            let id = insert_failed_sandbox(
                &conn,
                "root@local",
                Some((&stored, 5, PolicyAuthority::Cluster)),
            );
            let service = service_for_teardown_test(conn);
            let request = |reference: String| StartRequest {
                sandbox_id: id.clone(),
                expected_policy_ref: reference,
                ..Default::default()
            };
            let internal = crate::service::activation_support::internal_request;

            let matching = cluster(Sandbox, &id, 5, &network_policy_hash(&stored));
            let other = cluster(Sandbox, &id, 5, &other_hash);
            for reference in [matching.clone(), other] {
                let start = service
                    .start(internal(request(reference.clone())))
                    .await
                    .expect_err("a failed row never starts");
                let guarded = service
                    .guarded_start(internal(request(reference.clone())))
                    .await
                    .expect_err("a failed row never starts");
                assert_eq!(guarded.code(), start.code(), "{reference}");
                assert_eq!(guarded.message(), start.message(), "{reference}");
                assert_eq!(
                    pplx_space_sbx_mgr_client::is_policy_ref_mismatch(&guarded),
                    reference != matching,
                    "{reference}: {guarded:?}"
                );
            }

            // Start without a reference gets past every check; GuardedStart
            // refuses it first and leaves the row as it was.
            let row = || {
                let row = crate::db::get_sandbox(&service.db_conn().unwrap(), &id)
                    .unwrap()
                    .unwrap();
                (format!("{:?}", row.state), row.updated_at)
            };
            let before = row();
            let empty = service
                .guarded_start(internal(request(String::new())))
                .await
                .expect_err("GuardedStart requires a reference");
            assert_eq!(empty.code(), tonic::Code::InvalidArgument, "{empty:?}");
            assert_eq!(row(), before);
            let unguarded = service
                .start(internal(request(String::new())))
                .await
                .expect_err("a failed row never starts");
            assert!(passed_the_checks(&unguarded), "{unguarded:?}");

            for (caller, peer) in [
                (
                    "template manager",
                    tmplmgr_request(request(matching.clone())),
                ),
                ("node-ctl", node_ctl_request(request(matching.clone()))),
                (
                    "node-api",
                    node_api_trusted_lifecycle_request(request(matching.clone())),
                ),
            ] {
                let error = service
                    .guarded_start(peer)
                    .await
                    .expect_err("GuardedStart admits only root and the operator role");
                assert_eq!(error.code(), tonic::Code::PermissionDenied, "{caller}");
            }
        });
}
