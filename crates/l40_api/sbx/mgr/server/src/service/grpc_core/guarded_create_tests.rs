//! Create with an expected policy reference: the reference must name the
//! policy the request carries before Create inserts a row or adopts a donor.

use super::create_after_lookup_tests::{
    BUILD, Fixture, TEMPLATE, TemplateBuild, create_request, enter_isolated_test_process,
};
use super::*;
use crate::db::PolicyAuthority;
use crate::node_manager_transport::fake::FakeNodeManager;
use pplx_space_net_common::{
    EffectiveNetworkPolicyRef, EffectiveNetworkPolicyRefScope, NetworkPolicyV1, network_policy_hash,
};

fn policy(allowed: &str) -> NetworkPolicyV1 {
    serde_json::from_value(serde_json::json!({
        "version": "v1",
        "egress": {"default_action": "deny", "allow": [{"domain": allowed}]}
    }))
    .unwrap()
}

fn policy_proto(policy: &NetworkPolicyV1) -> pplx_space_net_common::proto::NetworkPolicyV1 {
    policy.into()
}

/// A Create the insert fence answers reached the row insert; any other
/// error is Create's own answer.
fn reached_insert(error: &Status) -> bool {
    error.message().contains("create fence refused row: ")
}

#[tokio::test]
async fn a_guarded_override_create_inserts_only_the_policy_its_reference_names() {
    if !enter_isolated_test_process() {
        return;
    }
    use EffectiveNetworkPolicyRefScope::{Sandbox, Template};
    let id = SandboxId::new().to_string();
    let requested = policy("api.example.test");
    let hash = network_policy_hash(&requested);
    let other_hash = network_policy_hash(&policy("other.example.test"));
    let cluster = |scope, owner: &str, generation, hash: &str| {
        EffectiveNetworkPolicyRef::cluster(scope, owner, generation, hash)
            .unwrap()
            .to_string()
    };
    let local = |scope, owner: &str, hash: &str| {
        EffectiveNetworkPolicyRef::local(scope, owner, hash)
            .unwrap()
            .to_string()
    };
    let other_id = SandboxId::new().to_string();
    // (case, authority, requested generation, reference, matches)
    let cases = [
        (
            "cluster",
            PolicyAuthority::Cluster,
            5,
            cluster(Sandbox, &id, 5, &hash),
            true,
        ),
        // A local override created at generation 0 is stored at 1; a local
        // reference carries no generation.
        (
            "local",
            PolicyAuthority::Local,
            0,
            local(Sandbox, &id, &hash),
            true,
        ),
        (
            "digest",
            PolicyAuthority::Cluster,
            5,
            cluster(Sandbox, &id, 5, &other_hash),
            false,
        ),
        (
            "generation",
            PolicyAuthority::Cluster,
            5,
            cluster(Sandbox, &id, 4, &hash),
            false,
        ),
        (
            "owner",
            PolicyAuthority::Cluster,
            5,
            cluster(Sandbox, &other_id, 5, &hash),
            false,
        ),
        (
            "scope",
            PolicyAuthority::Cluster,
            5,
            cluster(Template, &id, 5, &hash),
            false,
        ),
        (
            "authority",
            PolicyAuthority::Cluster,
            5,
            local(Sandbox, &id, &hash),
            false,
        ),
        (
            "no identity",
            PolicyAuthority::Cluster,
            5,
            "no-identity".to_owned(),
            false,
        ),
    ];
    for (case, authority, generation, reference, matches) in cases {
        let build = TemplateBuild::new();
        let fixture = Fixture::new(
            crate::db::test_conn(),
            build.resolver(BUILD),
            FakeNodeManager::default(),
        );

        let error = fixture
            .create(CreateRequest {
                sandbox_id: Some(id.clone()),
                network_policy: Some(policy_proto(&requested)),
                network_policy_authority: authority.as_proto_i32(),
                network_policy_generation: generation,
                expected_policy_ref: reference,
                ..create_request()
            })
            .await
            .unwrap_err();

        if matches {
            assert!(reached_insert(&error), "{case}: {error}");
        } else {
            assert_eq!(
                error.code(),
                tonic::Code::FailedPrecondition,
                "{case}: {error}"
            );
            assert!(
                pplx_space_sbx_mgr_client::is_policy_ref_mismatch(&error),
                "{case}: {error}"
            );
        }
        assert_eq!(fixture.row_count(), 0, "{case}");
        assert!(fixture.node_manager.calls().is_empty(), "{case}");
    }
}

/// A guarded Create's reference is checked from the request alone, before a
/// selected environment is resolved through node-manager.
#[tokio::test]
async fn a_guarded_environment_create_checks_its_reference_before_node_manager() {
    if !enter_isolated_test_process() {
        return;
    }
    let id = SandboxId::new().to_string();
    let reference = EffectiveNetworkPolicyRef::cluster(
        EffectiveNetworkPolicyRefScope::Sandbox,
        &id,
        5,
        network_policy_hash(&policy("other.example.test")),
    )
    .unwrap();
    let build = TemplateBuild::new();
    let fixture = Fixture::new(
        crate::db::test_conn(),
        build.resolver(BUILD),
        FakeNodeManager::default(),
    );

    let error = fixture
        .create(CreateRequest {
            template: String::new(),
            runtime: String::new(),
            environment: Some(crate::proto::EnvironmentCreateInput {
                reference: format!("sha256:{}", "00".repeat(32)),
                template: TEMPLATE.into(),
            }),
            sandbox_id: Some(id),
            network_policy: Some(policy_proto(&policy("api.example.test"))),
            network_policy_authority: PolicyAuthority::Cluster.as_proto_i32(),
            network_policy_generation: 5,
            expected_policy_ref: reference.to_string(),
            ..create_request()
        })
        .await
        .unwrap_err();

    assert!(
        pplx_space_sbx_mgr_client::is_policy_ref_mismatch(&error),
        "{error}"
    );
    assert!(fixture.node_manager.calls().is_empty());
    assert_eq!(fixture.row_count(), 0);
}

#[tokio::test]
async fn a_guarded_override_create_needs_a_sandbox_id() {
    if !enter_isolated_test_process() {
        return;
    }
    let build = TemplateBuild::new();
    let fixture = Fixture::new(
        crate::db::test_conn(),
        build.resolver(BUILD),
        FakeNodeManager::default(),
    );
    let requested = policy("api.example.test");
    let reference = EffectiveNetworkPolicyRef::cluster(
        EffectiveNetworkPolicyRefScope::Sandbox,
        SandboxId::new().to_string(),
        5,
        network_policy_hash(&requested),
    )
    .unwrap();

    let error = fixture
        .create(CreateRequest {
            network_policy: Some(policy_proto(&requested)),
            network_policy_authority: PolicyAuthority::Cluster.as_proto_i32(),
            network_policy_generation: 5,
            expected_policy_ref: reference.to_string(),
            ..create_request()
        })
        .await
        .unwrap_err();

    assert_eq!(error.code(), tonic::Code::InvalidArgument, "{error}");
    assert_eq!(fixture.row_count(), 0);
}

#[tokio::test]
async fn a_malformed_expected_policy_ref_is_invalid_before_template_lookup() {
    if !enter_isolated_test_process() {
        return;
    }
    let build = TemplateBuild::new();
    let fixture = Fixture::new(
        crate::db::test_conn(),
        build.resolver(BUILD),
        FakeNodeManager::default(),
    );

    let error = fixture
        .create(CreateRequest {
            sandbox_id: Some(SandboxId::new().to_string()),
            network_policy: Some(policy_proto(&policy("api.example.test"))),
            network_policy_authority: PolicyAuthority::Cluster.as_proto_i32(),
            network_policy_generation: 5,
            expected_policy_ref: "cluster:sandbox".into(),
            ..create_request()
        })
        .await
        .unwrap_err();

    assert_eq!(error.code(), tonic::Code::InvalidArgument, "{error}");
    assert!(error.message().contains("expected_policy_ref"), "{error}");
    assert!(fixture.templates.requests().is_empty());
}

/// A cluster override at generation 0 seeds the template's effective policy
/// below the sandbox's lineage, so a template-scope reference to that default
/// is compared by digest; a sandbox-scope reference at generation 0 names the
/// seed itself.
#[tokio::test]
async fn a_guarded_seed_create_is_checked_by_its_digest() {
    if !enter_isolated_test_process() {
        return;
    }
    use EffectiveNetworkPolicyRefScope::{Sandbox, Template};
    let id = SandboxId::new().to_string();
    let seed = policy("api.example.test");
    let hash = network_policy_hash(&seed);
    let other_hash = network_policy_hash(&policy("other.example.test"));
    let cluster = |scope, owner: &str, generation, hash: &str| {
        EffectiveNetworkPolicyRef::cluster(scope, owner, generation, hash)
            .unwrap()
            .to_string()
    };
    let cases = [
        (
            "template default",
            cluster(Template, TEMPLATE, 7, &hash),
            true,
        ),
        (
            "local template default",
            EffectiveNetworkPolicyRef::local(Template, TEMPLATE, &hash)
                .unwrap()
                .to_string(),
            true,
        ),
        ("sandbox seed", cluster(Sandbox, &id, 0, &hash), true),
        ("digest", cluster(Template, TEMPLATE, 7, &other_hash), false),
        (
            "template",
            cluster(Template, "other-template", 7, &hash),
            false,
        ),
    ];
    for (case, reference, matches) in cases {
        let build = TemplateBuild::new();
        let fixture = Fixture::new(
            crate::db::test_conn(),
            build.resolver(BUILD),
            FakeNodeManager::default(),
        );

        let error = fixture
            .create(CreateRequest {
                sandbox_id: Some(id.clone()),
                network_policy: Some(policy_proto(&seed)),
                network_policy_authority: PolicyAuthority::Cluster.as_proto_i32(),
                network_policy_generation: 0,
                expected_policy_ref: reference,
                ..create_request()
            })
            .await
            .unwrap_err();

        if matches {
            assert!(reached_insert(&error), "{case}: {error}");
        } else {
            assert_eq!(
                error.code(),
                tonic::Code::FailedPrecondition,
                "{case}: {error}"
            );
            assert!(
                pplx_space_sbx_mgr_client::is_policy_ref_mismatch(&error),
                "{case}: {error}"
            );
        }
        assert_eq!(fixture.row_count(), 0, "{case}");
    }
}

/// A resolver whose template serves `default` at cluster `generation`.
fn serving_default(
    build: &TemplateBuild,
    default: &NetworkPolicyV1,
    generation: u64,
) -> std::sync::Arc<crate::template_resolver::fake::FakeTemplateResolver> {
    let mut response = build.response(BUILD);
    response.network_policy = Some(policy_proto(default));
    response.network_policy_generation = generation;
    response.network_policy_authority = PolicyAuthority::Cluster.as_proto_i32();
    std::sync::Arc::new(crate::template_resolver::fake::FakeTemplateResolver::new(
        move || {
            let mut response = tonic::Response::new(response.clone());
            pplx_space_template_mgr_client::lookup_scope::TemplateLookupScope::LocalExecution
                .receipt(&mut response);
            Ok(response)
        },
    ))
}

/// An inheriting Create's reference names the template default it was sent
/// as its hint, as an inheriting SetNetworkPolicy's does.
#[tokio::test]
async fn a_guarded_inheriting_create_checks_its_reference_against_the_hint() {
    if !enter_isolated_test_process() {
        return;
    }
    use EffectiveNetworkPolicyRefScope::{Sandbox, Template};
    let default = policy("api.example.test");
    let hash = network_policy_hash(&default);
    let other_hash = network_policy_hash(&policy("other.example.test"));
    let cluster = |scope, owner: &str, generation, hash: &str| {
        EffectiveNetworkPolicyRef::cluster(scope, owner, generation, hash)
            .unwrap()
            .to_string()
    };
    let id = SandboxId::new().to_string();
    // (case, reference, outcome: None reaches the insert)
    let cases = [
        ("hint", cluster(Template, TEMPLATE, 3, &hash), None),
        (
            "digest",
            cluster(Template, TEMPLATE, 3, &other_hash),
            Some(tonic::Code::Unavailable),
        ),
        (
            "generation",
            cluster(Template, TEMPLATE, 2, &hash),
            Some(tonic::Code::Unavailable),
        ),
        (
            "template",
            cluster(Template, "other-template", 3, &hash),
            Some(tonic::Code::Unavailable),
        ),
        (
            "sandbox scope",
            cluster(Sandbox, &id, 3, &hash),
            Some(tonic::Code::Unavailable),
        ),
    ];
    for (case, reference, outcome) in cases {
        let build = TemplateBuild::new();
        let fixture = Fixture::new(
            crate::db::test_conn(),
            serving_default(&build, &default, 3),
            FakeNodeManager::default(),
        );

        let error = fixture
            .create(CreateRequest {
                sandbox_id: Some(id.clone()),
                template_network_policy: Some(policy_proto(&default)),
                template_network_policy_generation: 3,
                template_network_policy_authority: PolicyAuthority::Cluster.as_proto_i32(),
                expected_policy_ref: reference,
                ..create_request()
            })
            .await
            .unwrap_err();

        match outcome {
            None => assert!(reached_insert(&error), "{case}: {error}"),
            Some(code) => {
                assert_eq!(error.code(), code, "{case}: {error}");
                assert!(
                    pplx_space_sbx_mgr_client::is_template_policy_dependency(&error),
                    "{case}: {error}"
                );
            }
        }
        assert_eq!(fixture.row_count(), 0, "{case}");
        assert!(fixture.node_manager.calls().is_empty(), "{case}");
    }
}

#[tokio::test]
async fn a_guarded_inheriting_create_needs_a_template_hint() {
    if !enter_isolated_test_process() {
        return;
    }
    let default = policy("api.example.test");
    let build = TemplateBuild::new();
    let fixture = Fixture::new(
        crate::db::test_conn(),
        serving_default(&build, &default, 3),
        FakeNodeManager::default(),
    );
    let reference = EffectiveNetworkPolicyRef::cluster(
        EffectiveNetworkPolicyRefScope::Template,
        TEMPLATE,
        3,
        network_policy_hash(&default),
    )
    .unwrap();

    let error = fixture
        .create(CreateRequest {
            sandbox_id: Some(SandboxId::new().to_string()),
            expected_policy_ref: reference.to_string(),
            ..create_request()
        })
        .await
        .unwrap_err();

    assert_eq!(error.code(), tonic::Code::InvalidArgument, "{error}");
    assert_eq!(fixture.row_count(), 0);
}

/// Drop the insert fence so Create can finish, and give it a cache root.
fn unfenced(fixture: &mut Fixture) -> tempfile::TempDir {
    fixture
        .service
        .db_conn()
        .unwrap()
        .execute_batch("DROP TRIGGER create_after_lookup_insert_fence")
        .unwrap();
    let cache = tempfile::tempdir().unwrap();
    fixture.service.create_cache_dir = Some(cache.path().to_owned());
    cache
}

/// A guarded Create answers the reference of the policy the new sandbox
/// holds: its own override, the seed under its own ID, or the default
/// Template Manager serves, which may be newer than the hint. An unguarded
/// Create answers none.
#[tokio::test]
async fn a_guarded_create_answers_the_reference_of_the_policy_it_holds() {
    if !enter_isolated_test_process() {
        return;
    }
    use EffectiveNetworkPolicyRefScope::{Sandbox, Template};
    let requested = policy("api.example.test");
    let hash = network_policy_hash(&requested);
    let served = policy("served.example.test");
    let served_hash = network_policy_hash(&served);
    let cluster = |scope, owner: &str, generation, hash: &str| {
        EffectiveNetworkPolicyRef::cluster(scope, owner, generation, hash)
            .unwrap()
            .to_string()
    };
    struct Case {
        name: &'static str,
        request: CreateRequest,
        accepted: String,
    }
    let override_id = SandboxId::new().to_string();
    let seed_id = SandboxId::new().to_string();
    let inheriting_id = SandboxId::new().to_string();
    let unguarded_id = SandboxId::new().to_string();
    let cases = [
        Case {
            name: "override",
            request: CreateRequest {
                sandbox_id: Some(override_id.clone()),
                network_policy: Some(policy_proto(&requested)),
                network_policy_authority: PolicyAuthority::Cluster.as_proto_i32(),
                network_policy_generation: 5,
                expected_policy_ref: cluster(Sandbox, &override_id, 5, &hash),
                ..create_request()
            },
            accepted: cluster(Sandbox, &override_id, 5, &hash),
        },
        Case {
            name: "seed",
            request: CreateRequest {
                sandbox_id: Some(seed_id.clone()),
                network_policy: Some(policy_proto(&requested)),
                network_policy_authority: PolicyAuthority::Cluster.as_proto_i32(),
                network_policy_generation: 0,
                expected_policy_ref: cluster(Template, TEMPLATE, 2, &hash),
                ..create_request()
            },
            accepted: cluster(Sandbox, &seed_id, 0, &hash),
        },
        Case {
            name: "inheriting",
            request: CreateRequest {
                sandbox_id: Some(inheriting_id.clone()),
                template_network_policy: Some(policy_proto(&requested)),
                template_network_policy_generation: 3,
                template_network_policy_authority: PolicyAuthority::Cluster.as_proto_i32(),
                expected_policy_ref: cluster(Template, TEMPLATE, 3, &hash),
                ..create_request()
            },
            accepted: cluster(Template, TEMPLATE, 4, &served_hash),
        },
        Case {
            name: "unguarded",
            request: CreateRequest {
                sandbox_id: Some(unguarded_id.clone()),
                network_policy: Some(policy_proto(&requested)),
                network_policy_authority: PolicyAuthority::Cluster.as_proto_i32(),
                network_policy_generation: 5,
                ..create_request()
            },
            accepted: String::new(),
        },
    ];
    for case in cases {
        let build = TemplateBuild::new();
        let mut fixture = Fixture::new(
            crate::db::test_conn(),
            serving_default(&build, &served, 4),
            FakeNodeManager::default(),
        );
        let _cache = unfenced(&mut fixture);

        let created = fixture
            .create(CreateRequest {
                boot_mode: BootMode::Cold as i32,
                ..case.request
            })
            .await
            .unwrap_or_else(|error| panic!("{}: {error}", case.name));

        assert!(!created.reused_existing, "{}", case.name);
        assert_eq!(created.accepted_policy_ref, case.accepted, "{}", case.name);
    }
}

/// A guarded Create that reuses its requested sandbox writes no policy: it
/// answers the reference of the policy the sandbox already holds, and the
/// caller decides.
#[tokio::test]
async fn a_guarded_reuse_answers_the_existing_reference_and_writes_no_policy() {
    if !enter_isolated_test_process() {
        return;
    }
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    crate::db::seed_historical_lifecycle_rows(&conn, |conn| {
        super::create_after_lookup_tests::insert_created_row(
            conn,
            &id,
            SandboxState::Created,
            BUILD,
            &SandboxOwner::parse(super::create_after_lookup_tests::OWNER.to_owned()).unwrap(),
            None,
        );
    });
    let served = policy("served.example.test");
    let build = TemplateBuild::new();
    let fixture = Fixture::new(
        conn,
        serving_default(&build, &served, 4),
        FakeNodeManager::default(),
    );
    let before = fixture.row(&id).unwrap();
    let requested = policy("api.example.test");
    let reference = EffectiveNetworkPolicyRef::cluster(
        EffectiveNetworkPolicyRefScope::Sandbox,
        &id,
        5,
        network_policy_hash(&requested),
    )
    .unwrap();

    let created = fixture
        .create(CreateRequest {
            sandbox_id: Some(id.clone()),
            network_policy: Some(policy_proto(&requested)),
            network_policy_authority: PolicyAuthority::Cluster.as_proto_i32(),
            network_policy_generation: 5,
            expected_policy_ref: reference.to_string(),
            ..create_request()
        })
        .await
        .unwrap();

    assert!(created.reused_existing);
    assert_eq!(
        created.accepted_policy_ref,
        EffectiveNetworkPolicyRef::cluster(
            EffectiveNetworkPolicyRefScope::Template,
            TEMPLATE,
            4,
            network_policy_hash(&served),
        )
        .unwrap()
        .to_string()
    );
    let after = fixture.row(&id).unwrap();
    assert_eq!(
        after.network_policy_override,
        before.network_policy_override
    );
    assert_eq!(
        after.network_policy_generation,
        before.network_policy_generation
    );
    assert_eq!(
        after.network_policy_authority,
        before.network_policy_authority
    );
}

/// A guarded reuse answers the reference its sandbox holds when Create
/// answers, not the default the hint check read before Create waited for the
/// sandbox's wake lock.
#[tokio::test]
async fn a_guarded_reuse_answers_the_default_its_sandbox_holds_after_the_wake_lock() {
    if !enter_isolated_test_process() {
        return;
    }
    use EffectiveNetworkPolicyRefScope::Template;
    use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    // The row's lifecycle differs from the template's default, so the reuse
    // takes the wake lock to update it.
    crate::db::seed_historical_lifecycle_rows(&conn, |conn| {
        super::create_after_lookup_tests::insert_created_row(
            conn,
            &id,
            SandboxState::Created,
            BUILD,
            &SandboxOwner::parse(super::create_after_lookup_tests::OWNER.to_owned()).unwrap(),
            None,
        );
    });
    let hinted = policy("api.example.test");
    let advanced = policy("advanced.example.test");
    let build = TemplateBuild::new();
    let serving = |default: &NetworkPolicyV1, generation| {
        let mut response = build.response(BUILD);
        response.network_policy = Some(policy_proto(default));
        response.network_policy_generation = generation;
        response.network_policy_authority = PolicyAuthority::Cluster.as_proto_i32();
        response
    };
    let (before, after) = (serving(&hinted, 3), serving(&advanced, 4));
    let advance = std::sync::Arc::new(AtomicBool::new(false));
    let resolver =
        std::sync::Arc::new(crate::template_resolver::fake::FakeTemplateResolver::new({
            let advance = std::sync::Arc::clone(&advance);
            move || {
                let served = if advance.load(SeqCst) {
                    &after
                } else {
                    &before
                };
                let mut response = tonic::Response::new(served.clone());
                pplx_space_template_mgr_client::lookup_scope::TemplateLookupScope::LocalExecution
                    .receipt(&mut response);
                Ok(response)
            }
        }));
    let fixture = Fixture::new(
        conn,
        std::sync::Arc::clone(&resolver),
        FakeNodeManager::default(),
    );
    let reference = |generation, policy: &NetworkPolicyV1| {
        EffectiveNetworkPolicyRef::cluster(
            Template,
            TEMPLATE,
            generation,
            network_policy_hash(policy),
        )
        .unwrap()
        .to_string()
    };
    let wake_lock = fixture.service.auto_lifecycle.wake_lock(&id);
    let held = wake_lock.lock().await;

    let create = fixture.create(CreateRequest {
        sandbox_id: Some(id.clone()),
        template_network_policy: Some(policy_proto(&hinted)),
        template_network_policy_generation: 3,
        template_network_policy_authority: PolicyAuthority::Cluster.as_proto_i32(),
        expected_policy_ref: reference(3, &hinted),
        ..create_request()
    });
    tokio::pin!(create);
    // Drive Create through its hint check until it waits for the wake lock.
    for _ in 0..200 {
        let waiting = tokio::time::timeout(std::time::Duration::from_millis(10), &mut create)
            .await
            .is_err();
        if waiting && resolver.lookups().len() >= 2 {
            break;
        }
    }
    advance.store(true, SeqCst);
    fixture
        .service
        .template_network_policies
        .template_changed(TEMPLATE)
        .await;
    drop(held);
    let created = create.await.unwrap();

    assert!(created.reused_existing);
    assert_eq!(created.accepted_policy_ref, reference(4, &advanced));
}

/// A guarded Create whose answer can't be read after it committed still
/// queues the sandbox for node-state publication, and reports the error.
#[tokio::test]
async fn a_guarded_create_queues_publication_when_its_answer_fails() {
    if !enter_isolated_test_process() {
        return;
    }
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    crate::db::seed_historical_lifecycle_rows(&conn, |conn| {
        super::create_after_lookup_tests::insert_created_row(
            conn,
            &id,
            SandboxState::Created,
            BUILD,
            &SandboxOwner::parse(super::create_after_lookup_tests::OWNER.to_owned()).unwrap(),
            None,
        );
    });
    let build = TemplateBuild::new();
    let served = build.response(BUILD);
    // Create's template lookup is answered; the inherited default the reuse
    // answers with can't be read.
    let answered = std::sync::atomic::AtomicUsize::new(0);
    let resolver = std::sync::Arc::new(crate::template_resolver::fake::FakeTemplateResolver::new(
        move || {
            if answered.fetch_add(1, std::sync::atomic::Ordering::SeqCst) > 0 {
                return Err(crate::template_resolver::TemplateLookupError::Rpc(
                    Status::unavailable("template-manager is restarting"),
                ));
            }
            let mut response = tonic::Response::new(served.clone());
            pplx_space_template_mgr_client::lookup_scope::TemplateLookupScope::LocalExecution
                .receipt(&mut response);
            Ok(response)
        },
    ));
    let fixture = Fixture::new(conn, resolver, FakeNodeManager::default());
    let requested = policy("api.example.test");
    let reference = EffectiveNetworkPolicyRef::cluster(
        EffectiveNetworkPolicyRefScope::Sandbox,
        &id,
        5,
        network_policy_hash(&requested),
    )
    .unwrap();

    let result = fixture
        .create(CreateRequest {
            sandbox_id: Some(id.clone()),
            network_policy: Some(policy_proto(&requested)),
            network_policy_authority: PolicyAuthority::Cluster.as_proto_i32(),
            network_policy_generation: 5,
            expected_policy_ref: reference.to_string(),
            ..create_request()
        })
        .await;

    assert!(result.is_err(), "{result:?}");
    let dirty: Vec<String> =
        crate::db::list_node_dirty_refs(&fixture.service.db_conn().unwrap(), 100)
            .unwrap()
            .into_iter()
            .map(|row| row.element_value)
            .collect();
    assert!(dirty.contains(&id), "{dirty:?}");
}

/// A guarded Create refuses a cluster generation the store can't keep, as
/// SetNetworkPolicy does: the stored reference would name another
/// generation.
#[tokio::test]
async fn a_guarded_create_refuses_a_generation_the_store_cannot_keep() {
    if !enter_isolated_test_process() {
        return;
    }
    let id = SandboxId::new().to_string();
    let requested = policy("api.example.test");
    let generation = u64::try_from(i64::MAX).unwrap() + 1;
    let reference = EffectiveNetworkPolicyRef::cluster(
        EffectiveNetworkPolicyRefScope::Sandbox,
        &id,
        generation,
        network_policy_hash(&requested),
    )
    .unwrap();
    let build = TemplateBuild::new();
    let fixture = Fixture::new(
        crate::db::test_conn(),
        build.resolver(BUILD),
        FakeNodeManager::default(),
    );

    let error = fixture
        .create(CreateRequest {
            sandbox_id: Some(id),
            network_policy: Some(policy_proto(&requested)),
            network_policy_authority: PolicyAuthority::Cluster.as_proto_i32(),
            network_policy_generation: generation,
            expected_policy_ref: reference.to_string(),
            ..create_request()
        })
        .await
        .unwrap_err();

    assert_eq!(error.code(), tonic::Code::InvalidArgument, "{error}");
    assert!(error.message().contains("largest generation"), "{error}");
    assert_eq!(fixture.row_count(), 0);
}

/// An unguarded requested-ID retry reuses its sandbox without decoding the
/// override, which reuse never applies.
#[tokio::test]
async fn an_unguarded_reuse_does_not_decode_its_override() {
    if !enter_isolated_test_process() {
        return;
    }
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    crate::db::seed_historical_lifecycle_rows(&conn, |conn| {
        super::create_after_lookup_tests::insert_created_row(
            conn,
            &id,
            SandboxState::Created,
            BUILD,
            &SandboxOwner::parse(super::create_after_lookup_tests::OWNER.to_owned()).unwrap(),
            None,
        );
    });
    let build = TemplateBuild::new();
    let fixture = Fixture::new(conn, build.resolver(BUILD), FakeNodeManager::default());

    let created = fixture
        .create(CreateRequest {
            sandbox_id: Some(id.clone()),
            // No version: the policy doesn't decode.
            network_policy: Some(pplx_space_net_common::proto::NetworkPolicyV1::default()),
            network_policy_authority: PolicyAuthority::Cluster.as_proto_i32(),
            ..create_request()
        })
        .await
        .unwrap();

    assert!(created.reused_existing);
    assert_eq!(created.sandbox_id, id);
}

/// A guarded pool Create answers the reference its adoption accepted, which
/// names the default the adoption checked, even when Template Manager's
/// default advanced after Create checked the hint.
#[tokio::test]
async fn a_guarded_pool_create_answers_the_reference_its_adoption_accepted() {
    if !enter_isolated_test_process() {
        return;
    }
    use EffectiveNetworkPolicyRefScope::Template;
    let conn = crate::db::test_conn();
    let donor = super::create_after_lookup_tests::insert_pool_donor(&conn, BUILD);
    let hinted = policy("api.example.test");
    let advanced = policy("advanced.example.test");
    let build = TemplateBuild::new();
    let serving = |default: &NetworkPolicyV1, generation| {
        let mut response = build.response(BUILD);
        response.network_policy = Some(policy_proto(default));
        response.network_policy_generation = generation;
        response.network_policy_authority = PolicyAuthority::Cluster.as_proto_i32();
        response
    };
    let (before, after) = (serving(&hinted, 3), serving(&advanced, 4));
    // Create's template lookup and its hint check see the hinted default;
    // the adoption's hint check sees the advanced one.
    let answered = std::sync::atomic::AtomicUsize::new(0);
    let resolver = std::sync::Arc::new(crate::template_resolver::fake::FakeTemplateResolver::new(
        move || {
            let served = if answered.fetch_add(1, std::sync::atomic::Ordering::SeqCst) < 2 {
                &before
            } else {
                &after
            };
            let mut response = tonic::Response::new(served.clone());
            pplx_space_template_mgr_client::lookup_scope::TemplateLookupScope::LocalExecution
                .receipt(&mut response);
            Ok(response)
        },
    ));
    let fixture = Fixture::new(conn, resolver, FakeNodeManager::default());
    let reference = |generation, policy: &NetworkPolicyV1| {
        EffectiveNetworkPolicyRef::cluster(
            Template,
            TEMPLATE,
            generation,
            network_policy_hash(policy),
        )
        .unwrap()
        .to_string()
    };

    let created = fixture
        .create(CreateRequest {
            boot_mode: BootMode::Pool as i32,
            template_network_policy: Some(policy_proto(&hinted)),
            template_network_policy_generation: 3,
            template_network_policy_authority: PolicyAuthority::Cluster.as_proto_i32(),
            expected_policy_ref: reference(3, &hinted),
            ..create_request()
        })
        .await
        .unwrap();

    assert_eq!(created.sandbox_id, donor);
    assert_eq!(created.accepted_policy_ref, reference(4, &advanced));
}

/// Create's pool path hands the reference's digest to the adoption, which
/// checks the adopted policy against it before claiming a donor.
#[test]
fn a_guarded_pool_create_sends_its_reference_digest_to_adoption() {
    let default = policy("api.example.test");
    let reference = EffectiveNetworkPolicyRef::cluster(
        EffectiveNetworkPolicyRefScope::Template,
        TEMPLATE,
        3,
        network_policy_hash(&default),
    )
    .unwrap();
    for (case, reference, digest) in [
        ("guarded", Some(&reference), reference.sha256().unwrap()),
        ("unguarded", None, ""),
    ] {
        let adopt = super::pool_adoption_request(
            &create_request(),
            reference,
            TEMPLATE.to_owned(),
            super::create_after_lookup_tests::OWNER.to_owned(),
            crate::proto::AutoLifecyclePolicy::default(),
            PolicyAuthority::Cluster.as_proto_i32(),
            Some(BUILD.to_owned()),
        );

        assert_eq!(adopt.expected_policy_sha256, digest, "{case}");
    }
}
