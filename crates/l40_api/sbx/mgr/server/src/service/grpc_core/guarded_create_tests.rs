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
    serving_default_under(build, default, generation, PolicyAuthority::Cluster)
}

/// [`serving_default`], with the default under `authority`.
fn serving_default_under(
    build: &TemplateBuild,
    default: &NetworkPolicyV1,
    generation: u64,
    authority: PolicyAuthority,
) -> std::sync::Arc<crate::template_resolver::fake::FakeTemplateResolver> {
    let mut response = build.response(BUILD);
    response.network_policy = Some(policy_proto(default));
    response.network_policy_generation = generation;
    response.network_policy_authority = authority.as_proto_i32();
    std::sync::Arc::new(crate::template_resolver::fake::FakeTemplateResolver::new(
        move || {
            let mut response = tonic::Response::new(response.clone());
            pplx_space_template_mgr_client::lookup_scope::TemplateLookupScope::LocalExecution
                .receipt(&mut response);
            Ok(response)
        },
    ))
}

/// A resolver whose template serves `default` under each `(generation,
/// authority)` in turn, the last one from then on, with the count of
/// lookups answered.
fn serving_default_in_turn(
    build: &TemplateBuild,
    default: &NetworkPolicyV1,
    served: Vec<(u64, PolicyAuthority)>,
) -> (
    std::sync::Arc<crate::template_resolver::fake::FakeTemplateResolver>,
    std::sync::Arc<std::sync::atomic::AtomicUsize>,
) {
    let responses: Vec<_> = served
        .into_iter()
        .map(|(generation, authority)| {
            let mut response = build.response(BUILD);
            response.network_policy = Some(policy_proto(default));
            response.network_policy_generation = generation;
            response.network_policy_authority = authority.as_proto_i32();
            response
        })
        .collect();
    let answered = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counter = answered.clone();
    let resolver = std::sync::Arc::new(crate::template_resolver::fake::FakeTemplateResolver::new(
        move || {
            let turn = counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let served = &responses[turn.min(responses.len() - 1)];
            let mut response = tonic::Response::new(served.clone());
            pplx_space_template_mgr_client::lookup_scope::TemplateLookupScope::LocalExecution
                .receipt(&mut response);
            Ok(response)
        },
    ));
    (resolver, answered)
}

fn assert_local_default_refusal(case: &str, error: &tonic::Status) {
    assert_eq!(
        error.code(),
        tonic::Code::FailedPrecondition,
        "{case}: {error}"
    );
    assert_eq!(
        error.message(),
        crate::service::network_policy::LOCAL_TEMPLATE_DEFAULT,
        "{case}"
    );
    assert!(
        !pplx_space_sbx_mgr_client::is_policy_ref_mismatch(error),
        "{case}: {error}"
    );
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

/// A guarded inheriting Create is refused when the template default on
/// this node is under local authority and its hint is a cluster policy:
/// the sandbox would hold the local default, which its reference doesn't
/// name. The refusal has its own message and no mismatch marker, and comes
/// before any row, claim, artifact admission or execution selection. With
/// an explicit environment, the environment preflight still calls
/// node-manager first, as for every Create; these requests name none, so
/// node-manager is not called. An unguarded Create, a cluster default, and a
/// local hint equal to the local default are unchanged.
#[tokio::test]
async fn a_guarded_inheriting_create_is_refused_under_a_local_template_default() {
    if !enter_isolated_test_process() {
        return;
    }
    use EffectiveNetworkPolicyRefScope::Template;
    use PolicyAuthority::{Cluster, Local};
    let default = policy("api.example.test");
    let hash = network_policy_hash(&default);
    let cluster_ref = EffectiveNetworkPolicyRef::cluster(Template, TEMPLATE, 3, &hash)
        .unwrap()
        .to_string();
    let local_ref = EffectiveNetworkPolicyRef::local(Template, TEMPLATE, &hash)
        .unwrap()
        .to_string();
    // (case, served default's authority, hint's authority and generation,
    // reference, refused)
    let cases = [
        (
            "guarded, local default",
            Local,
            (Cluster, 3),
            cluster_ref.clone(),
            true,
        ),
        (
            "unguarded, local default",
            Local,
            (Cluster, 3),
            String::new(),
            false,
        ),
        (
            "guarded, cluster default",
            Cluster,
            (Cluster, 3),
            cluster_ref,
            false,
        ),
        (
            "guarded, equal local hint",
            Local,
            (Local, 0),
            local_ref,
            false,
        ),
    ];
    for (case, served, (hint_authority, hint_generation), reference, refused) in cases {
        let build = TemplateBuild::new();
        let served_generation = if served == Local { 0 } else { 3 };
        let fixture = Fixture::new(
            crate::db::test_conn(),
            serving_default_under(&build, &default, served_generation, served),
            FakeNodeManager::default(),
        );

        let error = fixture
            .create(CreateRequest {
                sandbox_id: Some(SandboxId::new().to_string()),
                template_network_policy: Some(policy_proto(&default)),
                template_network_policy_generation: hint_generation,
                template_network_policy_authority: hint_authority.as_proto_i32(),
                expected_policy_ref: reference,
                ..create_request()
            })
            .await
            .unwrap_err();

        if refused {
            assert_eq!(
                error.code(),
                tonic::Code::FailedPrecondition,
                "{case}: {error}"
            );
            assert_eq!(
                error.message(),
                crate::service::network_policy::LOCAL_TEMPLATE_DEFAULT,
                "{case}"
            );
            assert!(
                !pplx_space_sbx_mgr_client::is_policy_ref_mismatch(&error),
                "{case}: {error}"
            );
        } else {
            assert!(reached_insert(&error), "{case}: {error}");
        }
        assert_eq!(fixture.row_count(), 0, "{case}");
        assert!(fixture.node_manager.calls().is_empty(), "{case}");
    }
}

/// A cold guarded Create is refused when either read of the template
/// default is under local authority: the one resolved with the template,
/// whose authority its row would store, or the later one its hint was
/// checked against, whichever order the two are seen in.
#[tokio::test]
async fn a_guarded_create_is_refused_when_the_default_it_would_store_is_local() {
    if !enter_isolated_test_process() {
        return;
    }
    use PolicyAuthority::{Cluster, Local};
    let default = policy("api.example.test");
    // (case, the template lookup's default, then the hint check's)
    let cases = [
        ("stored local", vec![(0, Local), (3, Cluster)]),
        ("checked local", vec![(3, Cluster), (0, Local)]),
    ];
    for (case, served) in cases {
        let build = TemplateBuild::new();
        let (resolver, answered) = serving_default_in_turn(&build, &default, served);
        let fixture = Fixture::new(crate::db::test_conn(), resolver, FakeNodeManager::default());

        let error = fixture
            .create(CreateRequest {
                sandbox_id: Some(SandboxId::new().to_string()),
                ..guarded_cluster_hint_request(&default)
            })
            .await
            .unwrap_err();

        assert_local_default_refusal(case, &error);
        assert_eq!(
            answered.load(std::sync::atomic::Ordering::SeqCst),
            2,
            "{case}"
        );
        assert_eq!(fixture.row_count(), 0, "{case}");
        assert!(fixture.node_manager.calls().is_empty(), "{case}");
    }
}

/// A guarded inheriting Create with a cluster hint, naming generation 3.
fn guarded_cluster_hint_request(default: &NetworkPolicyV1) -> CreateRequest {
    CreateRequest {
        template_network_policy: Some(policy_proto(default)),
        template_network_policy_generation: 3,
        template_network_policy_authority: PolicyAuthority::Cluster.as_proto_i32(),
        expected_policy_ref: EffectiveNetworkPolicyRef::cluster(
            EffectiveNetworkPolicyRefScope::Template,
            TEMPLATE,
            3,
            network_policy_hash(default),
        )
        .unwrap()
        .to_string(),
        ..create_request()
    }
}

/// A guarded pool Create under a local template default is refused before
/// the adoption runs when Create's own reads see the local default, and by
/// the adoption, before any donor is claimed, when only the adoption's
/// read does. The donor stays in the pool either way.
#[tokio::test]
async fn a_guarded_pool_create_is_refused_under_a_local_template_default() {
    if !enter_isolated_test_process() {
        return;
    }
    use PolicyAuthority::{Cluster, Local};
    let default = policy("api.example.test");
    // (case, defaults served in turn, lookups answered)
    let cases = [
        ("create sees it", vec![(0, Local)], 2),
        (
            "adoption sees it",
            vec![(3, Cluster), (3, Cluster), (0, Local)],
            3,
        ),
    ];
    for (case, served, lookups) in cases {
        let conn = crate::db::test_conn();
        let donor = super::create_after_lookup_tests::insert_pool_donor(&conn, BUILD);
        let build = TemplateBuild::new();
        let (resolver, answered) = serving_default_in_turn(&build, &default, served);
        let fixture = Fixture::new(conn, resolver, FakeNodeManager::default());

        let error = fixture
            .create(CreateRequest {
                boot_mode: BootMode::Pool as i32,
                ..guarded_cluster_hint_request(&default)
            })
            .await
            .unwrap_err();

        assert_local_default_refusal(case, &error);
        assert_eq!(
            answered.load(std::sync::atomic::Ordering::SeqCst),
            lookups,
            "{case}"
        );
        assert_eq!(fixture.row_count(), 1, "{case}");
        let row = fixture.row(&donor).unwrap();
        assert_eq!(row.pool_template.as_deref(), Some(TEMPLATE), "{case}");
        assert!(fixture.node_manager.calls().is_empty(), "{case}");
    }
}

/// A guarded inheriting pool Create under a cluster default skips a donor
/// stored under local authority, which would keep that authority once
/// adopted, and creates without the pool.
#[tokio::test]
async fn a_guarded_pool_create_skips_a_donor_stored_under_local_authority() {
    if !enter_isolated_test_process() {
        return;
    }
    let default = policy("api.example.test");
    let conn = crate::db::test_conn();
    let donor = super::create_after_lookup_tests::insert_pool_donor(&conn, BUILD);
    conn.execute(
        "UPDATE sandboxes SET network_policy_authority = 'local' WHERE id = ?1",
        [&donor],
    )
    .unwrap();
    let build = TemplateBuild::new();
    let fixture = Fixture::new(
        conn,
        serving_default(&build, &default, 3),
        FakeNodeManager::default(),
    );

    let error = fixture
        .create(CreateRequest {
            boot_mode: BootMode::Pool as i32,
            ..guarded_cluster_hint_request(&default)
        })
        .await
        .unwrap_err();

    assert!(reached_insert(&error), "{error}");
    assert_eq!(
        fixture.row(&donor).unwrap().pool_template.as_deref(),
        Some(TEMPLATE)
    );
}

/// A guarded inheriting pool Create under a cluster default finds a donor
/// stored under cluster authority behind a full scan's worth of older donors
/// stored under local authority, and adopts it; the others stay pooled.
#[tokio::test]
async fn a_guarded_pool_create_finds_a_cluster_donor_behind_a_page_of_local_ones() {
    if !enter_isolated_test_process() {
        return;
    }
    let default = policy("api.example.test");
    let conn = crate::db::test_conn();
    let older: Vec<String> = (0..crate::service::grpc_pool_wait_clone::POOL_DONOR_SCAN_LIMIT)
        .map(|_| {
            let donor = super::create_after_lookup_tests::insert_pool_donor(&conn, BUILD);
            conn.execute(
                "UPDATE sandboxes
                 SET network_policy_authority = 'local',
                     created_at = '2026-01-01T00:00:00Z'
                 WHERE id = ?1",
                [&donor],
            )
            .unwrap();
            donor
        })
        .collect();
    let cluster = super::create_after_lookup_tests::insert_pool_donor(&conn, BUILD);
    conn.execute(
        "UPDATE sandboxes SET created_at = '2026-01-02T00:00:00Z' WHERE id = ?1",
        [&cluster],
    )
    .unwrap();
    let build = TemplateBuild::new();
    let fixture = Fixture::new(
        conn,
        serving_default(&build, &default, 3),
        FakeNodeManager::default(),
    );

    let created = fixture
        .create(CreateRequest {
            boot_mode: BootMode::Pool as i32,
            ..guarded_cluster_hint_request(&default)
        })
        .await
        .unwrap();

    assert_eq!(created.sandbox_id, cluster);
    assert_eq!(created.boot_mode_used, BootMode::Pool as i32);
    for donor in &older {
        let row = fixture.row(donor).unwrap();
        assert_eq!(row.pool_template.as_deref(), Some(TEMPLATE), "{donor}");
        assert_eq!(row.network_policy_authority, PolicyAuthority::Local);
    }
}

/// A donor selected by a guarded inheriting pool Create, and written under
/// local authority while its execution is admitted, is not claimed: it keeps
/// its pool membership and Create goes on without the pool.
#[tokio::test]
async fn a_guarded_pool_create_leaves_a_donor_written_local_after_selection() {
    use super::create_environment_tests::{UPGRADE, bound, bound_template, definition};
    use pplx_space_node_mgr_client::proto::{
        ResolveExecutionEnvironmentRequest, ResolveExecutionEnvironmentResponse,
    };
    if !enter_isolated_test_process() {
        return;
    }
    let default = policy("api.example.test");
    let upgrade = definition(UPGRADE);
    let conn = crate::db::test_conn();
    let donor = super::create_after_lookup_tests::insert_pool_donor(&conn, BUILD);
    crate::db::upsert_sandbox_execution_metadata(&conn, &donor, &bound(&upgrade)).unwrap();
    // The node admits the donor's execution after the donor is written under
    // local authority, as a SetNetworkPolicy without a gateway sync does.
    let db = std::sync::Arc::new(std::sync::OnceLock::<crate::db::SharedConnection>::new());
    let admitted = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let node = {
        let (db, admitted, donor) = (db.clone(), admitted.clone(), donor.clone());
        let response = ResolveExecutionEnvironmentResponse {
            accepted_selection: 0,
            definition: Some((&upgrade).into()),
            execution: Some((&bound(&upgrade)).into()),
        };
        FakeNodeManager::default().unary(
            "ResolveExecutionEnvironment",
            move |_: ResolveExecutionEnvironmentRequest| {
                db.get()
                    .unwrap()
                    .lock()
                    .unwrap()
                    .execute(
                        "UPDATE sandboxes SET network_policy_authority = 'local' WHERE id = ?1",
                        [&donor],
                    )
                    .unwrap();
                admitted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(response.clone())
            },
        )
    };
    // The template names E0, which needs no admission on the cold path.
    let build = bound_template(&bound(&definition("e0")));
    let fixture = Fixture::new(conn, serving_default(&build, &default, 3), node);
    assert!(db.set(fixture.service.db.clone()).is_ok());

    let error = fixture
        .create(CreateRequest {
            boot_mode: BootMode::Pool as i32,
            ..guarded_cluster_hint_request(&default)
        })
        .await
        .unwrap_err();

    assert!(reached_insert(&error), "{error}");
    assert_eq!(admitted.load(std::sync::atomic::Ordering::SeqCst), 1);
    let row = fixture.row(&donor).unwrap();
    assert_eq!(row.pool_template.as_deref(), Some(TEMPLATE));
    assert_eq!(row.network_policy_authority, PolicyAuthority::Local);
    assert_eq!(
        row.user.as_str(),
        pplx_space_accounts::TEMPLATE_MANAGER_SANDBOX_OWNER.as_str()
    );
}

/// A guarded inheriting Create that reuses its requested sandbox under a
/// local template default is compared by the policy the sandbox holds, as
/// any reuse is, rather than refused for the node's default.
#[tokio::test]
async fn a_guarded_reuse_under_a_local_template_default_is_compared_not_refused() {
    if !enter_isolated_test_process() {
        return;
    }
    let default = policy("api.example.test");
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
    let fixture = Fixture::new(
        conn,
        serving_default_under(&build, &default, 0, PolicyAuthority::Local),
        FakeNodeManager::default(),
    );
    let reference = EffectiveNetworkPolicyRef::cluster(
        EffectiveNetworkPolicyRefScope::Template,
        TEMPLATE,
        3,
        network_policy_hash(&default),
    )
    .unwrap()
    .to_string();

    let error = fixture
        .create(CreateRequest {
            sandbox_id: Some(id),
            template_network_policy: Some(policy_proto(&default)),
            template_network_policy_generation: 3,
            template_network_policy_authority: PolicyAuthority::Cluster.as_proto_i32(),
            expected_policy_ref: reference,
            ..create_request()
        })
        .await
        .expect_err("the held local default doesn't match a cluster reference");

    assert!(
        pplx_space_sbx_mgr_client::is_policy_ref_mismatch(&error),
        "{error}"
    );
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

/// A guarded Create that reuses its requested sandbox writes no policy. Its
/// reference is compared with the policy the sandbox holds, as a Start's is:
/// an equal reference, an earlier generation of the same policy, or the
/// template default a generation-0 seed holds is accepted and answered with
/// the reference the sandbox holds. Any other is refused with the mismatch
/// marker before the reuse writes anything, its lifecycle update included.
/// A reuse without a reference isn't compared.
#[tokio::test]
async fn a_guarded_reuse_compares_its_reference_with_the_policy_it_holds() {
    if !enter_isolated_test_process() {
        return;
    }
    use EffectiveNetworkPolicyRefScope::{Sandbox, Template};
    let held = policy("held.example.test");
    let other = policy("other.example.test");
    let served = policy("served.example.test");
    let cluster = |scope, owner: &str, generation, policy: &NetworkPolicyV1| {
        EffectiveNetworkPolicyRef::cluster(scope, owner, generation, network_policy_hash(policy))
            .unwrap()
            .to_string()
    };
    // `held` is the reused row's override and generation, or none to inherit
    // the served default. `sent` is the request's override and generation,
    // or none to send the served default as the template hint. `reference`
    // names a scope, a policy and a generation, or is none for an unguarded
    // reuse.
    type Policy<'a> = Option<(&'a NetworkPolicyV1, u64)>;
    struct Case<'a> {
        name: &'static str,
        held: Policy<'a>,
        sent: Policy<'a>,
        reference: Option<(EffectiveNetworkPolicyRefScope, &'a NetworkPolicyV1, u64)>,
        accepted: bool,
    }
    let cases = [
        Case {
            name: "equal override",
            held: Some((&held, 5)),
            sent: Some((&held, 5)),
            reference: Some((Sandbox, &held, 5)),
            accepted: true,
        },
        Case {
            name: "earlier generation of the override",
            held: Some((&held, 5)),
            sent: Some((&other, 3)),
            reference: Some((Sandbox, &other, 3)),
            accepted: true,
        },
        Case {
            name: "later generation than the override",
            held: Some((&held, 5)),
            sent: Some((&other, 7)),
            reference: Some((Sandbox, &other, 7)),
            accepted: false,
        },
        Case {
            name: "equal inherited default",
            held: None,
            sent: None,
            reference: Some((Template, &served, 4)),
            accepted: true,
        },
        Case {
            name: "override reference to an inheriting sandbox",
            held: None,
            sent: Some((&other, 5)),
            reference: Some((Sandbox, &other, 5)),
            accepted: false,
        },
        Case {
            name: "default reference to a sandbox with an override",
            held: Some((&held, 5)),
            sent: None,
            reference: Some((Template, &served, 4)),
            accepted: false,
        },
        Case {
            name: "seed of the default",
            held: Some((&held, 0)),
            sent: Some((&held, 0)),
            reference: Some((Template, &held, 2)),
            accepted: true,
        },
        Case {
            name: "unguarded",
            held: Some((&held, 5)),
            sent: Some((&other, 7)),
            reference: None,
            accepted: true,
        },
    ];
    for case in cases {
        let conn = crate::db::test_conn();
        let id = SandboxId::new().to_string();
        // The row's lifecycle differs from the template's default, so an
        // accepted reuse updates it.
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
        if let Some((policy, generation)) = case.held {
            crate::db::set_network_policy_fields(
                &conn,
                &id,
                Some(policy),
                generation,
                PolicyAuthority::Cluster,
            )
            .unwrap();
        }
        let build = TemplateBuild::new();
        let mut fixture = Fixture::new(
            conn,
            serving_default(&build, &served, 4),
            FakeNodeManager::default(),
        );
        let refresh =
            crate::service::policy_refresh::test_support::Recorder::answering(Some(Ok(())));
        fixture.service.policy_refresh = refresh.refresh(tokio_util::task::TaskTracker::new());
        let before = fixture.row(&id).unwrap();
        let expected_policy_ref = case
            .reference
            .map(|(scope, named, generation)| {
                let owner = if scope == Sandbox {
                    id.as_str()
                } else {
                    TEMPLATE
                };
                cluster(scope, owner, generation, named)
            })
            .unwrap_or_default();
        let request = match case.sent {
            Some((sent, generation)) => CreateRequest {
                sandbox_id: Some(id.clone()),
                network_policy: Some(policy_proto(sent)),
                network_policy_authority: PolicyAuthority::Cluster.as_proto_i32(),
                network_policy_generation: generation,
                expected_policy_ref,
                ..create_request()
            },
            None => CreateRequest {
                sandbox_id: Some(id.clone()),
                template_network_policy: Some(policy_proto(&served)),
                template_network_policy_generation: 4,
                template_network_policy_authority: PolicyAuthority::Cluster.as_proto_i32(),
                expected_policy_ref,
                ..create_request()
            },
        };
        let guarded = !request.expected_policy_ref.is_empty();

        let result = fixture.create(request).await;

        let after = fixture.row(&id).unwrap();
        assert_eq!(
            (
                &after.network_policy_override,
                after.network_policy_generation,
                after.network_policy_authority,
            ),
            (
                &before.network_policy_override,
                before.network_policy_generation,
                before.network_policy_authority,
            ),
            "{}: a reuse writes no policy",
            case.name
        );
        // Only a mismatch asks node-ctl to refresh the sandbox's policy.
        let refreshed = if case.accepted {
            Vec::new()
        } else {
            vec![id.parse::<SandboxId>().unwrap()]
        };
        assert_eq!(refresh.sent(), refreshed, "{}", case.name);
        if case.accepted {
            let created = result.unwrap_or_else(|error| panic!("{}: {error}", case.name));
            assert!(created.reused_existing, "{}", case.name);
            let holds = match case.held {
                Some((policy, generation)) => cluster(Sandbox, &id, generation, policy),
                None => cluster(Template, TEMPLATE, 4, &served),
            };
            let answer = if guarded { holds } else { String::new() };
            assert_eq!(created.accepted_policy_ref, answer, "{}", case.name);
            assert_ne!(after.auto_lifecycle, before.auto_lifecycle, "{}", case.name);
        } else {
            let error = result.expect_err(case.name);
            assert_eq!(
                error.code(),
                tonic::Code::FailedPrecondition,
                "{}",
                case.name
            );
            assert!(
                pplx_space_sbx_mgr_client::is_policy_ref_mismatch(&error),
                "{}: {error}",
                case.name
            );
            assert!(
                error.message().contains("the sandbox's network policy"),
                "{}: refused by the reuse, not the request: {error}",
                case.name
            );
            assert_eq!(after.auto_lifecycle, before.auto_lifecycle, "{}", case.name);
        }
    }
}

/// A guarded reuse of a sandbox whose override is under local authority
/// sends no refresh on a mismatch: the row is stored under local authority,
/// so a cluster write doesn't change it.
#[tokio::test]
async fn a_reuse_mismatch_of_a_local_policy_asks_for_no_refresh() {
    if !enter_isolated_test_process() {
        return;
    }
    let held = policy("held.example.test");
    let other = policy("other.example.test");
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
    crate::db::set_network_policy_fields(&conn, &id, Some(&held), 1, PolicyAuthority::Local)
        .unwrap();
    let build = TemplateBuild::new();
    let mut fixture = Fixture::new(
        conn,
        serving_default(&build, &held, 4),
        FakeNodeManager::default(),
    );
    let refresh = crate::service::policy_refresh::test_support::Recorder::answering(Some(Ok(())));
    fixture.service.policy_refresh = refresh.refresh(tokio_util::task::TaskTracker::new());
    let reference = EffectiveNetworkPolicyRef::local(
        EffectiveNetworkPolicyRefScope::Sandbox,
        &id,
        network_policy_hash(&other),
    )
    .unwrap()
    .to_string();

    let error = fixture
        .create(CreateRequest {
            sandbox_id: Some(id.clone()),
            network_policy: Some(policy_proto(&other)),
            network_policy_authority: PolicyAuthority::Local.as_proto_i32(),
            network_policy_generation: 1,
            expected_policy_ref: reference,
            ..create_request()
        })
        .await
        .expect_err("another local policy is a mismatch");

    assert!(
        pplx_space_sbx_mgr_client::is_policy_ref_mismatch(&error),
        "{error}"
    );
    assert!(refresh.sent().is_empty());
}

/// A guarded reuse of an inheriting sandbox can wait on Template Manager
/// for the default it compares with. The sandbox's artifact lock is free
/// while it waits, and the reuse still answers the comparison.
#[tokio::test]
async fn a_guarded_reuse_does_not_hold_the_artifact_lock_across_its_template_lookup() {
    if !enter_isolated_test_process() {
        return;
    }
    use crate::template_resolver::fake::{FakeTemplateResolver, PolicyReadGate};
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
    let mut response = build.response(BUILD);
    response.network_policy = Some(policy_proto(&served));
    response.network_policy_generation = 4;
    response.network_policy_authority = PolicyAuthority::Cluster.as_proto_i32();
    let gate = std::sync::Arc::new(PolicyReadGate::default());
    let resolver = std::sync::Arc::new(
        FakeTemplateResolver::new(move || {
            let mut response = tonic::Response::new(response.clone());
            pplx_space_template_mgr_client::lookup_scope::TemplateLookupScope::LocalExecution
                .receipt(&mut response);
            Ok(response)
        })
        .gating_policy_reads(std::sync::Arc::clone(&gate)),
    );
    let fixture = Fixture::new(conn, resolver, FakeNodeManager::default());
    // The request carries an override, so Create reads no template default
    // before the reuse; the reused row inherits, so the comparison reads one.
    let sent = policy("sent.example.test");
    let reference = EffectiveNetworkPolicyRef::cluster(
        EffectiveNetworkPolicyRefScope::Sandbox,
        &id,
        5,
        network_policy_hash(&sent),
    )
    .unwrap();

    let create = fixture.create(CreateRequest {
        sandbox_id: Some(id.clone()),
        network_policy: Some(policy_proto(&sent)),
        network_policy_authority: PolicyAuthority::Cluster.as_proto_i32(),
        network_policy_generation: 5,
        expected_policy_ref: reference.to_string(),
        ..create_request()
    });
    let while_blocked = async {
        tokio::time::timeout(std::time::Duration::from_secs(10), gate.started.notified())
            .await
            .expect("the reuse reads its template default");
        let lock = fixture
            .service
            .write_gate
            .try_lock_for_read(&id, crate::service::write_gate::Reader::ActivationReceipt);
        let free = lock.is_some();
        drop(lock);
        gate.release.notify_one();
        free
    };
    let (result, free) = tokio::join!(create, while_blocked);

    assert!(free, "the artifact lock is held across the template lookup");
    let error = result.expect_err("the inheriting sandbox doesn't hold the override");
    assert!(
        pplx_space_sbx_mgr_client::is_policy_ref_mismatch(&error),
        "{error}"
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
/// The reuse's reference is checked against the template default before the
/// reuse waits for the sandbox's lifecycle lock; the default changes during
/// that wait and can't be read again for the answer.
#[tokio::test]
async fn a_guarded_create_queues_publication_when_its_answer_fails() {
    if !enter_isolated_test_process() {
        return;
    }
    use std::sync::atomic::{AtomicBool, Ordering};
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    // The row's lifecycle differs from the request's, so the reuse waits for
    // the lock and commits the update.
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
    let served_policy = policy("served.example.test");
    let mut served = build.response(BUILD);
    served.network_policy = Some(policy_proto(&served_policy));
    served.network_policy_generation = 4;
    served.network_policy_authority = PolicyAuthority::Cluster.as_proto_i32();
    let unreadable = std::sync::Arc::new(AtomicBool::new(false));
    let resolver =
        std::sync::Arc::new(crate::template_resolver::fake::FakeTemplateResolver::new({
            let unreadable = std::sync::Arc::clone(&unreadable);
            move || {
                if unreadable.load(Ordering::SeqCst) {
                    return Err(crate::template_resolver::TemplateLookupError::Rpc(
                        Status::unavailable("template-manager is restarting"),
                    ));
                }
                let mut response = tonic::Response::new(served.clone());
                pplx_space_template_mgr_client::lookup_scope::TemplateLookupScope::LocalExecution
                    .receipt(&mut response);
                Ok(response)
            }
        }));
    let fixture = Fixture::new(conn, resolver, FakeNodeManager::default());
    let reference = EffectiveNetworkPolicyRef::cluster(
        EffectiveNetworkPolicyRefScope::Template,
        TEMPLATE,
        4,
        network_policy_hash(&served_policy),
    )
    .unwrap();
    let wake_lock = fixture.service.auto_lifecycle.wake_lock(&id);
    let held = wake_lock.lock().await;

    let create = fixture.create(CreateRequest {
        sandbox_id: Some(id.clone()),
        template_network_policy: Some(policy_proto(&served_policy)),
        template_network_policy_generation: 4,
        template_network_policy_authority: PolicyAuthority::Cluster.as_proto_i32(),
        expected_policy_ref: reference.to_string(),
        ..create_request()
    });
    let change_while_waiting = async {
        // The reuse holds its own handle on the lock once it waits for it,
        // past the reference check.
        wait_for_wake_lock_waiter(&wake_lock).await;
        unreadable.store(true, Ordering::SeqCst);
        fixture
            .service
            .template_network_policies
            .template_changed(TEMPLATE)
            .await;
        drop(held);
    };
    let (result, ()) = tokio::join!(create, change_while_waiting);

    assert!(result.is_err(), "{result:?}");
    let dirty: Vec<String> =
        crate::db::list_node_dirty_refs(&fixture.service.db_conn().unwrap(), 100)
            .unwrap()
            .into_iter()
            .map(|row| row.element_value)
            .collect();
    assert!(dirty.contains(&id), "{dirty:?}");
}

/// Waits until a Create holds its own handle on `wake_lock`, besides the
/// fixture's and the test's.
async fn wait_for_wake_lock_waiter<T>(wake_lock: &std::sync::Arc<T>) {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while std::sync::Arc::strong_count(wake_lock) < 3 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the Create waits for the sandbox's wake lock");
}

/// An inheriting `Created` row whose lifecycle differs from the request's,
/// so an accepted reuse updates it, and a fixture whose template default is
/// `served` at generation 4, its reads held by `gate` when given, with the
/// build, which must outlive the fixture.
fn inheriting_reuse_fixture(
    served: &NetworkPolicyV1,
    gate: Option<std::sync::Arc<crate::template_resolver::fake::PolicyReadGate>>,
) -> (Fixture, String, TemplateBuild) {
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
    let mut response = build.response(BUILD);
    response.network_policy = Some(policy_proto(served));
    response.network_policy_generation = 4;
    response.network_policy_authority = PolicyAuthority::Cluster.as_proto_i32();
    let mut resolver = crate::template_resolver::fake::FakeTemplateResolver::new(move || {
        let mut response = tonic::Response::new(response.clone());
        pplx_space_template_mgr_client::lookup_scope::TemplateLookupScope::LocalExecution
            .receipt(&mut response);
        Ok(response)
    });
    if let Some(gate) = gate {
        resolver = resolver.gating_policy_reads(gate);
    }
    let fixture = Fixture::new(
        conn,
        std::sync::Arc::new(resolver),
        FakeNodeManager::default(),
    );
    (fixture, id, build)
}

/// A guarded reuse naming `sent` at `generation` as its override.
fn reuse_with_override(id: &str, sent: &NetworkPolicyV1, generation: u64) -> CreateRequest {
    CreateRequest {
        sandbox_id: Some(id.to_owned()),
        network_policy: Some(policy_proto(sent)),
        network_policy_authority: PolicyAuthority::Cluster.as_proto_i32(),
        network_policy_generation: generation,
        expected_policy_ref: sandbox_ref(id, sent, generation),
        ..create_request()
    }
}

fn sandbox_ref(id: &str, policy: &NetworkPolicyV1, generation: u64) -> String {
    EffectiveNetworkPolicyRef::cluster(
        EffectiveNetworkPolicyRefScope::Sandbox,
        id,
        generation,
        network_policy_hash(policy),
    )
    .unwrap()
    .to_string()
}

/// Runs a guarded reuse of an inheriting sandbox naming `sent` at
/// generation 5, calling `change` on the fixture while the reuse fetches the
/// template default, and answers the Create's result and the row before the
/// reuse.
async fn reuse_changed_during_its_lookup(
    sent: &NetworkPolicyV1,
    change: impl FnOnce(&Fixture, &str),
) -> (
    Result<CreateResponse, Status>,
    crate::db::SandboxRow,
    Fixture,
    String,
) {
    let gate = std::sync::Arc::new(crate::template_resolver::fake::PolicyReadGate::default());
    let (fixture, id, _build) = inheriting_reuse_fixture(
        &policy("served.example.test"),
        Some(std::sync::Arc::clone(&gate)),
    );
    let before = fixture.row(&id).unwrap();
    let create = fixture.create(reuse_with_override(&id, sent, 5));
    let while_blocked = async {
        tokio::time::timeout(std::time::Duration::from_secs(10), gate.started.notified())
            .await
            .expect("the reuse fetches its template default");
        change(&fixture, &id);
        gate.release.notify_one();
    };
    let (result, ()) = tokio::join!(create, while_blocked);
    (result, before, fixture, id)
}

/// The reference is compared with the row read after the template lookup:
/// an override the reference names, installed during the lookup, is
/// accepted, and the reuse goes on to update the lifecycle.
#[tokio::test]
async fn a_matching_override_installed_during_the_lookup_is_accepted() {
    if !enter_isolated_test_process() {
        return;
    }
    let sent = policy("sent.example.test");
    let (result, before, fixture, id) = reuse_changed_during_its_lookup(&sent, |fixture, id| {
        crate::db::set_network_policy_fields(
            &fixture.service.db_conn().unwrap(),
            id,
            Some(&sent),
            5,
            PolicyAuthority::Cluster,
        )
        .unwrap();
    })
    .await;

    let created = result.expect("the sandbox holds the override its reference names");
    assert!(created.reused_existing);
    assert_eq!(created.accepted_policy_ref, sandbox_ref(&id, &sent, 5));
    assert_ne!(
        fixture.row(&id).unwrap().auto_lifecycle,
        before.auto_lifecycle
    );
}

/// An override other than the one the reference names, installed during
/// the lookup, is refused with the mismatch marker, and the reuse writes
/// nothing.
#[tokio::test]
async fn a_different_override_installed_during_the_lookup_is_refused() {
    if !enter_isolated_test_process() {
        return;
    }
    let sent = policy("sent.example.test");
    let local = policy("local.example.test");
    let (result, before, fixture, id) = reuse_changed_during_its_lookup(&sent, |fixture, id| {
        crate::db::set_network_policy_fields(
            &fixture.service.db_conn().unwrap(),
            id,
            Some(&local),
            1,
            PolicyAuthority::Local,
        )
        .unwrap();
    })
    .await;

    let error = result.expect_err("the sandbox holds another override");
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert!(
        pplx_space_sbx_mgr_client::is_policy_ref_mismatch(&error),
        "{error}"
    );
    assert_eq!(
        fixture.row(&id).unwrap().auto_lifecycle,
        before.auto_lifecycle
    );
}

/// A cleanup taken over during the lookup refuses the reuse as it would
/// before the comparison: unavailable, to retry.
#[tokio::test]
async fn a_cleanup_set_during_the_lookup_refuses_the_reuse() {
    if !enter_isolated_test_process() {
        return;
    }
    let sent = policy("sent.example.test");
    let (result, before, fixture, id) = reuse_changed_during_its_lookup(&sent, |fixture, id| {
        crate::db::seed_historical_lifecycle_rows(&fixture.service.db_conn().unwrap(), |conn| {
            crate::db::test_fixtures::state_write_fixtures::write_status(
                conn,
                id,
                SandboxStatus::CLEANUP_REQUIRED,
            );
        });
    })
    .await;

    let error = result.expect_err("the row is cleanup-owned");
    assert_eq!(error.code(), tonic::Code::Unavailable, "{error}");
    assert_eq!(
        fixture.row(&id).unwrap().auto_lifecycle,
        before.auto_lifecycle
    );
}

/// A row deleted during the lookup is not found.
#[tokio::test]
async fn a_row_deleted_during_the_lookup_is_not_found() {
    if !enter_isolated_test_process() {
        return;
    }
    let sent = policy("sent.example.test");
    let (result, _, fixture, id) = reuse_changed_during_its_lookup(&sent, |fixture, id| {
        crate::db::delete_sandbox(&fixture.service.db_conn().unwrap(), id).unwrap();
    })
    .await;

    let error = result.expect_err("the row is gone");
    assert_eq!(error.code(), tonic::Code::NotFound, "{error}");
    assert!(fixture.row(&id).is_none());
}

/// A sandbox whose override was compared and is then changed or cleared,
/// or keeps its override at another generation or authority, while the
/// reuse waits for its wake lock is refused with the mismatch marker before
/// the lifecycle update.
#[tokio::test]
async fn a_policy_changed_while_the_reuse_waits_for_the_wake_lock_refuses_it() {
    if !enter_isolated_test_process() {
        return;
    }
    let held_policy = policy("held.example.test");
    let other = policy("other.example.test");
    for (case, changed_policy, generation, authority) in [
        ("changed", Some(&other), 6, PolicyAuthority::Cluster),
        ("cleared", None, 5, PolicyAuthority::Cluster),
        (
            "generation",
            Some(&held_policy),
            6,
            PolicyAuthority::Cluster,
        ),
        ("authority", Some(&held_policy), 5, PolicyAuthority::Local),
    ] {
        let (fixture, id, _build) = inheriting_reuse_fixture(&policy("served.example.test"), None);
        crate::db::set_network_policy_fields(
            &fixture.service.db_conn().unwrap(),
            &id,
            Some(&held_policy),
            5,
            PolicyAuthority::Cluster,
        )
        .unwrap();
        let before = fixture.row(&id).unwrap();
        let wake_lock = fixture.service.auto_lifecycle.wake_lock(&id);
        let held = wake_lock.lock().await;

        let create = fixture.create(reuse_with_override(&id, &held_policy, 5));
        let change_while_waiting = async {
            wait_for_wake_lock_waiter(&wake_lock).await;
            crate::db::set_network_policy_fields(
                &fixture.service.db_conn().unwrap(),
                &id,
                changed_policy,
                generation,
                authority,
            )
            .unwrap();
            drop(held);
        };
        let (result, ()) = tokio::join!(create, change_while_waiting);

        let error = result.expect_err(case);
        assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{case}");
        assert!(
            pplx_space_sbx_mgr_client::is_policy_ref_mismatch(&error),
            "{case}: {error}"
        );
        assert!(
            error.message().contains("changed during the check"),
            "{case}: {error}"
        );
        assert_eq!(
            fixture.row(&id).unwrap().auto_lifecycle,
            before.auto_lifecycle,
            "{case}"
        );
    }
}

/// A guarded Create naming an existing pool member is refused as a Start
/// of one is: a pool member holds no network policy until adoption.
#[tokio::test]
async fn a_guarded_reuse_of_a_pool_member_is_an_invalid_argument() {
    if !enter_isolated_test_process() {
        return;
    }
    let (fixture, id, _build) = inheriting_reuse_fixture(&policy("served.example.test"), None);
    crate::db::set_pool_template(&fixture.service.db_conn().unwrap(), &id, Some(TEMPLATE)).unwrap();
    let before = fixture.row(&id).unwrap();
    let sent = policy("sent.example.test");

    let error = fixture
        .create(CreateRequest {
            pool_template: Some(TEMPLATE.to_owned()),
            ..reuse_with_override(&id, &sent, 5)
        })
        .await
        .expect_err("a pool member holds no policy");

    assert_eq!(error.code(), tonic::Code::InvalidArgument, "{error}");
    assert!(error.message().contains("pool member"), "{error}");
    assert_eq!(
        fixture.row(&id).unwrap().auto_lifecycle,
        before.auto_lifecycle
    );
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
