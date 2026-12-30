//! Cluster network policy writes without an expected policy reference while
//! the setting is on: Create, pool adoption, CloneFromDonor and
//! SetNetworkPolicy.

use pplx_space_accounts::{DEPLOY_SANDBOX_OWNER, SandboxOwner};
use pplx_space_net_common::NetworkPolicyV1;
use pplx_space_sandbox_model::SandboxId;
use tonic::{Request, Status};

use crate::db::PolicyAuthority;
use crate::proto::{
    AdoptPoolSandboxRequest, CloneFromDonorRequest, CreateRequest, SetNetworkPolicyRequest,
};
use crate::service::SandboxManagerService;
use crate::service::activation_support::internal_request;
use crate::service::network_policy::network_policy_to_proto;
use crate::service::peer_allow_lists::ALLOW_SANDBOX_OPERATOR_OR_TMPLMGR;
use crate::service::tests::service_tests::{
    insert_test_sandbox, node_api_trusted_lifecycle_request, tmplmgr_request,
};
use crate::state::SandboxState;

const TEMPLATE_MANAGER_OWNER: &str = "tmplmgr@local";

fn requiring(service: SandboxManagerService) -> SandboxManagerService {
    SandboxManagerService {
        requires_guarded_cluster_policy_writes: true,
        ..service
    }
}

fn is_required(error: &Status) -> bool {
    pplx_space_sbx_mgr_client::is_guarded_policy_write_required(error)
}

fn local() -> i32 {
    PolicyAuthority::Local.as_proto_i32()
}

fn cluster() -> i32 {
    PolicyAuthority::Cluster.as_proto_i32()
}

fn wire_policy() -> Option<pplx_space_net_common::proto::NetworkPolicyV1> {
    Some(network_policy_to_proto(&NetworkPolicyV1::deny_all()))
}

fn create(owner: &str) -> CreateRequest {
    CreateRequest {
        template: "seed".to_string(),
        runtime: "fc".to_string(),
        owner: owner.to_string(),
        ..Default::default()
    }
}

/// Template Manager's own Create: no policy, no template default, its
/// own owner.
fn template_manager_create() -> CreateRequest {
    create(TEMPLATE_MANAGER_OWNER)
}

/// Build Manager's Create: a local policy, the template's authority left as
/// cluster, no template default.
fn build_manager_create() -> CreateRequest {
    CreateRequest {
        network_policy: wire_policy(),
        network_policy_authority: local(),
        template_network_policy_authority: cluster(),
        ..create(DEPLOY_SANDBOX_OWNER.as_ref())
    }
}

fn peer_of<T>(
    service: &SandboxManagerService,
    request: &Request<T>,
) -> pplx_space_uds_peer_auth::AuthorizedUdsPeer {
    service
        .authorize_peer(request, "Create", ALLOW_SANDBOX_OPERATOR_OR_TMPLMGR)
        .unwrap()
}

/// Only Template Manager's own Create, with no policy, no template default
/// and its own owner, passes without a reference. The same Create from
/// another peer, with a cluster policy, with a template default or for
/// another owner is refused.
#[tokio::test]
async fn only_template_managers_own_create_passes_without_a_reference() {
    let service = SandboxManagerService::for_test(crate::db::test_conn());
    let template_manager = peer_of(&service, &tmplmgr_request(()));
    let root = peer_of(&service, &internal_request(()));
    let node_api = peer_of(&service, &node_api_trusted_lifecycle_request(()));
    let template_manager_owner = SandboxOwner::parse(TEMPLATE_MANAGER_OWNER).unwrap();
    let other_owner = DEPLOY_SANDBOX_OWNER.clone();

    super::refuse_unguarded_create(
        true,
        &template_manager,
        &template_manager_owner,
        &template_manager_create(),
    )
    .expect("Template Manager's own Create");

    let with_policy = CreateRequest {
        network_policy: wire_policy(),
        network_policy_authority: cluster(),
        ..template_manager_create()
    };
    let with_hint = CreateRequest {
        template_network_policy: wire_policy(),
        template_network_policy_generation: 1,
        template_network_policy_authority: cluster(),
        ..template_manager_create()
    };
    let refused = [
        (
            "root",
            &root,
            &template_manager_owner,
            template_manager_create(),
        ),
        (
            "node-api",
            &node_api,
            &template_manager_owner,
            template_manager_create(),
        ),
        (
            "with a cluster policy",
            &template_manager,
            &template_manager_owner,
            with_policy,
        ),
        (
            "with a hint",
            &template_manager,
            &template_manager_owner,
            with_hint,
        ),
        (
            "another owner",
            &template_manager,
            &other_owner,
            template_manager_create(),
        ),
    ];
    for (case, peer, owner, req) in refused {
        let error = super::refuse_unguarded_create(true, peer, owner, &req).expect_err(case);
        assert!(is_required(&error), "{case}: {error:?}");
        assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{case}");
        super::refuse_unguarded_create(false, peer, owner, &req)
            .unwrap_or_else(|error| panic!("{case} with the setting off: {error:?}"));
    }
}

/// A Create holding a local policy passes. An inheriting Create, or one whose
/// authority is unset or unknown, is a cluster write: it is refused from the
/// request alone, whatever authority it names.
#[tokio::test]
async fn a_create_is_local_only_with_a_policy_under_local_authority() {
    let service = SandboxManagerService::for_test(crate::db::test_conn());
    let root = peer_of(&service, &internal_request(()));
    let owner = DEPLOY_SANDBOX_OWNER.clone();

    super::refuse_unguarded_create(true, &root, &owner, &build_manager_create())
        .expect("Build Manager's local Create");
    for (case, req) in [
        ("inheriting", create(DEPLOY_SANDBOX_OWNER.as_ref())),
        (
            "inheriting under local authority",
            CreateRequest {
                network_policy_authority: local(),
                ..create(DEPLOY_SANDBOX_OWNER.as_ref())
            },
        ),
        (
            "cluster policy",
            CreateRequest {
                network_policy: wire_policy(),
                network_policy_authority: cluster(),
                ..create(DEPLOY_SANDBOX_OWNER.as_ref())
            },
        ),
        (
            "unset authority",
            CreateRequest {
                network_policy: wire_policy(),
                ..create(DEPLOY_SANDBOX_OWNER.as_ref())
            },
        ),
        (
            "unknown authority",
            CreateRequest {
                network_policy: wire_policy(),
                network_policy_authority: 99,
                ..create(DEPLOY_SANDBOX_OWNER.as_ref())
            },
        ),
    ] {
        let error = super::refuse_unguarded_create(true, &root, &owner, &req).expect_err(case);
        assert!(is_required(&error), "{case}: {error:?}");
    }
    assert!(!super::is_local_write(false, local()));
    assert!(!super::is_local_write(true, 0));
    assert!(super::is_local_write(true, local()));
}

/// Through the RPC: an unguarded inheriting Create is refused with the
/// marker and no row; Build Manager's and Template Manager's Creates, and
/// the same inheriting Create with the setting off, get past the check.
#[tokio::test]
async fn an_unguarded_cluster_create_is_refused_before_anything_is_written() {
    let id = SandboxId::new().to_string();
    let inheriting = CreateRequest {
        sandbox_id: Some(id.clone()),
        ..create(DEPLOY_SANDBOX_OWNER.as_ref())
    };
    let service = requiring(SandboxManagerService::for_test(crate::db::test_conn()));
    let error = service
        .create(internal_request(inheriting.clone()))
        .await
        .expect_err("an unguarded cluster Create");
    assert!(is_required(&error), "{error:?}");
    assert!(service.lookup_sandbox(&id).is_err(), "no row is written");

    // A policy's authority is decoded first, so an unset or unknown one is
    // the same invalid argument as before, without the marker.
    for (case, authority) in [("unset authority", 0), ("unknown authority", 99)] {
        let error = service
            .create(internal_request(CreateRequest {
                network_policy: wire_policy(),
                network_policy_authority: authority,
                ..inheriting.clone()
            }))
            .await
            .expect_err(case);
        assert_eq!(
            error.code(),
            tonic::Code::InvalidArgument,
            "{case}: {error:?}"
        );
        assert!(!is_required(&error), "{case}: {error:?}");
    }

    // Past the check, each Create next resolves its template, and this
    // service has no Template Manager to answer.
    let next_step = |case: &str, error: Status| {
        assert_eq!(error.code(), tonic::Code::Internal, "{case}: {error:?}");
        assert!(
            error
                .message()
                .starts_with("cannot connect to template-manager"),
            "{case}: {error:?}"
        );
    };
    for (case, request) in [
        ("Build Manager", internal_request(build_manager_create())),
        (
            "Template Manager",
            tmplmgr_request(template_manager_create()),
        ),
    ] {
        next_step(case, service.create(request).await.expect_err(case));
    }
    let off = SandboxManagerService::for_test(crate::db::test_conn());
    next_step(
        "setting off",
        off.create(internal_request(inheriting))
            .await
            .expect_err("setting off"),
    );
}

fn adoption(network_policy_authority: i32) -> AdoptPoolSandboxRequest {
    AdoptPoolSandboxRequest {
        template: "seed".to_string(),
        owner: DEPLOY_SANDBOX_OWNER.to_string(),
        network_policy_authority,
        template_network_policy_authority: cluster(),
        ..Default::default()
    }
}

/// An adoption without an expected digest is refused unless it carries a
/// local policy, before any donor is looked at.
#[tokio::test]
async fn an_unguarded_cluster_adoption_is_refused() {
    let service = requiring(SandboxManagerService::for_test(crate::db::test_conn()));
    let error = service
        .adopt_pool_sandbox(internal_request(adoption(cluster())))
        .await
        .expect_err("an unguarded cluster adoption");
    assert!(is_required(&error), "{error:?}");

    let passing = [
        (
            "local policy",
            AdoptPoolSandboxRequest {
                network_policy: wire_policy(),
                ..adoption(local())
            },
        ),
        (
            "expected digest",
            AdoptPoolSandboxRequest {
                expected_policy_sha256: pplx_space_net_common::network_policy_hash(
                    &NetworkPolicyV1::deny_all(),
                ),
                ..adoption(cluster())
            },
        ),
    ];
    // Past the check, a local adoption looks for a donor and finds none;
    // a guarded one first checks the default its digest names, which this
    // service has no Template Manager to serve.
    let no_donor = |case: &str, error: Status| {
        assert_eq!(
            error.code(),
            tonic::Code::ResourceExhausted,
            "{case}: {error:?}"
        );
        assert!(
            error.message().starts_with("no usable pool sandbox"),
            "{case}: {error:?}"
        );
    };
    let [(local_case, local_req), (guarded_case, guarded_req)] = passing;
    no_donor(
        local_case,
        service
            .adopt_pool_sandbox(internal_request(local_req))
            .await
            .expect_err(local_case),
    );
    let error = service
        .adopt_pool_sandbox(internal_request(guarded_req))
        .await
        .expect_err(guarded_case);
    assert!(
        pplx_space_sbx_mgr_client::is_template_policy_dependency(&error),
        "{guarded_case}: {error:?}"
    );
    let off = SandboxManagerService::for_test(crate::db::test_conn());
    no_donor(
        "setting off",
        off.adopt_pool_sandbox(internal_request(adoption(cluster())))
            .await
            .expect_err("setting off"),
    );
}

/// CloneFromDonor from anyone but Template Manager is refused before the
/// donor is looked up, so a missing donor isn't reported.
#[tokio::test]
async fn a_clone_from_another_caller_is_refused_before_the_donor_lookup() {
    let clone = || CloneFromDonorRequest {
        donor_sandbox_id: SandboxId::new().to_string(),
        template: "seed".to_string(),
        owner: TEMPLATE_MANAGER_OWNER.to_string(),
        ..Default::default()
    };
    let service = requiring(SandboxManagerService::for_test(crate::db::test_conn()));
    let error = service
        .clone_from_donor(internal_request(clone()))
        .await
        .expect_err("a clone from root");
    assert!(is_required(&error), "{error:?}");
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);

    let error = service
        .clone_from_donor(tmplmgr_request(clone()))
        .await
        .expect_err("the donor doesn't exist");
    assert_donor_not_found("Template Manager", &error);
    let off = SandboxManagerService::for_test(crate::db::test_conn());
    let error = off
        .clone_from_donor(internal_request(clone()))
        .await
        .expect_err("the donor doesn't exist");
    assert_donor_not_found("setting off", &error);
}

/// The next step past the check: the donor lookup finds no donor.
fn assert_donor_not_found(case: &str, error: &tonic::Status) {
    assert!(!is_required(error), "{case}: {error:?}");
    assert_eq!(error.code(), tonic::Code::NotFound, "{case}: {error:?}");
    assert!(
        error.message().starts_with("sandbox not found: "),
        "{case}: {error:?}"
    );
}

fn set_policy(id: &str, authority: i32, inherit_template: bool) -> SetNetworkPolicyRequest {
    SetNetworkPolicyRequest {
        sandbox_id: id.to_string(),
        policy: (!inherit_template).then(wire_policy).flatten(),
        inherit_template,
        policy_generation: 3,
        authority,
        ..Default::default()
    }
}

/// SetNetworkPolicy under cluster authority without a reference is refused
/// and the row is unchanged; a local override is stored.
#[tokio::test(start_paused = true)]
async fn an_unguarded_cluster_set_network_policy_is_refused() {
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    insert_test_sandbox(&conn, &id, SandboxState::Stopped);
    let service = requiring(SandboxManagerService::for_test(conn));

    for (case, req) in [
        ("cluster override", set_policy(&id, cluster(), false)),
        ("inherit", set_policy(&id, cluster(), true)),
    ] {
        let error = service
            .set_network_policy(internal_request(req))
            .await
            .expect_err(case);
        assert!(is_required(&error), "{case}: {error:?}");
        let row = service.lookup_sandbox(&id).unwrap();
        assert!(row.network_policy_override.is_none(), "{case}");
        assert_eq!(row.network_policy_generation, 0, "{case}");
    }

    service
        .set_network_policy(internal_request(set_policy(&id, local(), false)))
        .await
        .expect("a local override");
    let row = service.lookup_sandbox(&id).unwrap();
    assert_eq!(row.network_policy_authority, PolicyAuthority::Local);
    assert_eq!(
        row.network_policy_override,
        Some(NetworkPolicyV1::deny_all())
    );
}

/// With the setting off, the same cluster update is stored.
#[tokio::test(start_paused = true)]
async fn a_cluster_set_network_policy_is_stored_with_the_setting_off() {
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    insert_test_sandbox(&conn, &id, SandboxState::Stopped);
    let service = SandboxManagerService::for_test(conn);
    service
        .set_network_policy(internal_request(set_policy(&id, cluster(), false)))
        .await
        .expect("the setting is off");
    let row = service.lookup_sandbox(&id).unwrap();
    assert_eq!(
        row.network_policy_override,
        Some(NetworkPolicyV1::deny_all())
    );
}

/// A service whose Template Manager serves `seed`'s default: allow-all at
/// generation 4, under cluster authority.
fn serving_seed_default(conn: crate::db::Connection) -> SandboxManagerService {
    let served = network_policy_to_proto(&NetworkPolicyV1::allow_all());
    let template_manager = crate::template_resolver::fake::FakeTemplateResolver::new(move || {
        let mut response =
            tonic::Response::new(pplx_space_template_mgr_client::proto::GetTemplateResponse {
                network_policy: Some(served.clone()),
                network_policy_generation: 4,
                network_policy_authority: cluster(),
                ..Default::default()
            });
        pplx_space_template_mgr_client::lookup_scope::TemplateLookupScope::LocalExecution
            .receipt(&mut response);
        Ok(response)
    });
    SandboxManagerService::new_with_options(
        conn,
        crate::service::SandboxManagerServiceOptions {
            template_resolver: std::sync::Arc::new(template_manager),
            ..crate::service::SandboxManagerServiceOptions::for_test()
        },
    )
}

/// A sandbox holding a local deny-all override.
fn with_local_override(conn: &crate::db::Connection) -> String {
    let id = SandboxId::new().to_string();
    insert_test_sandbox(conn, &id, SandboxState::Stopped);
    crate::db::set_network_policy_fields(
        conn,
        &id,
        Some(&NetworkPolicyV1::deny_all()),
        0,
        PolicyAuthority::Local,
    )
    .unwrap();
    id
}

/// A clear sent under local authority returns the sandbox to cluster
/// authority and its template's default, so without a reference it is
/// refused and the local override stays. The same clear naming the served
/// default is stored, and with the setting off the unguarded clear is stored
/// as before.
#[tokio::test(start_paused = true)]
async fn an_unguarded_clear_of_a_local_override_is_refused() {
    let conn = crate::db::test_conn();
    let id = with_local_override(&conn);
    let service = requiring(serving_seed_default(conn));
    let error = service
        .set_network_policy(internal_request(set_policy(&id, local(), true)))
        .await
        .expect_err("an unguarded clear");
    assert!(is_required(&error), "{error:?}");
    let row = service.lookup_sandbox(&id).unwrap();
    assert_eq!(row.network_policy_authority, PolicyAuthority::Local);
    assert_eq!(
        row.network_policy_override,
        Some(NetworkPolicyV1::deny_all())
    );

    let reference = pplx_space_net_common::EffectiveNetworkPolicyRef::cluster(
        pplx_space_net_common::EffectiveNetworkPolicyRefScope::Template,
        "seed",
        4,
        pplx_space_net_common::network_policy_hash(&NetworkPolicyV1::allow_all()),
    )
    .unwrap();
    service
        .set_network_policy(internal_request(SetNetworkPolicyRequest {
            template_network_policy: Some(network_policy_to_proto(&NetworkPolicyV1::allow_all())),
            template_network_policy_generation: 4,
            template_network_policy_authority: cluster(),
            expected_policy_ref: reference.to_string(),
            ..set_policy(&id, local(), true)
        }))
        .await
        .expect("a guarded clear");
    let row = service.lookup_sandbox(&id).unwrap();
    assert!(row.network_policy_override.is_none());
    assert_eq!(row.network_policy_authority, PolicyAuthority::Cluster);

    let conn = crate::db::test_conn();
    let id = with_local_override(&conn);
    let off = serving_seed_default(conn);
    off.set_network_policy(internal_request(set_policy(&id, local(), true)))
        .await
        .expect("the setting is off");
    let row = off.lookup_sandbox(&id).unwrap();
    assert!(row.network_policy_override.is_none());
    assert_eq!(row.network_policy_authority, PolicyAuthority::Cluster);
}

/// A sandbox of `seed` whose owner is orphaned, holding an allow-all cluster
/// override at generation 2.
fn orphan_with_cluster_override(conn: &crate::db::Connection) -> String {
    let id = SandboxId::new().to_string();
    insert_test_sandbox(conn, &id, SandboxState::Stopped);
    crate::db::update_user(conn, &id, &pplx_space_accounts::ORPHANED_SANDBOX_OWNER).unwrap();
    crate::db::set_network_policy_fields(
        conn,
        &id,
        Some(&NetworkPolicyV1::allow_all()),
        2,
        PolicyAuthority::Cluster,
    )
    .unwrap();
    id
}

/// A cluster clear without a reference that is written only while the
/// sandbox is orphaned.
fn orphan_only_clear(id: &str, authority: i32) -> SetNetworkPolicyRequest {
    SetNetworkPolicyRequest {
        only_if_orphaned: true,
        ..set_policy(id, authority, true)
    }
}

/// An orphan's override is cleared without a reference when the clear is
/// written only while the sandbox is orphaned. The sandbox then has
/// deny-all, though the template its row still names serves allow-all.
#[tokio::test(start_paused = true)]
async fn an_orphan_only_cluster_clear_passes_without_a_reference() {
    let conn = crate::db::test_conn();
    let id = orphan_with_cluster_override(&conn);
    let service = requiring(serving_seed_default(conn));

    let response = service
        .set_network_policy(internal_request(orphan_only_clear(&id, cluster())))
        .await
        .expect("an orphan's clear")
        .into_inner();

    assert_eq!(response.effective_policy, wire_policy());
    let row = service.lookup_sandbox(&id).unwrap();
    assert!(row.network_policy_override.is_none());
    assert_eq!(row.template, "seed");
    let effective = service.effective_network_policy(&row).await.unwrap();
    assert_eq!(effective.policy, NetworkPolicyV1::deny_all());
}

/// The same clear of a sandbox that isn't orphaned, an orphan's clear
/// without `only_if_orphaned`, and one under local authority are still
/// refused for want of a reference, and the override stays.
#[tokio::test(start_paused = true)]
async fn other_unguarded_clears_are_still_refused() {
    let conn = crate::db::test_conn();
    let owned = SandboxId::new().to_string();
    insert_test_sandbox(&conn, &owned, SandboxState::Stopped);
    crate::db::set_network_policy_fields(
        &conn,
        &owned,
        Some(&NetworkPolicyV1::allow_all()),
        2,
        PolicyAuthority::Cluster,
    )
    .unwrap();
    let orphan = orphan_with_cluster_override(&conn);
    let service = requiring(serving_seed_default(conn));

    for (case, id, req) in [
        ("not orphaned", &owned, orphan_only_clear(&owned, cluster())),
        (
            "without the flag",
            &orphan,
            set_policy(&orphan, cluster(), true),
        ),
        (
            "local authority",
            &orphan,
            orphan_only_clear(&orphan, local()),
        ),
    ] {
        let error = service
            .set_network_policy(internal_request(req))
            .await
            .expect_err(case);
        assert!(is_required(&error), "{case}: {error:?}");
        let row = service.lookup_sandbox(id).unwrap();
        assert_eq!(
            row.network_policy_override,
            Some(NetworkPolicyV1::allow_all()),
            "{case}"
        );
        assert_eq!(row.network_policy_generation, 2, "{case}");
    }
}

/// An orphan's clear read an orphan, then waited for the wake lock while the
/// sandbox was given a real owner. The orphan check under the write's lock
/// refuses it as aborted with the dependency marker, and the override stays.
#[tokio::test(start_paused = true)]
async fn an_orphan_given_an_owner_while_its_clear_waited_keeps_its_override() {
    use std::time::Duration;
    let conn = crate::db::test_conn();
    let id = orphan_with_cluster_override(&conn);
    let service = requiring(serving_seed_default(conn));
    let wake_lock = service.auto_lifecycle.wake_lock(&id);
    let wake = wake_lock.lock().await;
    let clear = service.set_network_policy(internal_request(orphan_only_clear(&id, cluster())));
    tokio::pin!(clear);
    tokio::select! {
        biased;
        result = &mut clear => panic!("the wake still holds the lock: {result:?}"),
        () = tokio::time::sleep(Duration::from_secs(1)) => {}
    }
    crate::db::update_user(&service.db_conn().unwrap(), &id, &DEPLOY_SANDBOX_OWNER).unwrap();
    drop(wake);

    let error = clear
        .await
        .expect_err("the sandbox was given an owner while the clear waited");

    assert_eq!(error.code(), tonic::Code::Aborted, "{error}");
    assert!(
        pplx_space_sbx_mgr_client::is_template_policy_dependency(&error),
        "{error}"
    );
    let row = service.lookup_sandbox(&id).unwrap();
    assert_eq!(
        row.network_policy_override,
        Some(NetworkPolicyV1::allow_all())
    );
    assert_eq!(row.network_policy_generation, 2);
}
