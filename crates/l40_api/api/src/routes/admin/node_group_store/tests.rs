use std::collections::BTreeMap;

use pplx_space_accounts::{NodeId, OrgId, UserId};
use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
use pplx_space_execution_spec::DiskIoLimits;
use pplx_space_node_model::{NodeDrainMode, NodeGroupId, NodeRole};
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_sandbox_store::{
    SandboxCreate, create, drain, ingest, insert_unplaced, restore_lease, wake,
};
use pplx_space_snapshot_model::{SnapshotId, SnapshotKind, SnapshotState};
use pplx_space_snapshot_store::NewSnapshot;

use pplx_space_net_common::NetworkPolicyV1;
use pplx_space_node_model::{NodeGroupName, NodeGroupTemplatePolicy};
use pplx_space_template_model::{TemplateDesiredState, TemplateId, TemplateVisibility};
use pplx_space_template_store::templates::NewTemplate;
use sqlx::PgPool;
use uuid::Uuid;

use super::*;

use crate::controllers::DbErrorLike as _;
use crate::routes::admin::test_fixtures::{TestResult, postgres_fixture};

/// Orgs seeded by the baseline migration's fixture data.
const ORG_A: Uuid = Uuid::from_u128(0x1);
const ORG_B: Uuid = Uuid::from_u128(0x3);
const SEEDED_USER: Uuid = Uuid::from_u128(0x10);

fn group_name(value: &str) -> NodeGroupName {
    NodeGroupName::parse(value).expect("test group name is a valid slug")
}

/// Register a ready Kubernetes worker and, given a group, mirror it into the
/// node's row as the node-group label sync does.
pub(in crate::routes::admin) async fn insert_node_in_group(
    pool: &PgPool,
    group_id: impl Into<Option<NodeGroupId>>,
) -> TestResult<NodeId> {
    use pplx_space_node_registration_store::{
        K8sNodeRegistration, node_group::mirror_worker_node_groups, register_k8s_node,
    };

    let node_id = NodeId::new();
    let name = format!("node-{node_id}");
    let mut tx = pool.begin().await?;
    let registered = register_k8s_node(
        &mut *tx,
        K8sNodeRegistration {
            node_id,
            name: &name,
            uid: &format!("uid-{node_id}"),
            role: NodeRole::Worker,
            address: Some("10.0.0.1"),
            state: "ready",
            manage_state: true,
            instance_id: None,
        },
        |_| {},
    )
    .await?;
    tx.commit().await?;
    if !registered {
        return Err(format!("{node_id} wasn't registered").into());
    }
    if let Some(group_id) = group_id.into()
        && mirror_worker_node_groups(pool, &[name], &[Some(group_id)]).await? != 1
    {
        return Err(format!("{node_id} didn't join {group_id}").into());
    }
    Ok(node_id)
}

async fn insert_template(
    pool: &PgPool,
    name: &str,
    visibility: &str,
    org_id: Option<OrgId>,
) -> TestResult {
    // Deny-all egress and `present`, as the column defaults mean them; the stored JSON also lists empty `allow` and `deny`.
    pplx_space_template_store::templates::insert_if_absent(
        pool,
        NewTemplate {
            id: TemplateId::new(),
            name,
            description: None,
            org_id,
            visibility: TemplateVisibility::parse(visibility)?,
            network_policy: &NetworkPolicyV1::deny_all(),
            desired_state: TemplateDesiredState::Present,
        },
    )
    .await?
    .ok_or("a template with that name exists")?;
    Ok(())
}

/// Create a sandbox as a create does and start it on `node`; return its id.
pub(in crate::routes::admin) async fn start_on(
    pool: &PgPool,
    node: NodeId,
) -> TestResult<SandboxId> {
    let id = SandboxId::new();
    let env = BTreeMap::new();
    let metadata = BTreeMap::new();
    let auto_lifecycle = AutoLifecyclePolicy::default();
    insert_unplaced(
        pool,
        &SandboxCreate {
            id,
            name: None,
            user_id: UserId::from_uuid(SEEDED_USER),
            org_id: OrgId::from_uuid(ORG_A),
            managed_by: "k8s",
            template: "base",
            content_hash: "sha256:base",
            vcpu: None,
            memory_mib: None,
            disk_mib: None,
            disk_io_limits: DiskIoLimits::default(),
            env: &env,
            metadata: &metadata,
            auto_lifecycle: &auto_lifecycle,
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
    create::record_created_placement(pool, id, node).await?;
    if !create::finalize_created(pool, id, "started", "on_node", Some(node), true, None).await? {
        return Err(format!("{id} didn't start on {node}").into());
    }
    Ok(id)
}

/// Finish `id`'s suspend as a node's report of it does: `suspended` and
/// unplaced, targeting the node it ran on.
async fn finish_suspend(pool: &PgPool, id: SandboxId) -> TestResult {
    let mut tx = pool.begin().await?;
    let finalized = ingest::finalize_suspended(
        &mut *tx,
        &[ingest::SuspendedFinalizationCandidate {
            sandbox_id: id,
            clear_marker: false,
            published_artifact: None,
            published_execution_identity: None,
        }],
    )
    .await?;
    tx.commit().await?;
    if finalized.len() != 1 {
        return Err(format!("{id} wasn't finalized suspended").into());
    }
    Ok(())
}

/// Claim a user restore of the suspended `id`.
async fn claim_user_restore(pool: &PgPool, id: SandboxId) -> TestResult {
    restore_lease::claim_user_restore(pool, id, 300, Uuid::now_v7(), 60, None)
        .await?
        .ok_or_else(|| format!("{id}'s user restore claim lost"))?;
    Ok(())
}

/// Unique name + singleton default are DB-enforced, surfaced through the
/// constraint names the create handler maps to 409s; the default move
/// helper relocates the flag transactionally.
#[tokio::test(flavor = "current_thread")]
async fn create_conflicts_and_default_move() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.pool;

    let shared = insert_node_group(
        &Db::from(pool.clone()),
        &group_name("workers-shared"),
        None,
        NodeGroupTemplatePolicy::Default,
        true,
    )
    .await?;

    let dup_name = insert_node_group(
        &Db::from(pool.clone()),
        &group_name("workers-shared"),
        None,
        NodeGroupTemplatePolicy::Default,
        false,
    )
    .await
    .unwrap_err();
    assert_eq!(
        violated_constraint(&dup_name).as_deref(),
        Some("node_groups_name_key")
    );

    let second_default = insert_node_group(
        &Db::from(pool.clone()),
        &group_name("workers-second"),
        None,
        NodeGroupTemplatePolicy::Default,
        true,
    )
    .await
    .unwrap_err();
    assert_eq!(
        violated_constraint(&second_default).as_deref(),
        Some("idx_node_groups_single_default")
    );

    // Move the default onto a fresh generic group.
    let other = insert_node_group(
        &Db::from(pool.clone()),
        &group_name("workers-other"),
        None,
        NodeGroupTemplatePolicy::Default,
        false,
    )
    .await?;
    let mut tx = Db::from(pool.clone()).begin().await?;
    assert_eq!(
        pplx_space_node_group_store::locks::lock_default_node_group(&mut tx).await?,
        Some(shared)
    );
    move_default_in_tx(&mut tx, other).await?;
    tx.commit().await?;

    let store = AdminNodeGroupStore::new(pool.clone());
    assert!(store.fetch(other).await?.expect("row").is_default);
    assert!(!store.fetch(shared).await?.expect("row").is_default);
    Ok(())
}

/// The schema backstops the handler's pre-validation: a restricted
/// generic group and an org-owned default are both unrepresentable.
#[tokio::test(flavor = "current_thread")]
async fn check_constraints_backstop_handler_validation() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.pool;

    let restricted_generic = insert_node_group(
        &Db::from(pool.clone()),
        &group_name("bad-generic"),
        None,
        NodeGroupTemplatePolicy::Restricted,
        false,
    )
    .await
    .unwrap_err();
    assert_eq!(
        violated_constraint(&restricted_generic).as_deref(),
        Some("node_groups_restricted_requires_org")
    );

    let org_default = insert_node_group(
        &Db::from(pool.clone()),
        &group_name("bad-default"),
        Some(OrgId::from_uuid(ORG_A)),
        NodeGroupTemplatePolicy::Default,
        true,
    )
    .await
    .unwrap_err();
    assert_eq!(
        violated_constraint(&org_default).as_deref(),
        Some("node_groups_default_is_generic")
    );
    Ok(())
}

/// The `:assign-org` residue guard counts live placements and local-only
/// suspended pins on the group's nodes; a durable suspended sandbox does
/// not block.
#[tokio::test(flavor = "current_thread")]
async fn group_occupancy_counts_active_and_pinned() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.pool;
    let group = insert_node_group(
        &Db::from(pool.clone()),
        &group_name("org-a-dedicated"),
        Some(OrgId::from_uuid(ORG_A)),
        NodeGroupTemplatePolicy::Default,
        false,
    )
    .await?;
    let node = insert_node_in_group(pool, group).await?;

    let mut tx = Db::from(pool.clone()).begin().await?;
    let empty = group_occupancy_in_tx(&mut tx, group).await?;
    tx.commit().await?;
    assert_eq!((empty.active, empty.local_snapshots), (0, 0));

    start_on(pool, node).await?;
    let suspended = start_on(pool, node).await?;
    finish_suspend(pool, suspended).await?;

    let mut tx = Db::from(pool.clone()).begin().await?;
    let occupied = group_occupancy_in_tx(&mut tx, group).await?;
    tx.commit().await?;
    assert_eq!(occupied.active, 1, "live placement counts");
    assert_eq!(
        occupied.local_snapshots, 1,
        "local-only suspended pin counts"
    );
    Ok(())
}

/// A non-evacuation restore in flight pins its sandbox to a group node via
/// `target_node_id` while `active_node_id` is NULL. That still occupies the
/// group, so `:assign-org` must not reassign out from under it — the
/// residue guard counts it (mirroring the node-drain blocker). An
/// evacuation restore (reads from durable S3) does not block.
#[tokio::test(flavor = "current_thread")]
async fn group_occupancy_counts_restoring_target_pins() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.pool;
    let group = insert_node_group(
        &Db::from(pool.clone()),
        &group_name("org-a-dedicated"),
        Some(OrgId::from_uuid(ORG_A)),
        NodeGroupTemplatePolicy::Default,
        false,
    )
    .await?;
    let node = insert_node_in_group(pool, group).await?;

    // Non-evacuation restore: active_node_id NULL, target_node_id pins the
    // group node. Must count as active occupancy.
    let restoring = start_on(pool, node).await?;
    finish_suspend(pool, restoring).await?;
    claim_user_restore(pool, restoring).await?;
    let mut tx = Db::from(pool.clone()).begin().await?;
    let occ = group_occupancy_in_tx(&mut tx, group).await?;
    tx.commit().await?;
    assert_eq!(
        occ.active, 1,
        "non-evacuation restoring target-pin occupies the group"
    );

    // An evacuation restore (marker set) reads from S3 and does not pin the
    // group for reassignment purposes — matches the drain blocker. A forced
    // drain of another group's node evacuates its resident the same way:
    // suspended off the node, then claimed for restore under the marker.
    let evacuating_group = insert_node_group(
        &Db::from(pool.clone()),
        &group_name("org-a-evacuating"),
        Some(OrgId::from_uuid(ORG_A)),
        NodeGroupTemplatePolicy::Default,
        false,
    )
    .await?;
    let draining = insert_node_in_group(pool, evacuating_group).await?;
    let drain_started = pplx_space_node_registration_store::drain_write::update_drain_columns(
        pool,
        draining,
        pplx_space_node_registration_store::drain_write::DrainColumnsUpdate {
            phase: Some("draining"),
            set_started_at: true,
            clear_started_at: false,
            terminate_decrement_capacity: None,
            drain_mode: Some(NodeDrainMode::Forced),
        },
    )
    .await?;
    if !drain_started {
        return Err("the node's drain wasn't recorded".into());
    }
    let evacuated = start_on(pool, draining).await?;
    if !drain::claim_evacuation_suspend(pool, evacuated, draining, SandboxLifecycle::Started)
        .await?
    {
        return Err("the forced drain didn't claim its resident".into());
    }
    finish_suspend(pool, evacuated).await?;
    restore_lease::claim_evacuation_restore(
        pool,
        evacuated,
        300,
        60,
        Some(SandboxLifecycle::Started),
    )
    .await?
    .ok_or("the evacuation restore claim lost")?;
    let mut tx = Db::from(pool.clone()).begin().await?;
    let occ = group_occupancy_in_tx(&mut tx, evacuating_group).await?;
    tx.commit().await?;
    assert_eq!(
        occ.active, 0,
        "evacuation restore does not block reassignment"
    );
    Ok(())
}

/// With no incumbent default (the pre-seed window), two concurrent
/// `:set-default` moves have no row to serialize on; the single-default unique
/// index is the remaining backstop and the loser's violation must be
/// identifiable by constraint name so the handler can map it to a 409
/// rather than a 500.
#[tokio::test(flavor = "current_thread")]
async fn concurrent_set_default_loser_hits_identifiable_conflict() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.pool;
    let group_a = insert_node_group(
        &Db::from(pool.clone()),
        &group_name("workers-a"),
        None,
        NodeGroupTemplatePolicy::Default,
        false,
    )
    .await?;
    let group_b = insert_node_group(
        &Db::from(pool.clone()),
        &group_name("workers-b"),
        None,
        NodeGroupTemplatePolicy::Default,
        false,
    )
    .await?;

    // tx1 sets A default but hasn't committed; tx2's move scans no
    // committed default (nothing to clear), then blocks on the single-default
    // unique index until tx1 commits — and loses with a violation.
    let mut tx1 = Db::from(pool.clone()).begin().await?;
    assert_eq!(
        pplx_space_node_group_store::locks::lock_default_node_group(&mut tx1).await?,
        None
    );
    move_default_in_tx(&mut tx1, group_a).await?;

    let loser_pool = pool.clone();
    let loser = tokio::spawn(async move {
        let mut tx2 = Db::from(loser_pool.clone()).begin().await?;
        assert_eq!(
            pplx_space_node_group_store::locks::lock_default_node_group(&mut tx2).await?,
            None
        );
        move_default_in_tx(&mut tx2, group_b).await?;
        tx2.commit().await
    });
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    tx1.commit().await?;

    let err = loser.await?.expect_err("the concurrent move must lose");
    assert_eq!(
        violated_constraint(&err).as_deref(),
        Some("idx_node_groups_single_default"),
        "the loser's error must be mappable to a retryable conflict"
    );
    Ok(())
}

/// An in-flight suspend-snapshot upload sourced *from* a group node must
/// count as group residue even when the sandbox's `target_node_id` has
/// already drifted off-group — otherwise `:assign-org` could reassign
/// the group while one of its nodes still holds the only copy, the same
/// case the per-node `:terminate` guard blocks.
#[tokio::test(flavor = "current_thread")]
async fn group_occupancy_counts_inflight_uploads_from_group_nodes() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.pool;
    let group = insert_node_group(
        &Db::from(pool.clone()),
        &group_name("org-a-dedicated"),
        Some(OrgId::from_uuid(ORG_A)),
        NodeGroupTemplatePolicy::Default,
        false,
    )
    .await?;
    let group_node = insert_node_in_group(pool, group).await?;
    let off_group_node = insert_node_in_group(pool, None).await?;

    // Suspended sandbox pinned to an off-group node, while its full-snapshot
    // upload is still in flight from the group node: it suspended off the
    // group node, and a restore that placed its pod on the off-group node
    // was abandoned back to `suspended`, which clears its placement clock.
    let sandbox = start_on(pool, group_node).await?;
    crate::test_support::insert_snapshot(
        pool,
        &NewSnapshot::new(
            SnapshotId::new(),
            sandbox,
            SnapshotKind::Full,
            SnapshotState::Creating,
            OrgId::from_uuid(ORG_A),
            "s3://group-residue/upload?region=us-east-1".parse()?,
        )
        .with_source_node_id(Some(group_node)),
    )
    .await?;
    finish_suspend(pool, sandbox).await?;
    claim_user_restore(pool, sandbox).await?;
    let mut tx = pool.begin().await?;
    wake::record_pod_node_placement(&mut *tx, sandbox, off_group_node).await?;
    restore_lease::revert_restore_claim_retiring_placement(&mut *tx, sandbox).await?;
    tx.commit().await?;
    let row = pplx_space_sandbox_store::get(pool, sandbox)
        .await?
        .ok_or("the drifted sandbox's row is gone")?;
    if (row.lifecycle.as_str(), row.target_node_id) != ("suspended", Some(off_group_node)) {
        return Err(format!("{sandbox} didn't drift off the group").into());
    }

    let mut tx = Db::from(pool.clone()).begin().await?;
    let occupancy = group_occupancy_in_tx(&mut tx, group).await?;
    tx.commit().await?;
    assert_eq!(
        occupancy.local_snapshots, 1,
        "in-flight upload from a group node is group residue"
    );
    Ok(())
}

/// Releasing (or re-assigning) a restricted group resets the policy and
/// clears the allowlist in the same transaction.
#[tokio::test(flavor = "current_thread")]
async fn releasing_restricted_group_resets_policy_and_clears_compat() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.pool;
    let group = insert_node_group(
        &Db::from(pool.clone()),
        &group_name("org-a-restricted"),
        Some(OrgId::from_uuid(ORG_A)),
        NodeGroupTemplatePolicy::Restricted,
        false,
    )
    .await?;
    insert_template(pool, "base-generic", "generic", None).await?;
    let mut tx = Db::from(pool.clone()).begin().await?;
    replace_compat_in_tx(&mut tx, group, &["base-generic".to_string()]).await?;
    tx.commit().await?;

    let mut tx = Db::from(pool.clone()).begin().await?;
    update_group_org_in_tx(&mut tx, group, None, true).await?;
    tx.commit().await?;

    let store = AdminNodeGroupStore::new(pool.clone());
    let row = store.fetch(group).await?.expect("row");
    assert_eq!(row.org_id, None);
    assert_eq!(row.template_policy, NodeGroupTemplatePolicy::Default);
    assert!(
        !store
            .compat_templates_for(&[group])
            .await?
            .contains_key(&group),
        "allowlist must be cleared with the release"
    );
    Ok(())
}

/// Full-replace compat semantics, and the policy switch back to
/// `default` clears the allowlist so it cannot silently resurrect.
#[tokio::test(flavor = "current_thread")]
async fn compat_replace_and_policy_switch_clear() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.pool;
    let group = insert_node_group(
        &Db::from(pool.clone()),
        &group_name("org-a-restricted"),
        Some(OrgId::from_uuid(ORG_A)),
        NodeGroupTemplatePolicy::Restricted,
        false,
    )
    .await?;
    insert_template(pool, "base-generic", "generic", None).await?;
    insert_template(
        pool,
        "a-secret",
        "org_specific",
        Some(OrgId::from_uuid(ORG_A)),
    )
    .await?;

    let mut tx = Db::from(pool.clone()).begin().await?;
    let known = pplx_space_template_store::templates::share_lock_visibilities(
        &mut tx,
        &["a-secret".to_string(), "base-generic".to_string()],
    )
    .await?;
    assert_eq!(known.len(), 2);
    replace_compat_in_tx(
        &mut tx,
        group,
        &["a-secret".to_string(), "base-generic".to_string()],
    )
    .await?;
    tx.commit().await?;

    // Replace shrinks to one row.
    let mut tx = Db::from(pool.clone()).begin().await?;
    replace_compat_in_tx(&mut tx, group, &["a-secret".to_string()]).await?;
    tx.commit().await?;
    let store = AdminNodeGroupStore::new(pool.clone());
    assert_eq!(
        store
            .compat_templates_for(&[group])
            .await?
            .remove(&group)
            .unwrap_or_default(),
        vec!["a-secret".to_string()]
    );

    // Switching to `default` clears the rows.
    let mut tx = Db::from(pool.clone()).begin().await?;
    set_template_policy_in_tx(&mut tx, group, NodeGroupTemplatePolicy::Default).await?;
    tx.commit().await?;
    assert!(
        !store
            .compat_templates_for(&[group])
            .await?
            .contains_key(&group)
    );
    Ok(())
}

/// A `PUT .../compat` validation must serialize against a concurrent
/// narrowing visibility flip on the same template: without row locks on
/// the validation read, the flip can commit between validate and insert,
/// leaving another org's org-specific template in the allowlist — the
/// hard cross-org rule violated with no database constraint to catch it.
#[tokio::test(flavor = "current_thread")]
async fn compat_validation_serializes_against_concurrent_narrowing() -> TestResult {
    use pplx_space_template_model::TemplateVisibility;

    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.pool;
    let group = insert_node_group(
        &Db::from(pool.clone()),
        &group_name("org-a-restricted"),
        Some(OrgId::from_uuid(ORG_A)),
        NodeGroupTemplatePolicy::Restricted,
        false,
    )
    .await?;
    insert_template(pool, "victim", "generic", None).await?;

    // Compat transaction: lock the group, validate the allowlist. At
    // validation time the template is still generic, so it passes.
    let mut compat_tx = Db::from(pool.clone()).begin().await?;
    pplx_space_node_group_store::groups::lock_node_group(&mut compat_tx, group)
        .await?
        .expect("group row");
    let known = pplx_space_template_store::templates::share_lock_visibilities(
        &mut compat_tx,
        &["victim".to_string()],
    )
    .await?;
    assert!(
        known
            .iter()
            .all(|row| row.visibility == TemplateVisibility::Generic),
        "validation observes the pre-flip generic state"
    );

    // Concurrent narrowing flip to org B — the production sequence:
    // lock the template row, write visibility+owner, prune cross-org
    // compat rows, commit. With the validation read holding FOR SHARE
    // this blocks until the compat transaction commits, and the prune
    // then removes the freshly-inserted row; without it, the flip
    // commits immediately and the compat insert lands after the prune.
    let flip_pool = pool.clone();
    let flip = tokio::spawn(async move {
        let mut tx = flip_pool.begin().await?;
        pplx_space_template_store::templates::lock_visibility(&mut *tx, "victim").await?;
        pplx_space_template_store::templates::update_visibility(
            &mut *tx,
            "victim",
            TemplateVisibility::OrgSpecific,
            Some(OrgId::from_uuid(ORG_B)),
        )
        .await?;
        pplx_space_node_group_store::prune_cross_org_template_compat(
            &mut *tx,
            "victim",
            OrgId::from_uuid(ORG_B),
        )
        .await?;
        tx.commit().await?;
        Ok::<_, sqlx::Error>(())
    });
    // Let the flip task reach (and pre-fix: pass) its lock acquisition.
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;

    replace_compat_in_tx(&mut compat_tx, group, &["victim".to_string()]).await?;
    compat_tx.commit().await?;
    flip.await??;

    // Invariant: no group's allowlist may name another org's
    // org-specific template, regardless of interleaving.
    let store = AdminNodeGroupStore::new(pool.clone());
    let groups = store.list().await?;
    let ids: Vec<_> = groups.iter().map(|group| group.id).collect();
    let mut compat = store.compat_templates_for(&ids).await?;
    let mut cross_org = 0;
    for group in &groups {
        for name in compat.remove(&group.id).unwrap_or_default() {
            if let Some(template) =
                pplx_space_template_store::templates::access(pool, &name).await?
                && template.visibility == "org_specific"
                && template.org_id.map(OrgId::from_uuid) != group.org_id
            {
                cross_org += 1;
            }
        }
    }
    assert_eq!(
        cross_org, 0,
        "allowlist must never retain another org's org-specific template"
    );
    Ok(())
}

/// `nodes_count` in the row select reflects mirrored membership, and the
/// `nodes.node_group_id` FK blocks deleting a group that still has
/// nodes.
#[tokio::test(flavor = "current_thread")]
async fn delete_blocked_by_node_fk() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.pool;
    let group = insert_node_group(
        &Db::from(pool.clone()),
        &group_name("org-a-dedicated"),
        Some(OrgId::from_uuid(ORG_A)),
        NodeGroupTemplatePolicy::Default,
        false,
    )
    .await?;
    insert_node_in_group(pool, group).await?;

    let store = AdminNodeGroupStore::new(pool.clone());
    assert_eq!(store.fetch(group).await?.expect("row").nodes_count, 1);

    let mut tx = pool.begin().await?;
    let err = pplx_space_node_group_store::delete_node_group(&mut *tx, group)
        .await
        .unwrap_err();
    assert_eq!(
        violated_constraint(&err).as_deref(),
        Some("nodes_node_group_id_fkey")
    );
    tx.rollback().await?;
    pool.close().await;
    Ok(())
}

#[test]
fn scope_counts_invariant_matrix() {
    // (generic, dedicated, holds, can_create_dedicated, can_dedicate_generic, can_delete_generic)
    let cases = [
        (0, 0, true, false, false, false),
        (1, 0, true, true, false, true),
        (2, 0, true, true, true, true),
        (1, 1, true, true, false, false),
        (2, 1, true, true, true, true),
        (0, 1, false, false, false, false),
        (0, 2, false, false, false, false),
    ];

    for (generic, dedicated, holds, can_create, can_dedicate, can_delete) in cases {
        let counts = NodeGroupScopeCounts { generic, dedicated };
        assert_eq!(
            counts.preserves_generic_group_invariant(),
            holds,
            "{counts:?}"
        );
        assert_eq!(counts.allows_creating_dedicated(), can_create, "{counts:?}");
        assert_eq!(
            counts.allows_dedicating_generic(),
            can_dedicate,
            "{counts:?}"
        );
        assert_eq!(counts.allows_deleting_generic(), can_delete, "{counts:?}");
    }
}

/// `lock_generic_group_invariant` holds a transaction-scoped advisory lock until
/// commit/rollback so concurrent writers block (or hit `lock_timeout` as a
/// retryable lock-not-available error), and `scope_counts_in_tx` observes the
/// caller transaction's own uncommitted inserts.
#[tokio::test(flavor = "current_thread")]
async fn generic_group_invariant_lock_and_scope_counts_in_tx() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.pool;
    let db = Db::from(pool.clone());

    let mut tx1 = db.begin().await?;
    pplx_space_node_group_store::locks::lock_generic_group_invariant(&mut tx1).await?;
    let empty_counts = scope_counts_in_tx(&mut tx1).await?;
    assert_eq!(
        empty_counts,
        NodeGroupScopeCounts {
            generic: 0,
            dedicated: 0,
        }
    );
    assert!(!empty_counts.allows_creating_dedicated());

    // A dedicated group alone counts toward `dedicated`, never `generic`, so it
    // doesn't satisfy the generic-group prerequisite on its own.
    insert_node_group(
        &mut tx1,
        &group_name("workers-org-a"),
        Some(OrgId::from_uuid(ORG_A)),
        NodeGroupTemplatePolicy::Default,
        false,
    )
    .await?;
    let dedicated_only_counts = scope_counts_in_tx(&mut tx1).await?;
    assert_eq!(
        dedicated_only_counts,
        NodeGroupScopeCounts {
            generic: 0,
            dedicated: 1,
        }
    );
    assert!(!dedicated_only_counts.allows_creating_dedicated());

    // A non-default generic (`org_id IS NULL`) group satisfies `generic` without
    // needing `is_default = TRUE`.
    insert_node_group(
        &mut tx1,
        &group_name("workers-generic"),
        None,
        NodeGroupTemplatePolicy::Default,
        false,
    )
    .await?;
    let mixed_counts = scope_counts_in_tx(&mut tx1).await?;
    assert_eq!(
        mixed_counts,
        NodeGroupScopeCounts {
            generic: 1,
            dedicated: 1,
        }
    );
    assert!(mixed_counts.allows_creating_dedicated());

    let mut tx2 = db.begin().await?;
    let contended = acquire_generic_group_invariant_lock_bounded(
        &mut tx2,
        std::time::Duration::from_millis(50),
    )
    .await
    .expect_err("second transaction must time out via lowered local lock_timeout");
    assert!(
        contended.is_lock_not_available(),
        "expected 55P03 lock_not_available, got {contended:?}"
    );
    tx2.rollback().await?;

    tx1.commit().await?;

    let mut tx3 = db.begin().await?;
    acquire_generic_group_invariant_lock(&mut tx3).await?;
    let restored_timeout: String =
        sqlx::query_scalar(pplx_space_sql_locator::sql!("SHOW lock_timeout"))
            .fetch_one((&mut tx3).into_sqlx())
            .await?;
    assert_eq!(restored_timeout, "0");
    assert_eq!(
        scope_counts_in_tx(&mut tx3).await?,
        NodeGroupScopeCounts {
            generic: 1,
            dedicated: 1,
        }
    );
    tx3.commit().await?;

    pool.close().await;
    Ok(())
}
