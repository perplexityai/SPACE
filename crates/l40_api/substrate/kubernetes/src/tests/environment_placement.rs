//! The environment a sandbox pod records and, while the environment
//! placement gate is on, requires a node label for: the binding of what it
//! boots.

use pplx_space_accounts::{NodeId, SandboxOwner};
use pplx_space_db_test_fixtures::SEED_ORG_ID;
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_node_test_fixtures::insert_ready_worker_node;
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_sql_locator::sql;

use super::*;
use pplx_space_sandbox_pod::PodEnvironment;
use pplx_space_substrate_placement::environment_placement::EnvironmentPlacementGate;

type BoxError = Box<dyn std::error::Error + Send + Sync>;

const E0: &str = "sha256:0000000000000000000000000000000000000000000000000000000000000000";
const E1: &str = "sha256:1111111111111111111111111111111111111111111111111111111111111111";
const HASH: &str = "sha256:seed";
const URI: &str = "s3://synthetic-bucket/checkpoint?region=us-east-1";

fn reference(value: &str) -> EnvironmentReference {
    value.parse().unwrap()
}

/// `value` as on requires it.
fn required(value: &str) -> Option<PodEnvironment> {
    Some(PodEnvironment {
        reference: reference(value),
        required: true,
    })
}

/// Firecracker execution metadata bound to `environment`, or unbound.
pub(crate) fn execution(
    environment: Option<&str>,
) -> Result<pplx_space_execution_spec::ExecutionMetadata, BoxError> {
    let metadata = pplx_space_execution_spec::ExecutionMetadata::initial_firecracker(
        pplx_space_cpu_arch::Arch::X86_64,
        Vec::new(),
    );
    Ok(match environment {
        Some(environment) => metadata.with_environment(environment.parse()?),
        None => metadata,
    })
}

/// A sandbox row and its in-memory model, on template `seed` at [`HASH`],
/// whose release is bound to `release_environment`, with a ready checkpoint
/// at [`URI`] produced under `checkpoint_environment` and a published
/// execution under `published_environment`.
async fn sandbox(
    pool: &sqlx::PgPool,
    lifecycle: &str,
    release_environment: Option<&str>,
    checkpoint_environment: Option<&str>,
    published_environment: Option<&str>,
) -> Result<Sandbox, BoxError> {
    let id = SandboxId::new();
    insert_unplaced_k8s_sandbox(pool, id, lifecycle).await?;
    record_work(
        pool,
        id,
        release_environment,
        Some(checkpoint_environment),
        published_environment,
    )
    .await?;
    Ok(Sandbox {
        id,
        content_hash: Some(HASH.to_string()),
        ..test_sandbox_with_lifecycle(lifecycle)
    })
}

/// What sandbox `id`'s work records: template `seed`'s only release at
/// [`HASH`], bound to `release_environment`; when `checkpoint` is `Some`, a
/// ready checkpoint at [`URI`] produced under the environment it names; and
/// the stopped execution a node it's placed on published under
/// `published_environment`.
async fn record_work(
    pool: &sqlx::PgPool,
    id: SandboxId,
    release_environment: Option<&str>,
    checkpoint: Option<Option<&str>>,
    published_environment: Option<&str>,
) -> Result<(), BoxError> {
    use pplx_space_sandbox_teardown::direct::observed_publication::{
        PublishedObservedState, write_published_observed_states,
    };
    seed_template(pool).await?;
    pplx_space_template_release_store::removal::delete_releases_of_template(pool, "seed").await?;
    register_release(pool, HASH, release_environment).await?;
    if let Some(environment) = checkpoint {
        let mut snapshot = pplx_space_snapshot_store::NewSnapshot::new(
            pplx_space_snapshot_model::SnapshotId::new(),
            id,
            pplx_space_snapshot_model::SnapshotKind::Full,
            pplx_space_snapshot_model::SnapshotState::Ready,
            pplx_space_accounts::OrgId::from_uuid(SEED_ORG_ID),
            pplx_space_artifact_model::ExactStorageUri::parse(URI)?,
        );
        if let Some(environment) = environment {
            snapshot = snapshot.with_execution_metadata(
                pplx_space_execution_spec::SnapshotExecutionMetadata::new(execution(Some(
                    environment,
                ))?)?,
            );
        }
        let mut tx = pool.begin().await?;
        let (_, outcome) = pplx_space_snapshot_store::insert(&mut *tx, &snapshot).await?;
        tx.commit().await?;
        if outcome != pplx_space_snapshot_store::InsertOutcome::Created {
            return Err("the checkpoint was already registered".into());
        }
    }
    // A node publishes only the sandboxes placed on it.
    let node = NodeId::new();
    insert_ready_worker_node(pool, node).await?;
    pplx_space_sandbox_store::create::record_created_placement(pool, id, node).await?;
    let published = serde_json::to_value(execution(published_environment)?)?;
    let accepted = write_published_observed_states(
        pool,
        node,
        &[PublishedObservedState {
            sandbox_id: id,
            status: Some("stopped"),
            state_changed_at: None,
            template: None,
            runtime: Some("firecracker"),
            spaced_version: None,
            runtime_version: None,
            guest_os: None,
            guest_arch: None,
            state_format_name: None,
            state_format_version: None,
            execution_metadata: Some(&published),
            pid: None,
            namespace: None,
            uptime: None,
            sandbox_owner: None,
            sandbox_user: None,
            image_hash: None,
            snapshots_enabled: false,
            pool_template: None,
            failure_reason: None,
            observed_created_at: None,
            network_tx_bytes: None,
            network_rx_bytes: None,
            disk_usage_bytes: None,
            auto_lifecycle_authority: None,
            execution_generation: None,
            pod_uid: None,
        }],
    )
    .await?;
    if !matches!(accepted.as_slice(), [row] if row.inserted) {
        return Err("the node's publication wasn't recorded".into());
    }
    Ok(())
}

/// Register a release of `seed` at `hash`, as a template publication does:
/// bound to `environment`, or recorded without execution metadata. Its id.
/// A release of another environment at `hash` already there makes it a twin.
async fn register_release(
    pool: &sqlx::PgPool,
    hash: &str,
    environment: Option<&str>,
) -> Result<uuid::Uuid, BoxError> {
    let metadata = environment
        .map(|environment| -> Result<_, BoxError> {
            Ok(serde_json::to_value(execution(Some(environment))?)?)
        })
        .transpose()?;
    Ok(
        pplx_space_template_release_store::registration::insert_release(
            &mut *pool.acquire().await?,
            "seed",
            "fc",
            hash,
            None,
            metadata.as_ref(),
        )
        .await?
        .ok_or("the release conflicted")?
        .id,
    )
}

/// Template `seed` in the seed org: generic, present, with a deny-all
/// network policy. A template of that name already there is kept.
pub(crate) async fn seed_template(pool: &sqlx::PgPool) -> Result<(), BoxError> {
    pplx_space_template_store::templates::insert_if_absent(
        pool,
        pplx_space_template_store::templates::NewTemplate {
            id: pplx_space_template_model::TemplateId::new(),
            name: "seed",
            description: None,
            org_id: Some(pplx_space_accounts::OrgId::from_uuid(SEED_ORG_ID)),
            visibility: pplx_space_template_model::TemplateVisibility::Generic,
            network_policy: &pplx_space_net_common::NetworkPolicyV1::default(),
            desired_state: pplx_space_template_model::TemplateDesiredState::Present,
        },
    )
    .await?;
    Ok(())
}

/// The id of the release [`sandbox`] registers.
async fn seed_release(pool: &sqlx::PgPool) -> Result<uuid::Uuid, BoxError> {
    Ok(
        pplx_space_template_release_store::registration::first_registered_release_id(
            pool, "seed", HASH,
        )
        .await?
        .ok_or("no release of seed")?,
    )
}

fn restore() -> PodCreateContext<'static> {
    PodCreateContext::Restore(RestoreContext::UserRestore {
        suspend_restore_storage_uri: Some(URI),
        suspend_restore_source_node: None,
        direct_node_name: None,
        preferred_node_name: None,
        runtime_upgrade: None,
    })
}

#[tokio::test(flavor = "current_thread")]
async fn off_renders_no_environment_and_shadow_records_it_without_requiring_it()
-> Result<(), BoxError> {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox = sandbox(&db.pool, "suspended", Some(E1), Some(E1), Some(E1)).await?;
    let mut substrate = substrate_with_store(db.pool.clone());
    for (gate, expected) in [
        (EnvironmentPlacementGate::Off, None),
        (
            EnvironmentPlacementGate::Shadow,
            Some(PodEnvironment {
                reference: reference(E1),
                required: false,
            }),
        ),
        (EnvironmentPlacementGate::On, required(E1)),
    ] {
        substrate.k8s.environment_placement = gate;
        for context in [PodCreateContext::OnDemand, restore()] {
            assert_eq!(
                substrate
                    .resolve_pod_environment(&sandbox, &context)
                    .await?,
                expected,
                "{gate}"
            );
        }
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn on_requires_the_binding_of_what_the_pod_boots() -> Result<(), BoxError> {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let mut substrate = substrate_with_store(db.pool.clone());
    substrate.k8s.environment_placement = EnvironmentPlacementGate::On;

    // Each record is bound to a different environment, so the answer names
    // the one the pod boots.
    let suspended = sandbox(&db.pool, "suspended", Some(E1), Some(E0), None).await?;
    assert_eq!(
        substrate
            .resolve_pod_environment(&suspended, &PodCreateContext::OnDemand)
            .await?,
        required(E1),
        "an on-demand pod boots the template release"
    );
    assert_eq!(
        substrate
            .resolve_pod_environment(&suspended, &restore())
            .await?,
        required(E0),
        "a suspended sandbox restores its checkpoint"
    );
    let stopped = sandbox(&db.pool, "stopped", Some(E1), Some(E1), Some(E0)).await?;
    assert_eq!(
        substrate
            .resolve_pod_environment(&stopped, &restore())
            .await?,
        required(E0),
        "a stopped sandbox cold boots its published execution"
    );
    // The release is still bound to E1 here, so only the missing content
    // hash can make an on-demand pod unbound.
    let no_hash = Sandbox {
        content_hash: None,
        ..suspended
    };
    assert_eq!(
        substrate
            .resolve_pod_environment(&no_hash, &PodCreateContext::OnDemand)
            .await?,
        None,
        "a sandbox with no content hash names no release"
    );

    let unbound = sandbox(&db.pool, "suspended", None, None, None).await?;
    for context in [PodCreateContext::OnDemand, restore()] {
        assert_eq!(
            substrate
                .resolve_pod_environment(&unbound, &context)
                .await?,
            None,
            "unbound work requires no environment"
        );
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_pool_pod_records_its_release_binding_and_requires_it_only_when_on()
-> Result<(), BoxError> {
    use pplx_space_substrate_placement::environment_placement::pool_pod_environment;
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    sandbox(&db.pool, "suspended", Some(E1), None, None).await?;
    let release = seed_release(&db.pool).await?;
    for (gate, expected) in [
        (EnvironmentPlacementGate::Off, None),
        (
            EnvironmentPlacementGate::Shadow,
            Some(PodEnvironment {
                reference: reference(E1),
                required: false,
            }),
        ),
        (EnvironmentPlacementGate::On, required(E1)),
    ] {
        assert_eq!(
            pool_pod_environment(gate, &Db::from(db.pool.clone()), release, "seed", HASH).await?,
            expected,
            "{gate}"
        );
    }
    assert_eq!(
        pool_pod_environment(
            EnvironmentPlacementGate::On,
            &Db::from(db.pool.clone()),
            uuid::Uuid::now_v7(),
            "seed",
            "sha256:other"
        )
        .await?,
        None,
        "no such build"
    );
    Ok(())
}

/// A warm pool of a release's twin runs under the twin's environment, while
/// template work that names no release reads the original's, as before twins.
/// Twins exist once `idx_template_releases_template_name_hash_unique` is
/// dropped, which the contract migration does.
#[tokio::test(flavor = "current_thread")]
async fn a_pool_of_a_twin_runs_under_the_twin_binding() -> Result<(), BoxError> {
    use pplx_space_substrate_placement::environment_placement::pool_pod_environment;
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let mut substrate = substrate_with_store(db.pool.clone());
    substrate.k8s.environment_placement = EnvironmentPlacementGate::On;
    sandbox(&db.pool, "suspended", Some(E1), None, None).await?;
    let original = seed_release(&db.pool).await?;
    let twin = register_release(&db.pool, HASH, Some(E0)).await?;
    // Rewrite the table in environment order, which puts the twin (E0)
    // before the original (E1) in the heap and in every index's tie order,
    // so only an explicit original-first order answers with the original.
    sqlx::query(sql!(
        "CLUSTER template_releases USING template_releases_template_name_hash_environment_key"
    ))
    .execute(&db.pool)
    .await?;

    let gate = EnvironmentPlacementGate::On;
    assert_eq!(
        pool_pod_environment(gate, &Db::from(db.pool.clone()), twin, "seed", HASH).await?,
        required(E0),
        "the twin's pool"
    );
    assert_eq!(
        pool_pod_environment(gate, &Db::from(db.pool.clone()), original, "seed", HASH).await?,
        required(E1),
        "the original's pool"
    );
    assert_eq!(
        substrate.template_pod_environment("seed", HASH).await?,
        required(E1),
        "work that names no release reads the original"
    );
    Ok(())
}

/// A pod of a create renders the binding of the release the create resolves
/// to only with the gate on, when the pod requires it and the worker boots
/// it. In shadow the worker boots the named release's build, so its pod
/// records that release's binding.
#[tokio::test(flavor = "current_thread")]
async fn a_pod_renders_the_resolved_twin_only_with_the_gate_on() -> Result<(), BoxError> {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let mut substrate = substrate_with_store(db.pool.clone());
    sandbox(&db.pool, "suspended", Some(E1), None, None).await?;
    register_release(&db.pool, HASH, Some(E0)).await?;
    pplx_space_runtime_environment_policy_store::test_support::set_default_environment(
        &db.pool, E0,
    )
    .await?;

    substrate.k8s.environment_placement = EnvironmentPlacementGate::On;
    assert_eq!(
        substrate.template_pod_environment("seed", HASH).await?,
        required(E0),
        "with the gate on, the twin the create resolves to"
    );
    substrate.k8s.environment_placement = EnvironmentPlacementGate::Shadow;
    assert_eq!(
        substrate.template_pod_environment("seed", HASH).await?,
        Some(PodEnvironment {
            reference: reference(E1),
            required: false,
        }),
        "in shadow, the named release's binding"
    );
    Ok(())
}

/// With the gate on, a claimed warm pod is checked against the environment
/// its slot's release runs under, which the pool rendered it for, even once
/// the default moves creates to a twin bound elsewhere: a node that publishes
/// only the twin's environment doesn't vouch for the original's pod. A claim
/// that holds no slot release reads the release a create resolves to, the
/// twin, which the original's pod didn't boot.
#[tokio::test(flavor = "current_thread")]
async fn a_warm_pod_is_checked_against_its_slots_release_after_the_default_moves()
-> Result<(), BoxError> {
    use crate::adapter::PooledPodEnvironment;
    use k8s_openapi::api::core::v1::{Pod, PodSpec};
    use pplx_space_sandbox_pod::{
        ENVIRONMENT_REQUIRED_ANNOTATION_VALUE, ENVIRONMENT_USABLE_LABEL_VALUE,
        SANDBOX_ENVIRONMENT_ANNOTATION, SANDBOX_ENVIRONMENT_REQUIRED_ANNOTATION,
        SandboxPodConfigValues, environment_label_key,
    };
    use pplx_space_substrate::PooledExecutionClaim;
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    sandbox(&db.pool, "suspended", Some(E1), None, None).await?;
    let original = seed_release(&db.pool).await?;
    register_release(&db.pool, HASH, Some(E0)).await?;
    pplx_space_runtime_environment_policy_store::test_support::set_default_environment(
        &db.pool, E0,
    )
    .await?;
    let node = |name: &str, publishes: &str| {
        let mut labels = SandboxPodConfigValues::default()
            .base_node_selector()
            .into_labels();
        labels.insert(
            environment_label_key(&reference(publishes)),
            ENVIRONMENT_USABLE_LABEL_VALUE.to_string(),
        );
        (*node_with_network_slots(name, labels, Some(8), None, true, false)).clone()
    };
    let mut substrate = substrate_with_inventory_caches_and_pool(
        Vec::new(),
        vec![node("publishes-e1", E1), node("publishes-e0", E0)],
        db.pool.clone(),
    );
    substrate.k8s.environment_placement = EnvironmentPlacementGate::On;
    let claim = |template_release_id| PooledExecutionClaim {
        claim_id: uuid::Uuid::now_v7(),
        pool_slot_id: Some(uuid::Uuid::now_v7()),
        sandbox_id: SandboxId::new(),
        content_hash: HASH.to_string(),
        template_release_id,
        pod_name: "space-sbx-pooled-e1".to_string(),
        pod_uid: None,
        execution_generation: 1,
        pod_ip: "10.90.0.11".to_string(),
        vcpu: Some(4),
        memory_mib: Some(2048),
        disk_mib: None,
        disk_io_limits: Default::default(),
        active_node_id: None,
        route_identity: None,
    };
    // The pool rendered the original's pod with the gate on, so it tells
    // its shim to boot the original's environment.
    let pod_on = |node_name: &str| {
        SandboxPodView::from(Pod {
            metadata: kube::api::ObjectMeta {
                annotations: Some(
                    [
                        (SANDBOX_ENVIRONMENT_ANNOTATION.to_string(), E1.to_string()),
                        (
                            SANDBOX_ENVIRONMENT_REQUIRED_ANNOTATION.to_string(),
                            ENVIRONMENT_REQUIRED_ANNOTATION_VALUE.to_string(),
                        ),
                    ]
                    .into(),
                ),
                ..Default::default()
            },
            spec: Some(PodSpec {
                node_name: Some(node_name.to_string()),
                ..Default::default()
            }),
            ..Default::default()
        })
    };

    assert_eq!(
        substrate
            .pooled_pod_environment(
                "seed",
                &claim(Some(original)),
                Some(&pod_on("publishes-e1"))
            )
            .await?,
        PooledPodEnvironment::Admitted,
        "the original's pod on a node publishing the original's environment"
    );
    assert_eq!(
        substrate
            .pooled_pod_environment(
                "seed",
                &claim(Some(original)),
                Some(&pod_on("publishes-e0"))
            )
            .await?,
        PooledPodEnvironment::NotPublished,
        "the new default's environment doesn't vouch for the original's pod"
    );
    assert_eq!(
        substrate
            .pooled_pod_environment("seed", &claim(None), Some(&pod_on("publishes-e0")))
            .await?,
        PooledPodEnvironment::NotBooted,
        "a claim with no slot release reads the release creates resolve to, the E0 \
         twin, which the pod didn't boot"
    );
    Ok(())
}

/// A release that records no binding leaves template work the one every
/// node holding the build reports, as for a Direct pull-on-create, rather
/// than passing the gate as unbound.
#[tokio::test(flavor = "current_thread")]
async fn a_release_without_a_binding_takes_its_environment_from_the_build_inventory()
-> Result<(), BoxError> {
    use pplx_space_substrate_placement::environment_placement::pool_pod_environment;
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let mut substrate = substrate_with_store(db.pool.clone());
    substrate.k8s.environment_placement = EnvironmentPlacementGate::On;
    sandbox(&db.pool, "suspended", None, None, None).await?;
    assert_eq!(
        substrate.template_pod_environment("seed", HASH).await?,
        None,
        "nothing records a binding yet"
    );

    hold_build(&db.pool, E1).await?;
    assert_eq!(
        substrate.template_pod_environment("seed", HASH).await?,
        required(E1),
        "a cold create or an on-demand pod"
    );
    assert_eq!(
        pool_pod_environment(
            EnvironmentPlacementGate::On,
            &Db::from(db.pool.clone()),
            seed_release(&db.pool).await?,
            "seed",
            HASH
        )
        .await?,
        required(E1),
        "a warm-pool pod"
    );

    // A pod requires one label, so holders that disagree leave the work
    // unbound on Kubernetes.
    hold_build(&db.pool, E0).await?;
    assert_eq!(
        substrate.template_pod_environment("seed", HASH).await?,
        None,
        "the holders disagree"
    );
    Ok(())
}

/// Add a ready worker holding the seed build at `HASH`, bound to
/// `environment`.
async fn hold_build(pool: &sqlx::PgPool, environment: &str) -> Result<(), BoxError> {
    hold_build_at(pool, HASH, environment).await
}

async fn hold_build_at(
    pool: &sqlx::PgPool,
    content_hash: &str,
    environment: &str,
) -> Result<(), BoxError> {
    let holder = NodeId::new();
    insert_ready_worker_node(pool, holder).await?;
    // The holder's publication of the one build, as a node's inventory
    // upload records it.
    let accepted = pplx_space_node_template_inventory_store::upsert_published_templates(
        pool,
        holder,
        &serde_json::json!([{
            "template_name": "seed",
            "content_hash": content_hash,
            "runtime": "fc",
            "arch": "aarch64",
            "has_base_snapshot": true,
            "vcpu": 1,
            "memory_mib": 512,
            "guest_os": "linux",
            "state_format_name": "firecracker-snapshot",
            "state_format_version": "9.0.0",
            "execution_metadata": { "environment": environment }
        }]),
    )
    .await?;
    if !matches!(accepted.as_slice(), [build] if build.first_seen && build.changed) {
        return Err("the holder's build was not recorded as new".into());
    }
    Ok(())
}

/// A twin's build shares its original's template and hash, so a node
/// holding only the twin's build reports the twin's binding. With the
/// original recording none, that row mustn't bind the original's pool or
/// work that names no release: only the original's own holders can.
#[tokio::test(flavor = "current_thread")]
async fn a_twin_holder_doesnt_bind_an_unbound_original() -> Result<(), BoxError> {
    use pplx_space_substrate_placement::environment_placement::pool_pod_environment;
    const E2: &str = "sha256:2222222222222222222222222222222222222222222222222222222222222222";
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let mut substrate = substrate_with_store(db.pool.clone());
    substrate.k8s.environment_placement = EnvironmentPlacementGate::On;
    sandbox(&db.pool, "suspended", None, None, None).await?;
    let original = seed_release(&db.pool).await?;
    let twin = register_release(&db.pool, HASH, Some(E2)).await?;
    let gate = EnvironmentPlacementGate::On;

    hold_build(&db.pool, E2).await?;
    assert_eq!(
        pool_pod_environment(gate, &Db::from(db.pool.clone()), original, "seed", HASH).await?,
        None,
        "the original's pool, with only the twin's holder"
    );
    assert_eq!(
        substrate.template_pod_environment("seed", HASH).await?,
        None,
        "work that names no release, with only the twin's holder"
    );

    hold_build(&db.pool, E1).await?;
    assert_eq!(
        pool_pod_environment(gate, &Db::from(db.pool.clone()), original, "seed", HASH).await?,
        required(E1),
        "the original's pool takes its own holder's binding"
    );
    assert_eq!(
        substrate.template_pod_environment("seed", HASH).await?,
        required(E1),
        "work that names no release takes the original's holder's binding"
    );
    assert_eq!(
        pool_pod_environment(gate, &Db::from(db.pool.clone()), twin, "seed", HASH).await?,
        required(E2),
        "the twin's pool reads the twin's own binding"
    );
    Ok(())
}

/// A pool's content hash is its release's stored spelling, which is bare for a
/// release registered before the prefix was required. The holders' exclusion
/// still reads the bindings of the releases under `sha256:`, so a bare holder
/// row of a build bound elsewhere doesn't bind the bare original's pool.
#[tokio::test(flavor = "current_thread")]
async fn a_bare_originals_pool_excludes_bindings_under_the_prefixed_spelling()
-> Result<(), BoxError> {
    use pplx_space_substrate_placement::environment_placement::pool_pod_environment;
    const E2: &str = "sha256:2222222222222222222222222222222222222222222222222222222222222222";
    let bare = HASH.trim_start_matches("sha256:");
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    sandbox(&db.pool, "suspended", None, None, None).await?;
    let prefixed = seed_release(&db.pool).await?;
    // A registration of the prefixed build bound to E2 fills the release
    // recorded without evidence, under its row lock.
    let mut tx = db.pool.begin().await?;
    pplx_space_template_release_store::registration::lock_execution_metadata(&mut *tx, prefixed)
        .await?;
    if !pplx_space_template_release_store::registration::fill_execution_metadata(
        &mut *tx,
        prefixed,
        &serde_json::to_value(execution(Some(E2))?)?,
    )
    .await?
    {
        return Err("the prefixed release already records execution metadata".into());
    }
    tx.commit().await?;
    let original = register_release(&db.pool, bare, None).await?;

    hold_build_at(&db.pool, bare, E2).await?;
    assert_eq!(
        pool_pod_environment(
            EnvironmentPlacementGate::On,
            &Db::from(db.pool.clone()),
            original,
            "seed",
            bare
        )
        .await?,
        None,
        "the bare original's pool, with only a holder of the prefixed release's build"
    );
    Ok(())
}

/// An unbound release and one bound to the initial environment share the
/// legacy cache partition, so a node holding the build bound to the initial
/// environment holds the unbound release's build. While the old index stands
/// the two coexist only under the digest's two spellings. That holder still
/// binds the unbound original; a twin's holder under the other spelling
/// still doesn't.
#[tokio::test(flavor = "current_thread")]
async fn an_initial_environment_release_doesnt_hide_the_originals_holder() -> Result<(), BoxError> {
    use pplx_space_substrate_placement::environment_placement::pool_pod_environment;
    const E2: &str = "sha256:2222222222222222222222222222222222222222222222222222222222222222";
    let initial =
        pplx_space_execution_catalog::catalog::initial_environment_reference().to_string();
    let bare = HASH.trim_start_matches("sha256:");
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let mut substrate = substrate_with_store(db.pool.clone());
    substrate.k8s.environment_placement = EnvironmentPlacementGate::On;
    sandbox(&db.pool, "suspended", None, None, None).await?;
    let original = seed_release(&db.pool).await?;
    let pool = &db.pool;
    let insert_bound =
        |environment: String| async move { register_release(pool, bare, Some(&environment)).await };
    let gate = EnvironmentPlacementGate::On;

    insert_bound(initial.clone()).await?;
    hold_build(&db.pool, &initial).await?;
    assert_eq!(
        pool_pod_environment(gate, &Db::from(db.pool.clone()), original, "seed", HASH).await?,
        required(&initial),
        "the original's pool takes the initial environment's holder"
    );
    assert_eq!(
        substrate.template_pod_environment("seed", HASH).await?,
        required(&initial),
        "work that names no release takes the initial environment's holder"
    );

    insert_bound(E2.to_owned()).await?;
    hold_build(&db.pool, E2).await?;
    assert_eq!(
        pool_pod_environment(gate, &Db::from(db.pool.clone()), original, "seed", HASH).await?,
        required(&initial),
        "the original's pool, beside a twin's holder under the other spelling"
    );
    assert_eq!(
        substrate.template_pod_environment("seed", HASH).await?,
        required(&initial),
        "work that names no release, beside a twin's holder under the other spelling"
    );
    Ok(())
}

/// The environment has to reach the PodSpec on every context
/// `sandbox_pod_request` renders, as the node-group boundary does
/// (`every_pod_build_path_renders_the_node_group_boundary`): each arm passes
/// `common` through, so a dropped field renders an unbound pod.
#[tokio::test(flavor = "current_thread")]
async fn every_pod_build_path_renders_the_environment() {
    use pplx_space_sandbox_pod::{
        SANDBOX_ENVIRONMENT_ANNOTATION, build_sandbox_pod, environment_label_key,
    };
    let substrate = substrate_with_unreachable_store();
    let sandbox = test_sandbox_with_lifecycle("started");
    let execution = SandboxExecutionRow {
        generation: 1,
        pod_name: "space-sbx-env-g1".to_string(),
        pod_uid: None,
        pod_materialized: false,
        state: ActiveExecutionState::Creating,
        create_age_expired: false,
        updated_at: time::OffsetDateTime::UNIX_EPOCH,
        activation_attempt_id: None,
        route_activation_id: None,
    };
    let owner = SandboxOwner::platform_user(sandbox.user_id);
    for context in [
        PodCreateContext::OnDemand,
        PodCreateContext::Restore(RestoreContext::UserRestore {
            suspend_restore_storage_uri: None,
            suspend_restore_source_node: Some("source-node"),
            direct_node_name: Some("source-node"),
            preferred_node_name: None,
            runtime_upgrade: None,
        }),
        PodCreateContext::Restore(RestoreContext::Evacuation {
            stopped_materialization: None,
            suspend_restore_storage_uri: Some("s3://bucket/key"),
            extra_tolerations: &[],
            extra_required_affinity: None,
        }),
    ] {
        let request = substrate.sandbox_pod_request(
            &sandbox,
            &execution,
            crate::pod_ops::SandboxPodRequestInputs {
                sandbox_owner: &owner,
                auto_lifecycle_json: "{}",
                network_policy_json: "{}",
                network_policy_generation: 0,
                expected_network_policy_ref: None,
                egress_forward_rules: false,
                node_group_placement: None,
                environment: required(E1),
                client_id: None,
            },
            context,
        );
        let pod = build_sandbox_pod(&sandbox_pod_config(&substrate.k8s), request);
        assert_eq!(
            pod.metadata
                .annotations
                .as_ref()
                .unwrap()
                .get(SANDBOX_ENVIRONMENT_ANNOTATION)
                .map(String::as_str),
            Some(E1)
        );
        let key = environment_label_key(&reference(E1));
        let terms = pod
            .spec
            .as_ref()
            .and_then(|spec| spec.affinity.as_ref())
            .and_then(|affinity| affinity.node_affinity.as_ref())
            .and_then(|node_affinity| {
                node_affinity
                    .required_during_scheduling_ignored_during_execution
                    .as_ref()
            })
            .map(|selector| selector.node_selector_terms.clone())
            .unwrap_or_default();
        assert!(!terms.is_empty());
        for term in terms {
            assert!(
                term.match_expressions
                    .unwrap_or_default()
                    .iter()
                    .any(|expression| expression.key == key)
            );
        }
    }
}

/// A drain's stopped re-placement claims the row to `restoring`
/// (`claim_evacuation_restore`), so the lifecycle no longer says the sandbox
/// is stopped while its pod cold boots the pinned disk artifact. The stopped
/// materialization is what names that work: the disk snapshot's binding, or,
/// where it records none, the execution the sandbox last published.
#[tokio::test(flavor = "current_thread")]
async fn a_stopped_replacement_requires_its_pinned_disk_environment_while_restoring()
-> Result<(), BoxError> {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let mut substrate = substrate_with_store(db.pool.clone());
    substrate.k8s.environment_placement = EnvironmentPlacementGate::On;
    let restoring = sandbox(&db.pool, "restoring", Some(E1), Some(E1), Some(E0)).await?;
    let excluded: Vec<String> = Vec::new();
    let artifact_id = pplx_space_snapshot_model::LocalArtifactId::new();
    let evacuation = |stopped| {
        PodCreateContext::Restore(RestoreContext::Evacuation {
            stopped_materialization: stopped,
            suspend_restore_storage_uri: Some(URI),
            extra_tolerations: &[],
            extra_required_affinity: None,
        })
    };
    let pinned = || {
        evacuation(Some(pplx_space_sandbox_pod::StoppedMaterialization {
            artifact_id,
            excluded_node_names: &excluded,
        }))
    };
    assert_eq!(
        substrate
            .resolve_pod_environment(&restoring, &pinned())
            .await?,
        required(E0),
        "a disk that records no binding boots the published execution"
    );
    assert_eq!(
        substrate
            .resolve_pod_environment(&restoring, &evacuation(None))
            .await?,
        required(E1),
        "a suspended evacuation restores its checkpoint"
    );

    register_disk_artifact(&db.pool, restoring.id, artifact_id, E1).await?;
    // The source node's deletion takes the published execution with it.
    pplx_space_sandbox_teardown::observed_states::delete(&db.pool, restoring.id).await?;
    assert_eq!(
        substrate
            .resolve_pod_environment(&restoring, &pinned())
            .await?,
        required(E1),
        "the pinned disk's own binding outlives its source node"
    );
    Ok(())
}

/// Register sandbox `id`'s stop disk artifact `artifact_id`, produced under
/// `environment`, as a ready disk snapshot.
async fn register_disk_artifact(
    pool: &sqlx::PgPool,
    id: SandboxId,
    artifact_id: pplx_space_snapshot_model::LocalArtifactId,
    environment: &str,
) -> Result<(), BoxError> {
    use pplx_space_snapshot_model::{ArtifactKind, ArtifactOrigin, SnapshotKind, SnapshotState};
    let snapshot_id = pplx_space_snapshot_model::SnapshotId::new();
    let snapshot = pplx_space_snapshot_store::NewSnapshot::new(
        snapshot_id,
        id,
        SnapshotKind::Disk,
        SnapshotState::Ready,
        pplx_space_accounts::OrgId::from_uuid(SEED_ORG_ID),
        pplx_space_artifact_model::ExactStorageUri::parse(&format!(
            "s3://synthetic-bucket/disk/{snapshot_id}?region=us-east-1"
        ))?,
    )
    .with_artifact(pplx_space_snapshot_store::SnapshotArtifact::new(
        Some(artifact_id),
        ArtifactKind::Disk,
        ArtifactOrigin::Stop,
        None,
    )?)
    .with_execution_metadata(pplx_space_execution_spec::SnapshotExecutionMetadata::new(
        execution(Some(environment))?,
    )?);
    let mut tx = pool.begin().await?;
    let (_, outcome) = pplx_space_snapshot_store::insert(&mut *tx, &snapshot).await?;
    tx.commit().await?;
    if outcome != pplx_space_snapshot_store::InsertOutcome::Created {
        return Err("the disk snapshot was already registered".into());
    }
    Ok(())
}

/// Off renders no environment even for a caller that doesn't check the gate
/// first.
#[test]
fn pod_environment_follows_the_gate() {
    use pplx_space_substrate_placement::environment_placement::pod_environment;
    assert_eq!(
        pod_environment(EnvironmentPlacementGate::Off, reference(E1)),
        None
    );
    assert_eq!(
        pod_environment(EnvironmentPlacementGate::Shadow, reference(E1)),
        Some(PodEnvironment {
            reference: reference(E1),
            required: false,
        })
    );
    assert_eq!(
        pod_environment(EnvironmentPlacementGate::On, reference(E1)),
        required(E1)
    );
}

/// The environment of `pod`, a captured pod create: its annotation, and
/// whether every required node-affinity term requires its label.
pub(crate) fn created_pod_environment(pod: &serde_json::Value) -> (Option<String>, bool) {
    use pplx_space_sandbox_pod::SANDBOX_ENVIRONMENT_ANNOTATION;
    let annotation = pod
        .pointer("/metadata/annotations")
        .and_then(|annotations| annotations.get(SANDBOX_ENVIRONMENT_ANNOTATION))
        .and_then(serde_json::Value::as_str)
        .map(str::to_string);
    let terms = pod
        .pointer(
            "/spec/affinity/nodeAffinity/requiredDuringSchedulingIgnoredDuringExecution/nodeSelectorTerms",
        )
        .and_then(serde_json::Value::as_array)
        .cloned()
        .unwrap_or_default();
    let required = annotation.as_deref().is_some_and(|recorded| {
        let key = pplx_space_sandbox_pod::environment_label_key(&reference(recorded));
        !terms.is_empty()
            && terms.iter().all(|term| {
                term.get("matchExpressions")
                    .and_then(serde_json::Value::as_array)
                    .is_some_and(|expressions| {
                        expressions.iter().any(|expression| {
                            expression.get("key").and_then(serde_json::Value::as_str)
                                == Some(key.as_str())
                        })
                    })
            })
    });
    (annotation, required)
}

/// `ensure_pod_exists` resolves the environment and hands it to the pod it
/// creates: a started sandbox with no prior state materializes on demand,
/// which boots the template release.
#[tokio::test(flavor = "current_thread")]
async fn a_materialized_on_demand_pod_requires_its_release_environment() -> Result<(), BoxError> {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let id = SandboxId::new();
    // A started sandbox of `seed` at `HASH`, as a create records it:
    // `ensure_pod_exists` builds from the row it re-reads.
    seed_template(&db.pool).await?;
    pplx_space_sandbox_store::create::insert_unplaced(
        &db.pool,
        &pplx_space_sandbox_store::SandboxCreate {
            id,
            name: None,
            user_id: pplx_space_accounts::UserId::from_uuid(
                pplx_space_db_test_fixtures::SEED_USER_ID,
            ),
            org_id: pplx_space_accounts::OrgId::from_uuid(SEED_ORG_ID),
            managed_by: "k8s",
            template: "seed",
            content_hash: HASH,
            vcpu: None,
            memory_mib: None,
            disk_mib: None,
            disk_io_limits: Default::default(),
            env: &std::collections::BTreeMap::new(),
            metadata: &std::collections::BTreeMap::new(),
            auto_lifecycle: &pplx_space_auto_lifecycle::AutoLifecyclePolicy::default(),
            network_policy_override_json: None,
            egress_profiles: &[],
            activating_client_id: None,
        },
        false,
        None,
        0,
    )
    .await?;
    if !pplx_space_sandbox_store::action_stamp::stamp_started_after_start(
        &db.pool,
        id,
        pplx_space_sandbox_store::action_stamp::StartSubstrate::ClaimsRestoring,
    )
    .await?
    {
        return Err("the create didn't start".into());
    }
    // No prior state, so the recovery materializes on demand rather than
    // restoring: only the release binding is left.
    record_work(&db.pool, id, Some(E1), None, None).await?;
    pplx_space_sandbox_teardown::observed_states::delete(&db.pool, id).await?;
    // The execution the recovery tracks: generation 2, its pod running,
    // after generation 1 was replaced.
    {
        use pplx_space_sandbox_store::k8s_executions::{claim, materialize, retire};
        claim::insert_creating_claim(&db.pool, id, 1, "space-sbx-environment-g1", "space")
            .await?
            .ok_or("the first claim conflicted")?;
        if !retire::finish_generation(&db.pool, id, 1, "replaced").await? {
            return Err("no first execution to replace".into());
        }
        claim::insert_creating_claim(&db.pool, id, 2, "space-sbx-environment-g2", "space")
            .await?
            .ok_or("the second claim conflicted")?;
        if !materialize::record_pod_metadata(
            &db.pool,
            id,
            2,
            Some("environment-g2-uid"),
            Some("10.0.0.2"),
        )
        .await?
        {
            return Err("no execution to record the pod on".into());
        }
    }
    let sandbox = pplx_space_substrate::fetch_sandbox(&db.pool, id)
        .await?
        .expect("the seeded sandbox");
    let generation = match substrate_with_store(db.pool.clone())
        .store
        .claim_started_recovery(sandbox.id)
        .await?
    {
        StartedRecoveryClaim::ExistingExecution { generation } => generation,
        claim => panic!("expected the tracked execution's recovery claim, got {claim:?}"),
    };
    let creates = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let mut substrate = substrate_with_store_and_client(
        db.pool.clone(),
        mock_kubernetes_client(std::sync::Arc::clone(&creates)),
    );
    substrate.k8s.environment_placement = EnvironmentPlacementGate::On;

    substrate
        .ensure_pod_exists(
            &sandbox,
            None,
            None,
            None,
            PodMaterializationOwnership::new(
                Some(StartedRecoveryOwnership::ExistingExecution { generation }),
                None,
                None,
            ),
        )
        .await
        .map_err(|error| error.into_error())?;

    let creates = creates.lock().unwrap();
    let [pod] = creates.as_slice() else {
        panic!("expected one pod create, got {}", creates.len());
    };
    assert_eq!(
        pod.pointer("/metadata/annotations")
            .and_then(|annotations| {
                annotations.get(pplx_space_sandbox_pod::SANDBOX_CHECKPOINT_ANNOTATION)
            }),
        None,
        "an on-demand pod restores no checkpoint"
    );
    assert_eq!(created_pod_environment(pod), (Some(E1.to_string()), true));
    Ok(())
}

/// The cross-node re-drive builds its successor from scratch, so it resolves
/// the environment itself: the successor of a suspended sandbox's restore
/// requires the checkpoint's environment.
#[tokio::test(flavor = "current_thread")]
async fn a_cross_node_redrive_successor_requires_its_checkpoint_environment() -> Result<(), BoxError>
{
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox = sandbox(&db.pool, "restoring", Some(E1), Some(E0), Some(E1)).await?;
    let creates = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let mut substrate = substrate_with_store_and_client(
        db.pool.clone(),
        mock_kubernetes_client(std::sync::Arc::clone(&creates)),
    );
    substrate.k8s.environment_placement = EnvironmentPlacementGate::On;
    let claim = substrate
        .store
        .ensure_active_execution_claim(sandbox.id)
        .await?;

    // The pinned predecessor is already gone (the GET answers 404), so the
    // re-drive goes straight to the successor.
    let _ = substrate
        .redrive_unschedulable_restore_cross_node_recorded(
            crate::metrics::sandbox::restore::RedrivePath::Retry,
            &sandbox,
            &claim,
            SandboxLifecycle::Restoring,
            Some("source-node"),
            Some(URI),
            None,
            None,
            None,
        )
        .await;

    let creates = creates.lock().unwrap();
    let [pod] = creates.as_slice() else {
        panic!("expected one successor create, got {}", creates.len());
    };
    assert_eq!(created_pod_environment(pod), (Some(E0.to_string()), true));
    Ok(())
}

/// A failed read of the work's record places the pod as off would in
/// shadow, and fails it on, for template work and a restore alike.
#[tokio::test(flavor = "current_thread")]
async fn shadow_places_work_whose_record_it_cannot_read_as_off_would() {
    let mut substrate = substrate_with_unreachable_store();
    let sandbox = Sandbox {
        content_hash: Some(HASH.to_string()),
        ..test_sandbox_with_lifecycle("suspended")
    };
    for context in [PodCreateContext::OnDemand, restore()] {
        substrate.k8s.environment_placement = EnvironmentPlacementGate::Shadow;
        assert_eq!(
            substrate
                .resolve_pod_environment(&sandbox, &context)
                .await
                .expect("shadow places as off"),
            None
        );
        substrate.k8s.environment_placement = EnvironmentPlacementGate::On;
        assert!(
            substrate
                .resolve_pod_environment(&sandbox, &context)
                .await
                .is_err(),
            "on fails the build"
        );
    }
}

/// A stopped sandbox's own start boots its current disk artifact, whose
/// record outlives the node the sandbox stopped on: deleting that node
/// removes the published execution, and the disk's binding still applies.
#[tokio::test(flavor = "current_thread")]
async fn a_stopped_start_requires_its_disk_environment_after_the_published_execution_is_gone()
-> Result<(), BoxError> {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let mut substrate = substrate_with_store(db.pool.clone());
    substrate.k8s.environment_placement = EnvironmentPlacementGate::On;
    let stopped = sandbox(&db.pool, "stopped", Some(E0), Some(E0), Some(E0)).await?;
    let artifact_id = pplx_space_snapshot_model::LocalArtifactId::new();
    let mut tx = db.pool.begin().await?;
    pplx_space_sandbox_store::artifact_marker::set_current_local_artifact(
        &mut *tx,
        stopped.id,
        Some((artifact_id, pplx_space_snapshot_model::ArtifactKind::Disk)),
        pplx_space_snapshot_model::ArtifactOrigin::Stop,
    )
    .await?;
    tx.commit().await?;
    register_disk_artifact(&db.pool, stopped.id, artifact_id, E1).await?;
    pplx_space_sandbox_teardown::observed_states::delete(&db.pool, stopped.id).await?;

    assert_eq!(
        substrate
            .resolve_pod_environment(&stopped, &restore())
            .await?,
        required(E1)
    );
    Ok(())
}

/// A restore pinned to its source node skips kube-scheduler, and kubelet's
/// refusal there is terminal, so with the gate on the restore is refused
/// before any pod exists when the reflector shows the source node not
/// publishing the environment. A node the cache doesn't have keeps the pin.
#[tokio::test(flavor = "current_thread")]
async fn a_pinned_restore_is_refused_before_its_pod_when_the_source_node_lacks_the_environment()
-> Result<(), BoxError> {
    use pplx_space_sandbox_pod::{
        ENVIRONMENT_USABLE_LABEL_VALUE, SandboxPodConfigValues, environment_label_key,
    };
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let suspended = sandbox(&db.pool, "suspended", Some(E1), Some(E1), None).await?;
    let node = |name: &str, publishes: Option<&str>| {
        let mut labels = SandboxPodConfigValues::default()
            .base_node_selector()
            .into_labels();
        if let Some(environment) = publishes {
            labels.insert(
                environment_label_key(&reference(environment)),
                ENVIRONMENT_USABLE_LABEL_VALUE.to_string(),
            );
        }
        (*node_with_network_slots(name, labels, Some(8), None, true, false)).clone()
    };
    let mut substrate = substrate_with_inventory_caches_and_pool(
        Vec::new(),
        vec![
            node("publishes-e1", Some(E1)),
            node("publishes-e0", Some(E0)),
        ],
        db.pool.clone(),
    );
    substrate.k8s.environment_placement = EnvironmentPlacementGate::On;
    let pinned = |node_name| {
        PodCreateContext::Restore(RestoreContext::UserRestore {
            suspend_restore_storage_uri: Some(URI),
            suspend_restore_source_node: Some(node_name),
            direct_node_name: Some(node_name),
            preferred_node_name: None,
            runtime_upgrade: None,
        })
    };

    assert_eq!(
        substrate
            .resolve_pod_environment(&suspended, &pinned("publishes-e1"))
            .await?,
        required(E1)
    );
    let refused = substrate
        .resolve_pod_environment(&suspended, &pinned("publishes-e0"))
        .await
        .expect_err("the source node doesn't publish E1");
    assert!(
        matches!(&refused, SubstrateError::Conflict { message } if message.contains("publishes-e0")),
        "{refused:?}"
    );
    assert_eq!(
        substrate
            .resolve_pod_environment(&suspended, &pinned("not-in-the-cache"))
            .await?,
        required(E1),
        "kubelet stays the backstop for a node the cache doesn't have"
    );
    substrate.k8s.environment_placement = EnvironmentPlacementGate::Shadow;
    assert!(
        substrate
            .resolve_pod_environment(&suspended, &pinned("publishes-e0"))
            .await
            .is_ok(),
        "shadow places as off"
    );
    Ok(())
}

/// With `restore_source_node_hard_pin` on, `sandbox_node_affinity` repeats the
/// required environment into every ORed `metadata.name` term of the restore
/// shortlist. Out-of-environment fallbacks must be filtered before the
/// shortlist is capped — and before `node_services_signal_trustworthy` scores
/// the candidate set — while `off` and `shadow` leave fallbacks untouched.
#[tokio::test(flavor = "current_thread")]
async fn restore_shortlist_drops_fallbacks_without_the_required_environment() {
    use pplx_space_sandbox_pod::{
        ENVIRONMENT_USABLE_LABEL_VALUE, NODE_SERVICES_NOT_READY_VALUE, NODE_SERVICES_READY_LABEL,
        NODE_SERVICES_READY_VALUE, SandboxPodConfigValues, build_sandbox_pod,
        environment_label_key,
    };
    let config = SandboxPodConfigValues {
        restore_source_node_hard_pin: true,
        node_services_ready_affinity: true,
        ..SandboxPodConfigValues::default()
    };
    let node = |name: &str, publishes: Option<&str>, services_ready: bool| {
        let mut labels = config.base_node_selector().into_labels();
        if let Some(environment) = publishes {
            labels.insert(
                environment_label_key(&reference(environment)),
                ENVIRONMENT_USABLE_LABEL_VALUE.to_string(),
            );
        }
        labels.insert(
            NODE_SERVICES_READY_LABEL.to_string(),
            if services_ready {
                NODE_SERVICES_READY_VALUE
            } else {
                NODE_SERVICES_NOT_READY_VALUE
            }
            .to_string(),
        );
        node_with_network_slots(name, labels, Some(8), None, true, false)
    };
    let mut nodes = vec![
        node("e1-ready", Some(E1), true),
        node("e1-rolling-a", Some(E1), false),
        node("e1-rolling-b", Some(E1), false),
        node("e1-rolling-c", Some(E1), false),
        node("unlabeled-env", None, true),
    ];
    for idx in 0..20 {
        nodes.push(node(&format!("e0-ready-{idx}"), Some(E0), true));
    }
    let substrate = substrate_with_node_cache_and_config(&nodes, true, config.clone());
    let shadow = Some(PodEnvironment {
        reference: reference(E1),
        required: false,
    });

    for non_requiring in [None, shadow] {
        let shortlist = substrate.restore_node_shortlist(
            SandboxId::new(),
            "source-node",
            None,
            non_requiring.as_ref(),
            false,
        );
        assert!(shortlist.iter().any(|name| name == "e0-ready-0"));
        assert!(shortlist.iter().any(|name| name == "unlabeled-env"));
    }

    let on = required(E1);
    let shortlist =
        substrate.restore_node_shortlist(SandboxId::new(), "source-node", None, on.as_ref(), false);
    assert_eq!(shortlist[0], "source-node");
    for expected in ["e1-ready", "e1-rolling-a", "e1-rolling-b", "e1-rolling-c"] {
        assert!(
            shortlist.iter().any(|name| name == expected),
            "{expected} must survive candidate-set readiness suppression: {shortlist:?}"
        );
    }
    assert!(
        !shortlist
            .iter()
            .any(|name| name.starts_with("e0-ready-") || name == "unlabeled-env"),
        "out-of-environment nodes must not occupy shortlist slots: {shortlist:?}"
    );

    let sandbox = test_sandbox_with_lifecycle("suspended");
    let execution = SandboxExecutionRow {
        generation: 2,
        pod_name: "space-sbx-upgrade-shortlist-g2".to_string(),
        pod_uid: None,
        pod_materialized: false,
        state: ActiveExecutionState::Creating,
        create_age_expired: false,
        updated_at: time::OffsetDateTime::UNIX_EPOCH,
        activation_attempt_id: None,
        route_activation_id: None,
    };
    let owner = SandboxOwner::platform_user(sandbox.user_id);
    let request = substrate.sandbox_pod_request(
        &sandbox,
        &execution,
        crate::pod_ops::SandboxPodRequestInputs {
            sandbox_owner: &owner,
            auto_lifecycle_json: "{}",
            network_policy_json: "{}",
            network_policy_generation: 0,
            expected_network_policy_ref: None,
            egress_forward_rules: false,
            node_group_placement: None,
            environment: required(E1),
            client_id: None,
        },
        PodCreateContext::Restore(RestoreContext::UserRestore {
            suspend_restore_storage_uri: Some(URI),
            suspend_restore_source_node: Some("source-node"),
            direct_node_name: None,
            preferred_node_name: Some("source-node"),
            runtime_upgrade: None,
        }),
    );
    let pod = build_sandbox_pod(&sandbox_pod_config(&substrate.k8s), request);
    let rendered_names: Vec<String> = pod
        .spec
        .as_ref()
        .and_then(|spec| spec.affinity.as_ref())
        .and_then(|affinity| affinity.node_affinity.as_ref())
        .and_then(|na| {
            na.required_during_scheduling_ignored_during_execution
                .as_ref()
        })
        .map(|selector| {
            selector
                .node_selector_terms
                .iter()
                .flat_map(|term| term.match_fields.clone().unwrap_or_default())
                .filter(|expr| expr.key == "metadata.name")
                .flat_map(|expr| expr.values.unwrap_or_default())
                .collect()
        })
        .unwrap_or_default();
    assert!(rendered_names.iter().any(|name| name == "source-node"));
    assert!(rendered_names.iter().any(|name| name == "e1-ready"));
    assert!(
        !rendered_names
            .iter()
            .any(|name| name.starts_with("e0-ready-") || name == "unlabeled-env"),
        "rendered pod shortlist must exclude E0-only and unlabeled fallbacks: {rendered_names:?}"
    );
}
