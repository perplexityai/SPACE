//! The legacy checks the environment match replaces under on, and the ones it keeps.

use super::*;

#[tokio::test(flavor = "current_thread")]
async fn on_replaces_the_format_check_for_bound_work() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    // Every node loads format 9; the templates' base snapshots are format 12.
    let nodes = seed_nodes(&fixture.pool, "9.0.0").await?;
    inventory_templates(
        &fixture.pool,
        &nodes.ready().into_iter().chain([nodes.degraded]).collect(),
        "12.0.0",
    )
    .await?;

    for (template, environment) in TEMPLATES {
        for gate in [Off, Shadow] {
            assert_eq!(
                cached_create(
                    &gated(&fixture, gate),
                    template,
                    CreateBootMode::BaseSnapshot
                )
                .await?,
                BTreeSet::new(),
                "{template}: {gate} keeps the major-version check"
            );
        }
        let expected = if environment.is_some() {
            nodes.admitted(environment)
        } else {
            BTreeSet::new()
        };
        assert_eq!(
            cached_create(&gated(&fixture, On), template, CreateBootMode::BaseSnapshot).await?,
            expected,
            "{template}, on"
        );
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn on_restores_a_bound_checkpoint_without_the_format_check() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    // Every node loads format 9; the checkpoint is format 12.
    let nodes = seed_nodes(&fixture.pool, "9.0.0").await?;

    for (source, environment, expected_on) in [
        (
            nodes.good_e1,
            Some(E1),
            (Some(nodes.good_e1), BTreeSet::new()),
        ),
        (
            nodes.old_build,
            Some(E1),
            (None, BTreeSet::from([nodes.good_e1])),
        ),
        (
            nodes.old_build,
            Some(E0),
            (None, BTreeSet::from([nodes.good_e0])),
        ),
        (nodes.good_e1, None, (None, BTreeSet::new())),
    ] {
        let sandbox_id = suspended_sandbox(&fixture.pool, source, environment, "12.0.0").await?;
        for gate in [Off, Shadow] {
            assert_eq!(
                restore(&fixture, gate, sandbox_id).await?.0,
                (None, BTreeSet::new()),
                "{environment:?}: {gate} keeps the major-version check"
            );
        }
        assert_eq!(
            restore(&fixture, On, sandbox_id).await?.0,
            expected_on,
            "{environment:?} from {source}, on"
        );
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn on_replaces_the_component_check_for_bound_work() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    // The node has evidence for E1, but its legacy component inventory lacks
    // the kernel every template's build records, as a managed environment's
    // kernel is.
    // A degraded node with the same evidence and inventory is one only the
    // last-known fallback returns, so each statement's bypass shows on its own.
    let node = seed_node(
        &fixture.pool,
        "127.0.0.1:1",
        SnapshotSeed::default(),
        &[E1],
        "9.0.0",
    )
    .await?;
    let degraded = seed_node(
        &fixture.pool,
        "127.0.0.1:2",
        SnapshotSeed::default(),
        &[E1],
        "9.0.0",
    )
    .await?;
    degrade(&fixture.pool, degraded).await?;
    inventory_templates(&fixture.pool, &BTreeSet::from([node, degraded]), "9.0.0").await?;
    for holder in [node, degraded] {
        for (template, _) in TEMPLATES {
            publish_template_components(&fixture.pool, holder, template, &[("kernel", "6.18.44")])
                .await?;
        }
    }

    for gate in [Off, Shadow] {
        for (template, _) in TEMPLATES {
            assert_eq!(
                cached_create(&gated(&fixture, gate), template, CreateBootMode::Cold).await?,
                BTreeSet::new(),
                "{template}: {gate} keeps the component check"
            );
            assert_eq!(
                pooled(&gated(&fixture, gate), template).await?,
                BTreeSet::new(),
                "{template} pool: {gate} keeps the component check"
            );
        }
    }
    let on = gated(&fixture, On);
    assert_eq!(
        cached_create(&on, BOUND_E1, CreateBootMode::Cold).await?,
        BTreeSet::from([node]),
        "evidence listing E1 stands in for the component check"
    );
    assert_eq!(pooled(&on, BOUND_E1).await?, BTreeSet::from([node]));
    assert_eq!(
        cached_create(&on, UNBOUND, CreateBootMode::Cold).await?,
        BTreeSet::new(),
        "unbound work keeps the component check"
    );
    assert_eq!(pooled(&on, UNBOUND).await?, BTreeSet::new());

    // Without the ready node, only the last-known fallback can place it.
    forget_templates(&fixture.pool, node).await?;
    assert_eq!(
        cached_create(&on, BOUND_E1, CreateBootMode::Cold).await?,
        BTreeSet::from([degraded]),
        "the last-known fallback's environment match stands in for it too"
    );
    assert_eq!(
        cached_create(&gated(&fixture, Off), BOUND_E1, CreateBootMode::Cold).await?,
        BTreeSet::new()
    );

    // Mixed-version safety: when a newer worker certifies an environment (`E1`
    // here isn't in the compiled catalog) and publishes its managed stock
    // kernel with a SHA-256 digest in `node_template_components` only, cached,
    // pooled, and last-known placement still rely on `usable_environment_refs`.
    publish_template_builds(
        &fixture.pool,
        node,
        HASH,
        "fc",
        "9.0.0",
        1,
        &[(BOUND_E1, Some(E1))],
    )
    .await?;
    let newer_stock = format!("sha256:{}", "e1".repeat(32));
    for holder in [node, degraded] {
        pplx_space_node_template_inventory_store::upsert_published_template_components(
            &fixture.pool,
            holder,
            &serde_json::json!([{
                "template_name": BOUND_E1,
                "content_hash": HASH,
                "execution_components": [{"kind": "kernel", "role_key": "boot", "version": "6.18.44", "digest": newer_stock, "format": "vmlinux"}],
            }]),
        )
        .await?;
    }
    assert_eq!(
        cached_create(&on, BOUND_E1, CreateBootMode::Cold).await?,
        BTreeSet::from([node]),
    );
    assert_eq!(pooled(&on, BOUND_E1).await?, BTreeSet::from([node]));
    forget_templates(&fixture.pool, node).await?;
    assert_eq!(
        cached_create(&on, BOUND_E1, CreateBootMode::Cold).await?,
        BTreeSet::from([degraded]),
    );
    Ok(())
}

/// A part of the legacy runtime projection a node lacks.
#[derive(Clone, Copy, Debug)]
enum Missing {
    /// Runtime installations, none of them Firecracker.
    FcInstallation,
    /// A guest row for the other runtime the work asks for.
    Guest,
}

impl Missing {
    /// The runtime the work asks for.
    fn runtime(self) -> &'static str {
        match self {
            Self::FcInstallation => "fc",
            Self::Guest => "other",
        }
    }

    /// Apply the gap to `node`, which holds `builds` (each a template and
    /// the environment its build is bound to) at [`HASH`] in format 9.0.0.
    async fn apply(
        self,
        pool: &PgPool,
        node: NodeId,
        builds: &[(&str, Option<&str>)],
    ) -> TestResult {
        // Only another runtime is installed; pruning Firecracker's row, the
        // node's only other one, cascades to its guest and state-format rows.
        let installed = [RuntimeInstallation {
            runtime: "other".to_owned(),
            runtime_version: "1.0.0".to_owned(),
            guests: Vec::new(),
            state_formats: Vec::new(),
        }];
        let mut tx = pool.begin().await?;
        execution_inventory::insert_runtime_installations(&mut *tx, node, &installed).await?;
        execution_inventory::prune_runtime_installations(&mut *tx, node, &installed).await?;
        tx.commit().await?;
        if let Self::Guest = self {
            // The node republishes its builds as builds of that runtime.
            publish_template_builds(pool, node, HASH, "other", "9.0.0", 1, builds).await?;
        }
        Ok(())
    }
}

async fn cached_for(
    substrate: &DirectSubstrate,
    template: &str,
    runtime: &str,
) -> TestResult<BTreeSet<NodeId>> {
    match substrate
        .cached_worker_create_candidates(template, Some(HASH), runtime, CreateBootMode::Cold)
        .await
    {
        Ok(nodes) => Ok(nodes.into_iter().map(|node| node.id).collect()),
        Err(SubstrateError::Unavailable { .. }) => Ok(BTreeSet::new()),
        Err(error) => Err(error.into()),
    }
}

async fn pooled_for(
    substrate: &DirectSubstrate,
    template: &str,
    runtime: &str,
) -> TestResult<BTreeSet<NodeId>> {
    Ok(substrate
        .pooled_worker_candidates(template, Some(HASH), runtime)
        .await?
        .into_iter()
        .map(|candidate| candidate.id)
        .collect())
}

async fn pull_for(
    substrate: &DirectSubstrate,
    template: &str,
    runtime: &str,
) -> TestResult<BTreeSet<NodeId>> {
    Ok(substrate
        .pull_on_create_worker_candidates(template, Some(HASH), runtime)
        .await?
        .into_iter()
        .map(|node| node.id)
        .collect())
}

#[tokio::test(flavor = "current_thread")]
async fn on_replaces_the_runtime_and_guest_projections_for_bound_work() -> TestResult {
    for missing in [Missing::FcInstallation, Missing::Guest] {
        let Some(fixture) = postgres_fixture().await? else {
            return Ok(());
        };
        // Both nodes have evidence for E1 but lack part of the legacy runtime
        // projection; the degraded one only the last-known fallback returns.
        let node = seed_node(
            &fixture.pool,
            "127.0.0.1:1",
            SnapshotSeed::default(),
            &[E1],
            "9.0.0",
        )
        .await?;
        let degraded = seed_node(
            &fixture.pool,
            "127.0.0.1:2",
            SnapshotSeed::default(),
            &[E1],
            "9.0.0",
        )
        .await?;
        degrade(&fixture.pool, degraded).await?;
        inventory_templates(&fixture.pool, &BTreeSet::from([node, degraded]), "9.0.0").await?;
        for holder in [node, degraded] {
            missing.apply(&fixture.pool, holder, &TEMPLATES).await?;
        }
        let runtime = missing.runtime();

        for gate in [Off, Shadow] {
            for (template, _) in TEMPLATES {
                assert_eq!(
                    cached_for(&gated(&fixture, gate), template, runtime).await?,
                    BTreeSet::new(),
                    "{missing:?} {template}: {gate} keeps the projection check"
                );
                assert_eq!(
                    pooled_for(&gated(&fixture, gate), template, runtime).await?,
                    BTreeSet::new(),
                    "{missing:?} {template} pool: {gate} keeps the projection check"
                );
                assert_eq!(
                    pull_for(&gated(&fixture, gate), template, runtime).await?,
                    BTreeSet::new(),
                    "{missing:?} {template} pull: {gate} keeps the projection check"
                );
            }
        }
        let on = gated(&fixture, On);
        assert_eq!(
            cached_for(&on, BOUND_E1, runtime).await?,
            BTreeSet::from([node]),
            "{missing:?}: evidence listing E1 stands in for the projection"
        );
        assert_eq!(
            pooled_for(&on, BOUND_E1, runtime).await?,
            BTreeSet::from([node]),
            "{missing:?} pool"
        );
        assert_eq!(
            cached_for(&on, UNBOUND, runtime).await?,
            BTreeSet::new(),
            "{missing:?}: unbound work keeps the projection check"
        );
        assert_eq!(
            pooled_for(&on, UNBOUND, runtime).await?,
            BTreeSet::new(),
            "{missing:?} unbound pool"
        );
        assert_eq!(
            pull_for(&on, BOUND_E1, runtime).await?,
            BTreeSet::from([node]),
            "{missing:?} pull"
        );
        assert_eq!(
            pull_for(&on, UNBOUND, runtime).await?,
            BTreeSet::new(),
            "{missing:?} unbound pull"
        );

        forget_templates(&fixture.pool, node).await?;
        assert_eq!(
            cached_for(&on, BOUND_E1, runtime).await?,
            BTreeSet::from([degraded]),
            "{missing:?}: the last-known fallback's match stands in for it too"
        );
        assert_eq!(
            cached_for(&gated(&fixture, Off), BOUND_E1, runtime).await?,
            BTreeSet::new(),
            "{missing:?}: off keeps it in the fallback"
        );
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn on_keeps_the_check_for_a_missing_component_other_than_the_kernel() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    // Evidence for E1, and a build that records a kernel and a rootfs the
    // nodes' legacy component inventory lacks. The environment match stands
    // in only for the kernel.
    let node = seed_node(
        &fixture.pool,
        "127.0.0.1:1",
        SnapshotSeed::default(),
        &[E1],
        "9.0.0",
    )
    .await?;
    let degraded = seed_node(
        &fixture.pool,
        "127.0.0.1:2",
        SnapshotSeed::default(),
        &[E1],
        "9.0.0",
    )
    .await?;
    degrade(&fixture.pool, degraded).await?;
    inventory_templates(&fixture.pool, &BTreeSet::from([node, degraded]), "9.0.0").await?;
    for holder in [node, degraded] {
        publish_template_components(
            &fixture.pool,
            holder,
            BOUND_E1,
            &[("kernel", "1.0.0"), ("rootfs", "1.0.0")],
        )
        .await?;
    }

    for gate in EnvironmentPlacementGate::ALL {
        assert_eq!(
            cached_create(&gated(&fixture, gate), BOUND_E1, CreateBootMode::Cold).await?,
            BTreeSet::new(),
            "{gate}: a missing rootfs excludes the ready node and the fallback's"
        );
        assert_eq!(
            pooled(&gated(&fixture, gate), BOUND_E1).await?,
            BTreeSet::new(),
            "{gate}: pool"
        );
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn on_replaces_the_projections_for_a_holder_a_pull_reaches_by_its_own_binding() -> TestResult
{
    for missing in [Missing::FcInstallation, Missing::Guest] {
        let Some(fixture) = postgres_fixture().await? else {
            return Ok(());
        };
        // No release binding, and the holders disagree, so only each one's own
        // row binds the build. One holds it bound to E1, has evidence for E1
        // and lacks part of the legacy projection; the other holds it bound to
        // E0 with evidence for E0 and a Firecracker projection.
        let lacking = seed_node(
            &fixture.pool,
            "127.0.0.1:1",
            SnapshotSeed::default(),
            &[E1],
            "9.0.0",
        )
        .await?;
        let projected = seed_node(
            &fixture.pool,
            "127.0.0.1:2",
            SnapshotSeed::default(),
            &[E0],
            "9.0.0",
        )
        .await?;
        let template = "held-projection";
        inventory(&fixture.pool, lacking, template, Some(E1), "9.0.0").await?;
        inventory(&fixture.pool, projected, template, Some(E0), "9.0.0").await?;
        missing
            .apply(&fixture.pool, lacking, &[(template, Some(E1))])
            .await?;
        let runtime = missing.runtime();
        assert_eq!(
            pull_for(&gated(&fixture, On), template, runtime).await?,
            BTreeSet::from([lacking, projected]),
            "{missing:?}: each holder's binding stands in for the projection"
        );
        let off = match missing {
            Missing::FcInstallation => BTreeSet::from([projected]),
            Missing::Guest => BTreeSet::new(),
        };
        assert_eq!(
            pull_for(&gated(&fixture, Off), template, runtime).await?,
            off,
            "{missing:?}: off keeps the projection check"
        );
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_pull_keeps_the_projection_check_for_a_holder_of_the_unbound_build() -> TestResult {
    for missing in [Missing::FcInstallation, Missing::Guest] {
        let Some(fixture) = postgres_fixture().await? else {
            return Ok(());
        };
        // No release binding. One holder holds the build bound to E1, so the
        // holders agree on E1; the other holds it unbound and lacks part of
        // the legacy projection. Both have evidence for E1.
        let bound = seed_node(
            &fixture.pool,
            "127.0.0.1:1",
            SnapshotSeed::default(),
            &[E1],
            "9.0.0",
        )
        .await?;
        let unbound = seed_node(
            &fixture.pool,
            "127.0.0.1:2",
            SnapshotSeed::default(),
            &[E1],
            "9.0.0",
        )
        .await?;
        let template = "held-unbound";
        inventory(&fixture.pool, bound, template, Some(E1), "9.0.0").await?;
        inventory(&fixture.pool, unbound, template, None, "9.0.0").await?;
        missing
            .apply(&fixture.pool, unbound, &[(template, None)])
            .await?;
        let runtime = missing.runtime();
        let on = pull_for(&gated(&fixture, On), template, runtime).await?;
        assert!(
            !on.contains(&unbound),
            "{missing:?}: the unbound build keeps the projection check, whatever \
             the other holders agree on"
        );
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn on_keeps_the_kernel_check_for_a_pinned_custom_guest_kernel() -> TestResult {
    use pplx_space_cpu_arch::Arch::X86_64;
    use pplx_space_execution_catalog::catalog::{CompiledEnvironment, InitialEnvironment};
    use pplx_space_execution_spec::{
        EXECUTION_POLICY_SCHEMA_VERSION, EnvironmentReference, ExecutionPolicyObservation,
    };
    use pplx_space_node_template_inventory_store::{
        delete_node_templates, upsert_published_template_components,
    };

    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let e0 = InitialEnvironment::for_architecture(X86_64)?.definition()?;
    let catalog = CompiledEnvironment::cached_for_architecture(X86_64)?;
    let find = |name| catalog.iter().find(|env| env.name() == name).unwrap();
    let (e1, e2) = (
        find("fc-1.17.0-linux-6.1.155"),
        find("fc-1.17.0-linux-6.18.44"),
    );
    let (e0_ref, e1_ref, e2_ref) = (
        e0.reference().to_string(),
        e1.definition().reference().to_string(),
        e2.definition().reference().to_string(),
    );
    let stock_digest = e1.kernel().unwrap().sha256.to_string();
    let custom_digest = "sha256:9f9f9f9f9f9f9f9f9f9f9f9f9f9f9f9f9f9f9f9f9f9f9f9f9f9f9f9f9f9f9f9f";

    let mut stock_nodes = Vec::new();
    for ep in ["127.0.0.1:1", "127.0.0.1:2", "127.0.0.1:3"] {
        let seed = SnapshotSeed::default();
        stock_nodes.push(seed_node(&fixture.pool, ep, seed, &[&e1_ref], "12.0.0").await?);
    }
    let [stock_only, with_custom, degraded_stock] = stock_nodes.try_into().unwrap();
    degrade(&fixture.pool, degraded_stock).await?;

    // Workers without E1's stock kernel: admitted only when policy allows E1,
    // sibling `e2_ref` certifies E1's 1.17.0 release digest, and custom kernel is staged.
    let known = vec![e0_ref.clone(), e1_ref.clone(), e2_ref.clone()];
    let policy = |allowed: &[EnvironmentReference]| {
        ExecutionPolicyObservation::new(
            EXECUTION_POLICY_SCHEMA_VERSION,
            allowed.to_vec(),
            Some(e0.reference()),
            true,
            None,
            false,
        )
        .unwrap()
    };
    let allow_e1 = policy(&[
        e0.reference(),
        e1.definition().reference(),
        e2.definition().reference(),
    ]);
    let disallow_e1 = policy(&[e0.reference(), e2.definition().reference()]);
    let seed_without_stock = async |ep: &str,
                                    usable: &[String],
                                    pol: &ExecutionPolicyObservation|
           -> TestResult<NodeId> {
        let node = NodeId::new();
        let snap = "firecracker-snapshot";
        insert_ready_worker_for_runtime(&fixture.pool, node, ep, "fc", "1.17.0", snap, "12.0.0")
            .await?;
        let seed = SnapshotSeed {
            environment_refs_secs_ago: None,
            ..Default::default()
        };
        upsert_snapshot(&fixture.pool, node, seed).await?;
        sqlx::query(sql!(
            "UPDATE node_status_snapshots
             SET usable_environment_refs = $2,
                 known_environment_refs = $3,
                 environment_refs_received_at = NOW(),
                 execution_policy = $4,
                 execution_policy_received_at = NOW()
             WHERE node_id = $1"
        ))
        .bind(node)
        .bind(usable)
        .bind(&known)
        .bind(sqlx::types::Json(pol))
        .execute(&fixture.pool)
        .await?;
        Ok(node)
    };
    let (usable_e2, usable_e0) = (vec![e2_ref.clone()], vec![e0_ref.clone()]);
    let custom_without_stock_e1 = seed_without_stock("127.0.0.1:4", &usable_e2, &allow_e1).await?;
    let disallowed_policy_custom =
        seed_without_stock("127.0.0.1:5", &usable_e2, &disallow_e1).await?;
    let unverified_runtime_custom =
        seed_without_stock("127.0.0.1:6", &usable_e0, &allow_e1).await?;
    let degraded_custom_without_stock =
        seed_without_stock("127.0.0.1:7", &usable_e2, &allow_e1).await?;
    degrade(&fixture.pool, degraded_custom_without_stock).await?;

    let installed_custom = [execution_inventory::ArtifactComponent {
        kind: "kernel".into(),
        role_key: "boot".into(),
        version_key: "6.1.155".into(),
        digest_key: custom_digest.into(),
        format_key: "vmlinux".into(),
        version: Some("6.1.155".into()),
        digest: Some(custom_digest.into()),
        format: Some("vmlinux".into()),
        default_for_new: false,
        legacy_default: false,
    }];
    let custom_holders = [
        with_custom,
        custom_without_stock_e1,
        disallowed_policy_custom,
        unverified_runtime_custom,
    ];
    let mut tx = fixture.pool.begin().await?;
    for node in custom_holders
        .into_iter()
        .chain([degraded_custom_without_stock])
    {
        execution_inventory::upsert_artifact_components(&mut *tx, node, &installed_custom).await?;
    }
    tx.commit().await?;

    let release_custom_digest = format!("sha256:{}", "9F".repeat(32));
    for (template, digest) in [
        ("stock-e1", stock_digest.as_str()),
        ("custom-e1", release_custom_digest.as_str()),
    ] {
        insert_template_if_absent(&fixture.pool, template).await?;
        let meta = serde_json::json!({
            "environment": e1_ref,
            "components": [{"kind": "kernel", "role": "boot", "version": "6.1.155", "digest": digest, "format": "vmlinux"}]
        });
        let mut tx = fixture.pool.begin().await?;
        pplx_space_template_release_store::registration::insert_release(
            &mut *tx,
            template,
            "fc",
            HASH,
            None,
            Some(&meta),
        )
        .await?;
        tx.commit().await?;
    }
    let templates = [
        ("stock-e1", Some(e1_ref.as_str())),
        ("custom-e1", Some(e1_ref.as_str())),
    ];
    let payload = serde_json::json!([
        { "template_name": "stock-e1", "content_hash": HASH, "execution_components": [{"kind": "kernel", "role_key": "boot", "version": "6.1.155", "digest": stock_digest, "format": "vmlinux"}] },
        { "template_name": "custom-e1", "content_hash": HASH, "execution_components": [{"kind": "kernel", "role_key": "boot", "version": "6.1.155", "digest": custom_digest, "format": "vmlinux"}] },
    ]);
    for node in [stock_only, degraded_stock, degraded_custom_without_stock]
        .into_iter()
        .chain(custom_holders)
    {
        publish_template_builds(&fixture.pool, node, HASH, "fc", "12.0.0", 1, &templates).await?;
        upsert_published_template_components(&fixture.pool, node, &payload).await?;
    }
    let on = gated(&fixture, On);
    for (template, expected) in [
        ("stock-e1", BTreeSet::from([stock_only, with_custom])),
        (
            "custom-e1",
            BTreeSet::from([with_custom, custom_without_stock_e1]),
        ),
    ] {
        assert_eq!(
            cached_create(&on, template, CreateBootMode::Cold).await?,
            expected
        );
        assert_eq!(pooled(&on, template).await?, expected);
        assert_eq!(pull_create(&on, template).await?, expected);
    }

    let legacy_holders = BTreeSet::from(custom_holders);
    for gate in [Off, Shadow] {
        let substrate = gated(&fixture, gate);
        assert_eq!(
            cached_create(&substrate, "custom-e1", CreateBootMode::Cold).await?,
            legacy_holders
        );
        assert_eq!(pooled(&substrate, "custom-e1").await?, legacy_holders);
    }

    // Dropping ready custom-capable holders falls back to last-known degraded,
    // and dropping degraded too yields a cache miss (not Unavailable) so pull runs.
    for node in &legacy_holders {
        delete_node_templates(&fixture.pool, *node, &["custom-e1".into()]).await?;
    }
    assert_eq!(
        cached_create(&on, "custom-e1", CreateBootMode::Cold).await?,
        BTreeSet::from([degraded_custom_without_stock]),
    );
    delete_node_templates(
        &fixture.pool,
        degraded_custom_without_stock,
        &["custom-e1".into()],
    )
    .await?;
    // A holder whose published kernel row omits `digest` cannot suppress the
    // release pin: `stock_only` is refused across cached, pooled, and pull.
    publish_template_builds(
        &fixture.pool,
        stock_only,
        HASH,
        "fc",
        "12.0.0",
        1,
        &[("custom-e1", Some(e1_ref.as_str()))],
    )
    .await?;
    upsert_published_template_components(
        &fixture.pool,
        stock_only,
        &serde_json::json!([{
            "template_name": "custom-e1",
            "content_hash": HASH,
            "execution_components": [{"kind": "kernel", "role_key": "boot", "version": "6.1.155", "digest": null, "format": "vmlinux"}]
        }]),
    )
    .await?;
    assert!(
        on.create_candidates_from_cache("custom-e1", Some(HASH), "fc", CreateBootMode::Cold)
            .await?
            .is_empty(),
    );
    assert!(pooled(&on, "custom-e1").await?.is_empty());
    assert_eq!(
        pull_create(&on, "custom-e1").await?,
        BTreeSet::from([with_custom, custom_without_stock_e1]),
    );

    // Unpinned (`content_hash: None`) calls with no release row or
    // `node_template_components` still enforce the custom kernel recorded in
    // `nti.execution_metadata`, and match `installed.role_key = ''` against `boot`
    // once the earlier `role_key = 'boot'` row is pruned.
    let roleless_custom = [execution_inventory::ArtifactComponent {
        role_key: String::new(),
        ..installed_custom[0].clone()
    }];
    let mut tx = fixture.pool.begin().await?;
    execution_inventory::upsert_artifact_components(&mut *tx, with_custom, &roleless_custom)
        .await?;
    execution_inventory::prune_artifact_components(&mut *tx, with_custom, &roleless_custom).await?;
    tx.commit().await?;
    insert_template_if_absent(&fixture.pool, "meta-only-custom").await?;
    let meta_only_row = serde_json::json!([{
        "template_name": "meta-only-custom",
        "content_hash": HASH,
        "runtime": "fc",
        "arch": "x86_64",
        "has_base_snapshot": true,
        "vcpu": 1,
        "memory_mib": 512,
        "guest_os": "linux",
        "state_format_name": "firecracker-snapshot",
        "state_format_version": "12.0.0",
        "pool_current": 1,
        "execution_metadata": {
            "environment": e1_ref,
            "components": [{"kind": "kernel", "role": "boot", "version": "6.1.155", "digest": custom_digest}],
        },
    }]);
    for node in [stock_only, with_custom] {
        pplx_space_node_template_inventory_store::upsert_published_templates(
            &fixture.pool,
            node,
            &meta_only_row,
        )
        .await?;
    }
    assert_eq!(
        on.create_candidates_from_cache("meta-only-custom", None, "fc", CreateBootMode::Cold)
            .await?
            .into_iter()
            .map(|row| row.id)
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([with_custom]),
    );
    assert_eq!(
        on.pooled_worker_candidates("meta-only-custom", None, "fc")
            .await?
            .into_iter()
            .map(|row| row.id)
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([with_custom]),
    );
    assert_eq!(
        pull_create(&on, "meta-only-custom").await?,
        BTreeSet::from([with_custom, custom_without_stock_e1]),
    );
    Ok(())
}
