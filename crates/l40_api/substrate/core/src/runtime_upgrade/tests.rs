use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;

fn reference(byte: char) -> EnvironmentReference {
    format!("sha256:{}", byte.to_string().repeat(64))
        .parse()
        .unwrap()
}

fn e0() -> EnvironmentReference {
    reference('0')
}
fn e1() -> EnvironmentReference {
    reference('1')
}
/// Same runtime as E1, another kernel.
fn e2() -> EnvironmentReference {
    reference('2')
}

fn environment(
    reference: EnvironmentReference,
    runtime_version: &str,
    kernel_version: &str,
    state_format_version: &str,
) -> CatalogEnvironment {
    CatalogEnvironment {
        reference,
        runtime: "firecracker".into(),
        runtime_version: runtime_version.into(),
        kernel_version: kernel_version.into(),
        state_format_name: "firecracker-snapshot".into(),
        state_format_version: state_format_version.into(),
        upgrade_edges: BTreeSet::new(),
        memory_edges: BTreeSet::new(),
    }
}

fn catalog() -> Vec<CatalogEnvironment> {
    vec![
        environment(e0(), "1.15.1", "6.1.155", "9.0.0"),
        environment(e1(), "1.17.0", "6.1.155", "12.0.0"),
        environment(e2(), "1.17.0", "6.18.44", "12.0.0"),
    ]
}

fn with_edges(
    mut environment: CatalogEnvironment,
    upgrade: &[EnvironmentReference],
    memory: &[EnvironmentReference],
) -> CatalogEnvironment {
    environment.upgrade_edges = upgrade.iter().copied().collect();
    environment.memory_edges = memory.iter().copied().collect();
    environment
}

fn policy(
    default: Option<EnvironmentReference>,
    states: &[(EnvironmentReference, RuntimeEnvironmentState)],
) -> RuntimeEnvironmentPolicy {
    RuntimeEnvironmentPolicy {
        generation: 7,
        default_environment: default,
        legacy_unbound_allowed: None,
        environments: states.iter().copied().collect::<BTreeMap<_, _>>(),
    }
}

fn unbound(
    runtime_version: Option<&str>,
    kernel_version: Option<&str>,
    state_format_version: Option<&str>,
) -> RecordedExecution {
    RecordedExecution {
        environment: None,
        malformed: false,
        runtime: runtime_version.map(|_| "firecracker".into()),
        runtime_version: runtime_version.map(Into::into),
        kernel_version: kernel_version.map(Into::into),
        state_format_name: state_format_version.map(|_| "firecracker-snapshot".into()),
        state_format_version: state_format_version.map(Into::into),
    }
}

fn policy_record(
    policy: RuntimeEnvironmentPolicy,
    memory_retired: &[EnvironmentReference],
) -> RuntimeEnvironmentPolicyRecord {
    RuntimeEnvironmentPolicyRecord {
        policy,
        memory_retired_environments: memory_retired.iter().copied().collect(),
        last_change: None,
        environment_changes: BTreeMap::new(),
        environment_memory_changes: BTreeMap::new(),
    }
}

/// Legacy unbound work is permitted unless the cluster disables it, which is
/// node-manager's default too.
const LEGACY_PERMITTED: Option<bool> = None;
const LEGACY_DISABLED: Option<bool> = Some(false);

#[test]
fn a_bound_record_is_its_environment_whatever_the_catalog_holds() {
    let bound = RecordedExecution {
        environment: Some(e2().to_string()),
        ..unbound(Some("1.15.1"), None, Some("9.0.0"))
    };
    assert_eq!(attribute(&bound, &catalog(), LEGACY_PERMITTED), Some(e2()));
    assert_eq!(attribute(&bound, &[], LEGACY_DISABLED), Some(e2()));
    // A binding that doesn't parse attributes to nothing rather than to the
    // record's legacy columns.
    let garbled = RecordedExecution {
        environment: Some("sha256:nope".into()),
        ..unbound(Some("1.15.1"), Some("6.1.155"), Some("9.0.0"))
    };
    assert_eq!(attribute(&garbled, &catalog(), LEGACY_DISABLED), None);
}

#[test]
fn an_unbound_record_counts_only_as_an_exact_match() {
    let catalog = catalog();
    for legacy in [LEGACY_PERMITTED, Some(true), LEGACY_DISABLED] {
        // Every identity field, matching one environment.
        assert_eq!(
            attribute(
                &unbound(Some("1.15.1"), Some("6.1.155"), Some("9.0.0")),
                &catalog,
                legacy
            ),
            Some(e0())
        );
        assert_eq!(
            attribute(
                &unbound(Some("1.17.0"), Some("6.18.44"), Some("12.0.0")),
                &catalog,
                legacy
            ),
            Some(e2())
        );
        // A record missing a field is no exact match, even where the rest
        // matches one environment: node-manager would run it as a historical
        // contract, or refuse it, without consulting that environment.
        for partial in [
            unbound(Some("1.15.1"), None, Some("9.0.0")),
            unbound(Some("1.17.0"), Some("6.1.155"), None),
        ] {
            assert_eq!(attribute(&partial, &catalog, legacy), None, "{partial:?}");
        }
        // Nothing matches.
        assert_eq!(
            attribute(
                &unbound(Some("1.15.1"), Some("6.18.44"), Some("9.0.0")),
                &catalog,
                legacy
            ),
            None
        );
    }
}

#[test]
fn a_record_from_before_execution_metadata_is_e0_only_without_legacy_work() {
    let pre_metadata = RecordedExecution::default();
    // With legacy unbound work permitted, node-manager restores it as a
    // historical contract whatever E0's state, so the control plane leaves
    // it to the node.
    for legacy in [LEGACY_PERMITTED, Some(true)] {
        assert_eq!(attribute(&pre_metadata, &catalog(), legacy), None);
    }
    // Without it, node-manager admits such a checkpoint only as E0.
    assert_eq!(
        attribute(&pre_metadata, &catalog(), LEGACY_DISABLED),
        Some(e0())
    );
    assert_eq!(
        attribute(&pre_metadata, &catalog()[1..], LEGACY_DISABLED),
        None
    );
    // A kernel the record names isn't replaced by E0's.
    let custom_kernel = RecordedExecution {
        kernel_version: Some("6.18.44".into()),
        ..RecordedExecution::default()
    };
    assert_eq!(attribute(&custom_kernel, &catalog(), LEGACY_DISABLED), None);
}

fn plans(
    policy: &RuntimeEnvironmentPolicy,
    from: EnvironmentReference,
    from_catalog: Option<&CatalogEnvironment>,
) -> (RuntimePlan, RuntimePlan) {
    let none = BTreeSet::new();
    (
        decide(policy, &none, UpgradeActivation::Start, from, from_catalog),
        decide(
            policy,
            &none,
            UpgradeActivation::Restore,
            from,
            from_catalog,
        ),
    )
}

#[test]
fn without_a_default_or_on_an_executing_environment_nothing_moves() {
    use RuntimeEnvironmentState::{Allowed, Blocked};
    let e0_with_edges = with_edges(catalog().remove(0), &[e1()], &[e1()]);
    let as_recorded = (RuntimePlan::AsRecorded, RuntimePlan::AsRecorded);
    // Bootstrap: no default, so even a blocked row narrows nothing.
    assert_eq!(
        plans(
            &policy(None, &[(e0(), Blocked)]),
            e0(),
            Some(&e0_with_edges)
        ),
        as_recorded
    );
    // On the default.
    assert_eq!(
        plans(
            &policy(Some(e0()), &[(e0(), Allowed)]),
            e0(),
            Some(&e0_with_edges)
        ),
        as_recorded
    );
    // On another allowed environment.
    assert_eq!(
        plans(
            &policy(Some(e1()), &[(e0(), Allowed), (e1(), Allowed)]),
            e0(),
            Some(&e0_with_edges)
        ),
        as_recorded
    );
}

#[test]
fn a_deprecated_environment_moves_only_stopped_sandboxes_and_only_along_an_edge() {
    use RuntimeEnvironmentState::{Allowed, Deprecated};
    let policy = policy(Some(e1()), &[(e0(), Deprecated), (e1(), Allowed)]);
    let to_default = EnvironmentMove {
        from: e0(),
        to: e1(),
        cause: UpgradeCause::Deprecated,
    };
    let e0_with_edges = with_edges(catalog().remove(0), &[e1()], &[e1()]);
    assert_eq!(
        plans(&policy, e0(), Some(&e0_with_edges)),
        (
            RuntimePlan::ColdBootUpgrade(to_default),
            // A suspended sandbox keeps its memory on a deprecated
            // environment, memory edge or not.
            RuntimePlan::AsRecorded
        )
    );
    // Without an edge it still executes where it is.
    assert_eq!(
        plans(&policy, e0(), Some(&catalog()[0])),
        (RuntimePlan::AsRecorded, RuntimePlan::AsRecorded)
    );
    assert_eq!(
        plans(&policy, e0(), None),
        (RuntimePlan::AsRecorded, RuntimePlan::AsRecorded)
    );
}

#[test]
fn restore_pair_scopes_memory_loss_to_a_certified_deprecated_restore() {
    use RuntimeEnvironmentState::{Allowed, Deprecated};
    use UpgradeActivation::{Restore, Start};
    let pair = RuntimeUpgradeAtActivation::from_settings(Ok(format!("{},{}", e0(), e1())), true);
    assert_eq!(
        RuntimeUpgradeAtActivation::from_settings(Err(std::env::VarError::NotPresent), true),
        RuntimeUpgradeAtActivation::Enabled
    );
    assert!(pair.enables(Restore));
    assert!(!pair.is_enabled());
    assert!(!pair.enables(Start));
    for raw in [
        String::new(),
        "true".into(),
        format!("{},{}", e0(), e0()),
        format!("{},bad", e0()),
        format!("{},{},{}", e0(), e1(), e2()),
    ] {
        assert_eq!(
            RuntimeUpgradeAtActivation::from_settings(Ok(raw), true),
            RuntimeUpgradeAtActivation::Disabled
        );
    }
    let current = policy(Some(e1()), &[(e0(), Deprecated), (e1(), Allowed)]);
    let source = with_edges(catalog().remove(0), &[e1(), e2()], &[]);
    let none = BTreeSet::new();
    let other_source = with_edges(catalog().remove(2), &[e1()], &[]);
    let other_policy = policy(Some(e1()), &[(e2(), Deprecated), (e1(), Allowed)]);
    assert_eq!(
        pair.plan(&other_policy, &none, Restore, e2(), Some(&other_source)),
        RuntimePlan::AsRecorded
    );
    let plan = |p: &RuntimeEnvironmentPolicy, activation, row: &CatalogEnvironment| {
        pair.plan(p, &none, activation, e0(), Some(row))
    };
    let expected = RuntimePlan::ColdBootRestore(ColdBootRestore {
        from: e0(),
        to: e1(),
    });
    assert_eq!(plan(&current, Restore, &source), expected);
    assert_eq!(expected.as_str(), "cold_boot_restore");
    assert_eq!(
        pair.plan(&current, &none, Restore, e0(), None),
        RuntimePlan::AsRecorded
    );
    assert_eq!(
        plan(&current, Restore, &other_source),
        RuntimePlan::AsRecorded
    );
    let memory_only = with_edges(catalog().remove(0), &[], &[e1()]);
    assert_eq!(
        plan(&current, Restore, &memory_only),
        RuntimePlan::AsRecorded
    );
    assert_eq!(plan(&current, Start, &source), RuntimePlan::AsRecorded);
    assert_eq!(
        plan(&current, Restore, &catalog()[0]),
        RuntimePlan::AsRecorded
    );
    for other in [
        policy(None, &[(e0(), Deprecated), (e1(), Allowed)]),
        policy(Some(e1()), &[(e0(), Deprecated), (e1(), Deprecated)]),
        policy(
            Some(e1()),
            &[(e0(), RuntimeEnvironmentState::Blocked), (e1(), Allowed)],
        ),
        policy(Some(e2()), &[(e0(), Deprecated), (e2(), Allowed)]),
        policy(Some(e1()), &[(e0(), Allowed), (e1(), Allowed)]),
        policy(Some(e1()), &[(e1(), Allowed)]),
    ] {
        assert_eq!(plan(&other, Restore, &source), RuntimePlan::AsRecorded);
    }
    for mode in [
        RuntimeUpgradeAtActivation::Disabled,
        RuntimeUpgradeAtActivation::Enabled,
    ] {
        assert_eq!(
            mode.plan(&current, &none, Restore, e0(), Some(&source)),
            RuntimePlan::AsRecorded
        );
    }
    assert!(matches!(
        pair.plan(
            &current,
            &BTreeSet::from([e0()]),
            Restore,
            e0(),
            Some(&source)
        ),
        RuntimePlan::DropMemoryAndColdBoot(_)
    ));
}

#[test]
fn a_blocked_environment_moves_every_activation_or_strands_it() {
    use RuntimeEnvironmentState::{Allowed, Blocked};
    let policy = policy(Some(e1()), &[(e0(), Blocked), (e1(), Allowed)]);
    let to_default = EnvironmentMove {
        from: e0(),
        to: e1(),
        cause: UpgradeCause::Blocked,
    };
    // A memory edge restores onto the default; a start, which loads no
    // memory, cold-boots along the same edge.
    let memory = with_edges(catalog().remove(0), &[e1()], &[e1()]);
    assert_eq!(
        plans(&policy, e0(), Some(&memory)),
        (
            RuntimePlan::ColdBootUpgrade(to_default),
            RuntimePlan::RestoreOnDefault(to_default)
        )
    );
    // An upgrade edge alone cold-boots both.
    let upgrade = with_edges(catalog().remove(0), &[e1()], &[]);
    assert_eq!(
        plans(&policy, e0(), Some(&upgrade)),
        (
            RuntimePlan::ColdBootUpgrade(to_default),
            RuntimePlan::ColdBootUpgrade(to_default)
        )
    );
    // Edges that don't reach the default don't count.
    let elsewhere = with_edges(catalog().remove(0), &[e2()], &[e2()]);
    for from_catalog in [Some(&elsewhere), Some(&catalog()[0]), None] {
        assert_eq!(
            plans(&policy, e0(), from_catalog),
            (
                RuntimePlan::Stranded(to_default),
                RuntimePlan::Stranded(to_default)
            )
        );
    }
}

#[test]
fn an_environment_without_a_state_doesnt_execute_once_there_is_a_default() {
    use RuntimeEnvironmentState::Allowed;
    let policy = policy(Some(e1()), &[(e1(), Allowed)]);
    let to_default = EnvironmentMove {
        from: e0(),
        to: e1(),
        cause: UpgradeCause::Unlisted,
    };
    // A stopped sandbox loses nothing by moving, so an upgrade edge moves it.
    let upgrade = with_edges(catalog().remove(0), &[e1()], &[]);
    assert_eq!(
        plans(&policy, e0(), Some(&upgrade)).0,
        RuntimePlan::ColdBootUpgrade(to_default)
    );
    // A suspended one keeps its memory along a memory edge.
    let memory = with_edges(catalog().remove(0), &[e1()], &[e1()]);
    assert_eq!(
        plans(&policy, e0(), Some(&memory)).1,
        RuntimePlan::RestoreOnDefault(to_default)
    );
    assert_eq!(
        plans(&policy, e0(), None),
        (
            RuntimePlan::Stranded(to_default),
            RuntimePlan::Stranded(to_default)
        )
    );
}

#[test]
fn discarding_memory_needs_an_operator_block_naming_the_environment() {
    // Setting the first default leaves every other environment without a
    // state, which no operator wrote about them. A suspended sandbox there is
    // stranded, which allowing its environment undoes, rather than cold-booted
    // with its memory discarded, which nothing undoes.
    use RuntimeEnvironmentState::{Allowed, Blocked};
    let upgrade = with_edges(catalog().remove(0), &[e1()], &[]);
    let none = BTreeSet::new();
    let unlisted = policy(Some(e1()), &[(e1(), Allowed)]);
    assert_eq!(
        decide(
            &unlisted,
            &none,
            UpgradeActivation::Restore,
            e0(),
            Some(&upgrade)
        ),
        RuntimePlan::Stranded(EnvironmentMove {
            from: e0(),
            to: e1(),
            cause: UpgradeCause::Unlisted,
        })
    );
    // An explicit block is the operator's consent, under an authorization
    // that names the blocked environment.
    let blocked = policy(Some(e1()), &[(e0(), Blocked), (e1(), Allowed)]);
    let RuntimePlan::ColdBootUpgrade(to_default) = decide(
        &blocked,
        &none,
        UpgradeActivation::Restore,
        e0(),
        Some(&upgrade),
    ) else {
        panic!("a blocked environment's resume moves along its upgrade edge");
    };
    let authorization = to_default.authorization(UpgradeActivation::Restore);
    assert!(authorization.memory_loss);
    assert_eq!(
        authorization.authorization_id,
        format!("runtime-environment-blocked:{}", e0())
    );
}

#[test]
fn only_a_suspended_sandbox_moved_off_a_blocked_or_memory_retired_environment_loses_memory() {
    let to = |cause| EnvironmentMove {
        from: e0(),
        to: e1(),
        cause,
    };
    for (cause, activation, memory_loss) in [
        (UpgradeCause::Blocked, UpgradeActivation::Restore, true),
        (
            UpgradeCause::MemoryRetired,
            UpgradeActivation::Restore,
            true,
        ),
        // Never decided, but never consent either: no operator wrote it.
        (UpgradeCause::Unlisted, UpgradeActivation::Restore, false),
        (UpgradeCause::Blocked, UpgradeActivation::Start, false),
        (UpgradeCause::MemoryRetired, UpgradeActivation::Start, false),
        (UpgradeCause::Unlisted, UpgradeActivation::Start, false),
        (UpgradeCause::Deprecated, UpgradeActivation::Start, false),
        // Never decided, but never consent either.
        (UpgradeCause::Deprecated, UpgradeActivation::Restore, false),
    ] {
        let authorization = to(cause).authorization(activation);
        assert_eq!(
            authorization.memory_loss, memory_loss,
            "{cause} {activation:?}"
        );
        assert_eq!(
            authorization.authorization_id,
            format!("runtime-environment-{cause}:{}", e0())
        );
        assert!(authorization.reason.contains(&e1().to_string()));
        // sandbox-manager's bounds.
        assert!(authorization.authorization_id.len() <= 256);
        assert!(authorization.reason.len() <= 1024);
    }
}

#[test]
fn a_retry_names_the_same_operation_and_a_new_subject_a_new_one() {
    let sandbox = SandboxId::new();
    let to_default = EnvironmentMove {
        from: e0(),
        to: e1(),
        cause: UpgradeCause::Blocked,
    };
    let operation = to_default.operation_id(sandbox, UpgradeActivation::Restore, "snapshot-a");
    assert_eq!(
        operation,
        to_default.operation_id(sandbox, UpgradeActivation::Restore, "snapshot-a")
    );
    for other in [
        to_default.operation_id(sandbox, UpgradeActivation::Restore, "snapshot-b"),
        to_default.operation_id(sandbox, UpgradeActivation::Start, "snapshot-a"),
        to_default.operation_id(SandboxId::new(), UpgradeActivation::Restore, "snapshot-a"),
        EnvironmentMove {
            to: e2(),
            ..to_default
        }
        .operation_id(sandbox, UpgradeActivation::Restore, "snapshot-a"),
        // A node keeps a settled upgrade's record, and refuses a retry under
        // another authorization, so a changed cause names a new upgrade.
        EnvironmentMove {
            cause: UpgradeCause::Unlisted,
            ..to_default
        }
        .operation_id(sandbox, UpgradeActivation::Restore, "snapshot-a"),
    ] {
        assert_ne!(operation, other);
    }
}

#[test]
fn a_stranded_refusal_is_a_failed_precondition_naming_both_environments() {
    let sandbox = SandboxId::new();
    let error = stranded_error(
        sandbox,
        EnvironmentMove {
            from: e0(),
            to: e1(),
            cause: UpgradeCause::Blocked,
        },
    );
    let super::super::SubstrateError::FailedPrecondition { message } = &error else {
        panic!("{error:?}");
    };
    assert!(message.contains(&e0().to_string()), "{message}");
    assert!(message.contains(&e1().to_string()), "{message}");
    assert!(message.contains(&sandbox.to_string()), "{message}");
    // Not a retryable answer: no Retry-After.
    let controller = crate::ControllerError::from(error);
    assert_eq!(
        controller.status(),
        axum::http::StatusCode::PRECONDITION_FAILED
    );
    assert!(controller.retry_after().is_none());
}

#[test]
fn the_switch_is_off_unless_set() {
    assert!(!RuntimeUpgradeAtActivation::default().is_enabled());
    assert!(RuntimeUpgradeAtActivation::from_enabled(true).is_enabled());
    assert!(!RuntimeUpgradeAtActivation::from_enabled(false).is_enabled());
}

#[tokio::test(start_paused = true)]
async fn the_policy_is_reused_until_it_ages_and_a_failed_read_is_not_cached() {
    let cache = RuntimePolicyCache::default();
    let reads = AtomicUsize::new(0);
    let read = |generation: u64| {
        reads.fetch_add(1, Ordering::SeqCst);
        async move {
            let mut read = policy(None, &[]);
            read.generation = generation;
            Ok::<_, ()>(policy_record(read, &[]))
        }
    };
    assert_eq!(cache.get(|| read(1)).await.unwrap().policy.generation, 1);
    tokio::time::advance(POLICY_CACHE_TTL - Duration::from_millis(1)).await;
    assert_eq!(cache.get(|| read(2)).await.unwrap().policy.generation, 1);
    assert_eq!(reads.load(Ordering::SeqCst), 1);
    tokio::time::advance(Duration::from_millis(1)).await;
    assert_eq!(cache.get(|| read(3)).await.unwrap().policy.generation, 3);
    assert_eq!(reads.load(Ordering::SeqCst), 2);

    let cache = RuntimePolicyCache::default();
    cache
        .get(|| async { Err::<RuntimeEnvironmentPolicyRecord, _>("down") })
        .await
        .unwrap_err();
    assert_eq!(cache.get(|| read(4)).await.unwrap().policy.generation, 4);
}

#[tokio::test(start_paused = true)]
async fn policy_cache_invalidate_blocks_stale_in_flight_get_and_refresh_respects_generation() {
    let cache = RuntimePolicyCache::default();
    let make = |generation: u64, retired: &[EnvironmentReference]| {
        let mut p = policy(Some(e1()), &[(e1(), RuntimeEnvironmentState::Allowed)]);
        p.generation = generation;
        policy_record(p, retired)
    };
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let (resume_tx, resume_rx) = tokio::sync::oneshot::channel();
    let c2 = cache.clone();
    let inflight = tokio::spawn(async move {
        c2.get(|| async move {
            let _ = started_tx.send(());
            let _ = resume_rx.await;
            Ok::<_, ()>(make(2, &[]))
        })
        .await
        .unwrap()
    });
    started_rx.await.unwrap();
    cache.invalidate();
    let _ = resume_tx.send(());
    assert_eq!(inflight.await.unwrap().policy.generation, 2);
    let fresh = cache
        .get(|| async { Ok::<_, ()>(make(3, &[e0()])) })
        .await
        .unwrap();
    assert_eq!(fresh.policy.generation, 3);
    assert!(has_memory_retired_environment(&fresh));
    cache
        .refresh(|| async { Ok::<_, ()>(make(2, &[])) })
        .await
        .unwrap();
    let cached = cache
        .get(|| async { Ok::<_, ()>(make(99, &[])) })
        .await
        .unwrap();
    assert_eq!(cached.policy.generation, 3);
    assert!(has_memory_retired_environment(&cached));
}

#[test]
fn memory_retired_decision_and_malformed_metadata_fail_closed() {
    use RuntimeEnvironmentState::{Allowed, Blocked, Deprecated};
    use UpgradeActivation::Restore;
    let retired = BTreeSet::from([e0()]);
    let both = with_edges(catalog().remove(0), &[e1()], &[e1()]);
    let mem_only = with_edges(catalog().remove(0), &[], &[e1()]);
    let expected_drop = RuntimePlan::DropMemoryAndColdBoot(EnvironmentMove {
        from: e0(),
        to: e1(),
        cause: UpgradeCause::MemoryRetired,
    });
    for state in [Deprecated, Blocked] {
        let pol = policy(Some(e1()), &[(e0(), state), (e1(), Allowed)]);
        assert_eq!(
            decide(&pol, &retired, Restore, e0(), Some(&both)),
            expected_drop
        );
        let RuntimePlan::Stranded(mv) = decide(&pol, &retired, Restore, e0(), Some(&mem_only))
        else {
            panic!("expected Stranded");
        };
        assert_eq!(mv.cause, UpgradeCause::MemoryRetired);
        let super::super::SubstrateError::FailedPrecondition { message } =
            stranded_error(SandboxId::new(), mv)
        else {
            panic!("expected FailedPrecondition");
        };
        assert!(message.contains("memory retired") && message.contains("unretire"));
    }
    let upgrade_only = with_edges(catalog().remove(0), &[e1()], &[]);
    let unlisted = policy(Some(e1()), &[(e1(), Allowed)]);
    assert_eq!(
        decide(&unlisted, &retired, Restore, e0(), Some(&upgrade_only)),
        RuntimePlan::Stranded(EnvironmentMove {
            from: e0(),
            to: e1(),
            cause: UpgradeCause::Unlisted,
        })
    );

    let unversioned_kernel = serde_json::json!({
        "environment": e0().to_string(),
        "components": [{"kind": "kernel", "role": "boot", "format": "vmlinux"}],
    });
    let rec = RecordedExecution::from_record(
        Some(&unversioned_kernel),
        Some("firecracker".into()),
        Some("1.15.1".into()),
        Some("firecracker-snapshot".into()),
        Some("9.0.0".into()),
    );
    assert!(!rec.malformed && attribute(&rec, &catalog(), LEGACY_DISABLED) == Some(e0()));

    let bound_with_bad_components = serde_json::json!({
        "environment": e0().to_string(),
        "components": [42],
    });
    let rec = RecordedExecution::from_record(
        Some(&bound_with_bad_components),
        Some("firecracker".into()),
        Some("1.15.1".into()),
        Some("firecracker-snapshot".into()),
        Some("9.0.0".into()),
    );
    assert!(rec.malformed && attribute(&rec, &catalog(), LEGACY_DISABLED) == Some(e0()));

    for bad in [
        serde_json::json!("not-an-object"),
        serde_json::json!({"environment": 123}),
        serde_json::json!({"components": "not-an-array"}),
        serde_json::json!({"components": [42]}),
        serde_json::json!({"components": [{"version": "6.1.155"}]}),
        serde_json::json!({"components": [{"kind": "kernel", "version": 6}]}),
        serde_json::json!({"components": [{"kind": "kernel", "version": ""}]}),
        serde_json::json!({"components": [{"kind": "kernel", "version": "6.1.155"}, 42]}),
        serde_json::json!({"components": [{"kind": "kernel"}, {"kind": "kernel"}]}),
        serde_json::json!({"components": [
            {"kind": "kernel", "version": "6.1.155"},
            {"kind": "kernel", "version": "6.1.158"}
        ]}),
    ] {
        let rec = RecordedExecution::from_record(
            Some(&bad),
            Some("firecracker".into()),
            Some("1.15.1".into()),
            Some("firecracker-snapshot".into()),
            Some("9.0.0".into()),
        );
        assert!(rec.malformed && attribute(&rec, &catalog(), LEGACY_DISABLED).is_none());
    }
    let rec = policy_record(
        policy(Some(e1()), &[(e0(), Blocked), (e1(), Allowed)]),
        &[e0()],
    );
    let super::super::SubstrateError::FailedPrecondition { message } =
        unattributed_memory_retired_error(SandboxId::new(), &rec)
    else {
        panic!("expected FailedPrecondition");
    };
    assert!(message.contains(&e0().to_string()) && message.contains("unretire"));
}

fn row(
    upgrade_edges: &[&str],
    memory_edges: &[&str],
) -> pplx_space_runtime_environment_catalog_store::CatalogEnvironmentRow {
    pplx_space_runtime_environment_catalog_store::CatalogEnvironmentRow {
        environment_ref: e0().to_string(),
        runtime: "firecracker".into(),
        runtime_version: "1.15.1".into(),
        kernel_version: "6.1.155".into(),
        state_format_name: "firecracker-snapshot".into(),
        state_format_version: "9.0.0".into(),
        upgrade_edges: upgrade_edges
            .iter()
            .map(|edge| (*edge).to_owned())
            .collect(),
        memory_edges: memory_edges.iter().map(|edge| (*edge).to_owned()).collect(),
    }
}

#[test]
fn a_catalog_row_parses_into_its_environment_and_edges() {
    let (e1, e2) = (e1().to_string(), e2().to_string());
    assert_eq!(
        CatalogEnvironment::from_row(row(&[&e1, &e2], &[&e1])).unwrap(),
        with_edges(
            environment(e0(), "1.15.1", "6.1.155", "9.0.0"),
            &[self::e1(), self::e2()],
            &[self::e1()],
        )
    );
}

#[test]
fn a_malformed_reference_anywhere_in_a_row_fails_with_its_text() {
    let e1 = e1().to_string();
    for (upgrade, memory) in [
        (vec!["sha256:bad"], vec![]),
        (vec![e1.as_str()], vec!["sha256:bad"]),
    ] {
        let error = CatalogEnvironment::from_row(row(&upgrade, &memory)).unwrap_err();
        assert_eq!(error.value, "sha256:bad");
        assert!(
            error
                .to_string()
                .starts_with("runtime_environments holds an invalid reference \"sha256:bad\": "),
            "{error}"
        );
    }
    let mut bad_own = row(&[], &[]);
    bad_own.environment_ref = "sha256:bad".into();
    assert_eq!(
        CatalogEnvironment::from_row(bad_own).unwrap_err().value,
        "sha256:bad"
    );
}

#[test]
fn operation_id_at_epoch_preserves_epoch_zero_and_rotates_on_fence_bump() {
    let sbx = SandboxId::from_uuid(uuid::uuid!("0193a8f0-1111-7000-8000-000000000001"));
    let snap = "0193a8f0-2222-7000-8000-000000000002";
    let mv = EnvironmentMove {
        from: e0(),
        to: e1(),
        cause: UpgradeCause::Blocked,
    };
    let at = |ep| mv.operation_id_at_epoch(sbx, UpgradeActivation::Restore, snap, ep);
    let ep0 = mv.operation_id(sbx, UpgradeActivation::Restore, snap);
    let legacy = uuid::uuid!("6a12cc6f-9984-51ed-9554-2c9f361230f9");
    assert_eq!((ep0, at(0)), (legacy, legacy));
    assert!(ep0 != at(1) && at(1) != at(2) && at(1) == at(1));
}
