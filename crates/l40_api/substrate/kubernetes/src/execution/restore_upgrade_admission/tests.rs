use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_postgres_pool::Db;
use pplx_space_runtime_environment_policy_store::{
    PolicyChange, PolicyChangeReason, RuntimeEnvironmentPolicy, RuntimeEnvironmentPolicyRecord,
    RuntimeEnvironmentState, set_upgrade_on_restore_enabled,
};
use pplx_space_sandbox_model::{SandboxActivationAttemptId, SandboxId, SandboxLifecycle};
use pplx_space_sql_locator::sql;
use pplx_space_substrate::restore_upgrade_auto_disable::{
    DisableOutcome, RestoreFailure, RestoreKind, SwitchWrite, UpgradeSwitch, UpgradeSwitchState,
    disable_restore_upgrades_on_failure,
};
use pplx_space_substrate::runtime_upgrade::{
    CatalogEnvironment, RuntimePlan, UpgradeActivation, decide,
};
use tokio::sync::Mutex as AsyncMutex;
use tokio::time::Instant;

use super::*;

fn env_ref(hex_digit: char) -> EnvironmentReference {
    format!(
        "sha256:{}",
        std::iter::repeat_n(hex_digit, 64).collect::<String>()
    )
    .parse()
    .expect("valid sha256 environment reference")
}

fn catalog_entry(
    reference: EnvironmentReference,
    upgrade_edges: impl IntoIterator<Item = EnvironmentReference>,
    memory_edges: impl IntoIterator<Item = EnvironmentReference>,
) -> CatalogEnvironment {
    CatalogEnvironment {
        reference,
        runtime: "firecracker".to_owned(),
        runtime_version: "1.17.0".to_owned(),
        kernel_version: "6.1.155".to_owned(),
        state_format_name: "firecracker-vmstate".to_owned(),
        state_format_version: "12.0.0".to_owned(),
        upgrade_edges: upgrade_edges.into_iter().collect(),
        memory_edges: memory_edges.into_iter().collect(),
    }
}

struct E0ToE1Fixture {
    e0: EnvironmentReference,
    e1: EnvironmentReference,
    e2: EnvironmentReference,
    policy_record: RuntimeEnvironmentPolicyRecord,
    catalog: Vec<CatalogEnvironment>,
}

impl E0ToE1Fixture {
    fn new(generation: u64) -> Self {
        let (e0, e1, e2) = (env_ref('0'), env_ref('1'), env_ref('2'));
        let policy_record = RuntimeEnvironmentPolicyRecord {
            policy: RuntimeEnvironmentPolicy {
                generation,
                default_environment: Some(e1),
                legacy_unbound_allowed: Some(true),
                environments: BTreeMap::from([
                    (e0, RuntimeEnvironmentState::Deprecated),
                    (e1, RuntimeEnvironmentState::Allowed),
                ]),
            },
            memory_retired_environments: BTreeSet::new(),
            last_change: None,
            environment_changes: BTreeMap::new(),
            environment_memory_changes: BTreeMap::new(),
        };
        let catalog = vec![catalog_entry(e0, [e1], []), catalog_entry(e1, [e0], [])];
        Self {
            e0,
            e1,
            e2,
            policy_record,
            catalog,
        }
    }

    fn enabled(&self) -> RestoreUpgradeFlagState {
        RestoreUpgradeFlagState::Enabled {
            generation: self.policy_record.policy.generation,
        }
    }

    fn disabled(&self) -> RestoreUpgradeFlagState {
        RestoreUpgradeFlagState::Disabled {
            generation: self.policy_record.policy.generation,
        }
    }

    fn base_input(&self, flag: RestoreUpgradeFlagState) -> RestoreUpgradeAdmissionInput<'_> {
        RestoreUpgradeAdmissionInput {
            lifecycle: SandboxLifecycle::Suspended,
            allows_runtime_upgrade: true,
            volume_encryption: false,
            flag,
            node_gate: NodeRestoreUpgradeGate::Confirmed,
            snapshot: PolicySnapshotState::Available(RestoreUpgradePolicySnapshot {
                policy_record: &self.policy_record,
                catalog: &self.catalog,
            }),
            sandbox_source: Some(self.e0),
            requested_target: None,
        }
    }

    fn ordinary_e0_restore_plan(&self) -> RuntimePlan {
        let e0_catalog = self.catalog.iter().find(|row| row.reference == self.e0);
        decide(
            &self.policy_record.policy,
            &self.policy_record.memory_retired_environments,
            UpgradeActivation::Restore,
            self.e0,
            e0_catalog,
        )
    }
}

fn deny(
    reason: RestoreUpgradeDenial,
    ordinary_restore: OrdinaryRestoreDisposition,
) -> RestoreUpgradeAdmission {
    RestoreUpgradeAdmission::Deny {
        reason,
        ordinary_restore,
    }
}

fn assert_denies_only_upgrade_and_keeps_ordinary_e0_restore(
    fixture: &E0ToE1Fixture,
    input: &RestoreUpgradeAdmissionInput<'_>,
    expected: RestoreUpgradeDenial,
) {
    let decision = decide_restore_upgrade_admission(input);
    assert_eq!(
        decision,
        deny(
            expected,
            OrdinaryRestoreDisposition::FallbackToOrdinaryRestore
        )
    );
    assert!(decision.falls_back_to_ordinary_restore());
    assert_eq!(decision.restore_kind(), RestoreKind::Ordinary);
    assert_eq!(fixture.ordinary_e0_restore_plan(), RuntimePlan::AsRecorded);
}

#[test]
fn explicit_enabled_flag_and_exact_authoritative_pair_admits_with_snapshot_generation() {
    let fixture = E0ToE1Fixture::new(42);
    let decision = decide_restore_upgrade_admission(&fixture.base_input(fixture.enabled()));

    assert_eq!(
        decision,
        RestoreUpgradeAdmission::Admit(AdmittedRestoreUpgrade {
            pair: RestoreUpgradePair {
                source: fixture.e0,
                target: fixture.e1
            },
            admitted_generation: 42,
        })
    );
    assert_eq!(
        decision.restore_kind(),
        RestoreKind::Upgrade {
            admitted_generation: 42
        }
    );
    assert!(!decision.falls_back_to_ordinary_restore());

    let mut matching_target = fixture.base_input(fixture.enabled());
    matching_target.requested_target = Some(fixture.e1);
    assert_eq!(decide_restore_upgrade_admission(&matching_target), decision);
}

#[test]
fn flag_off_denies_only_upgrade_and_keeps_ordinary_e0_restore_allowed() {
    let fixture = E0ToE1Fixture::new(7);
    assert_denies_only_upgrade_and_keeps_ordinary_e0_restore(
        &fixture,
        &fixture.base_input(fixture.disabled()),
        RestoreUpgradeDenial::FlagDisabled,
    );
}

#[test]
fn flag_unavailable_denies_only_upgrade_and_keeps_ordinary_e0_restore_allowed() {
    let fixture = E0ToE1Fixture::new(7);
    assert_denies_only_upgrade_and_keeps_ordinary_e0_restore(
        &fixture,
        &fixture.base_input(RestoreUpgradeFlagState::Unavailable),
        RestoreUpgradeDenial::FlagUnavailable,
    );
}

#[test]
fn flag_unreadable_denies_only_upgrade_and_keeps_ordinary_e0_restore_allowed() {
    let fixture = E0ToE1Fixture::new(7);
    assert_denies_only_upgrade_and_keeps_ordinary_e0_restore(
        &fixture,
        &fixture.base_input(RestoreUpgradeFlagState::Unreadable),
        RestoreUpgradeDenial::FlagUnreadable,
    );
}

#[test]
fn stale_or_mismatched_flag_generation_fails_closed_to_ordinary_restore() {
    let fixture = E0ToE1Fixture::new(10);
    for mismatched_generation in [9, 11] {
        assert_denies_only_upgrade_and_keeps_ordinary_e0_restore(
            &fixture,
            &fixture.base_input(RestoreUpgradeFlagState::Enabled {
                generation: mismatched_generation,
            }),
            RestoreUpgradeDenial::FlagGenerationMismatch,
        );
    }
}

#[test]
fn target_node_gate_unconfirmed_fails_closed_to_ordinary_restore() {
    let fixture = E0ToE1Fixture::new(9);
    for gate in [
        NodeRestoreUpgradeGate::Disabled,
        NodeRestoreUpgradeGate::Unknown,
    ] {
        assert_eq!(
            precheck_restore_upgrade_eligibility(RestoreUpgradePrecheckInput {
                lifecycle: SandboxLifecycle::Suspended,
                allows_runtime_upgrade: true,
                volume_encryption: false,
                node_gate: gate,
            }),
            Err(RestoreUpgradeDenial::TargetNodeGateUnconfirmed),
        );
        let mut input = fixture.base_input(fixture.enabled());
        input.node_gate = gate;
        assert_denies_only_upgrade_and_keeps_ordinary_e0_restore(
            &fixture,
            &input,
            RestoreUpgradeDenial::TargetNodeGateUnconfirmed,
        );
    }
}

#[test]
fn non_suspended_lifecycle_and_evacuation_intent_are_denied_before_db() {
    let fixture = E0ToE1Fixture::new(9);
    for lifecycle in [
        SandboxLifecycle::Stopped,
        SandboxLifecycle::Started,
        SandboxLifecycle::Paused,
    ] {
        for volume_encryption in [false, true] {
            assert_eq!(
                precheck_restore_upgrade_eligibility(RestoreUpgradePrecheckInput {
                    lifecycle,
                    allows_runtime_upgrade: true,
                    volume_encryption,
                    node_gate: NodeRestoreUpgradeGate::Confirmed,
                }),
                Err(RestoreUpgradeDenial::NotSuspendedRestore)
            );
            let mut input = fixture.base_input(fixture.enabled());
            input.lifecycle = lifecycle;
            input.volume_encryption = volume_encryption;
            assert_eq!(
                decide_restore_upgrade_admission(&input),
                deny(
                    RestoreUpgradeDenial::NotSuspendedRestore,
                    OrdinaryRestoreDisposition::NotOrdinarySuspendedRestore,
                )
            );
        }
    }

    assert_eq!(
        precheck_restore_upgrade_eligibility(RestoreUpgradePrecheckInput {
            lifecycle: SandboxLifecycle::Suspended,
            allows_runtime_upgrade: false,
            volume_encryption: false,
            node_gate: NodeRestoreUpgradeGate::Confirmed,
        }),
        Err(RestoreUpgradeDenial::UpgradeDisallowedByIntent)
    );
    let mut evacuation = fixture.base_input(fixture.enabled());
    evacuation.allows_runtime_upgrade = false;
    assert_eq!(
        decide_restore_upgrade_admission(&evacuation),
        deny(
            RestoreUpgradeDenial::UpgradeDisallowedByIntent,
            OrdinaryRestoreDisposition::FallbackToOrdinaryRestore,
        )
    );
}

#[test]
fn arbitrary_and_non_authoritative_pairs_are_denied() {
    let fallback = OrdinaryRestoreDisposition::FallbackToOrdinaryRestore;
    let non_ordinary = OrdinaryRestoreDisposition::NotOrdinarySuspendedRestore;

    let check_input = |mutate: fn(&E0ToE1Fixture, &mut RestoreUpgradeAdmissionInput<'_>),
                       expected: RestoreUpgradeAdmission| {
        let fixture = E0ToE1Fixture::new(11);
        let mut input = fixture.base_input(fixture.enabled());
        mutate(&fixture, &mut input);
        assert_eq!(decide_restore_upgrade_admission(&input), expected);
    };
    check_input(
        |f, i| i.sandbox_source = Some(f.e1),
        deny(RestoreUpgradeDenial::AlreadyOnTarget, fallback),
    );
    check_input(
        |f, i| i.requested_target = Some(f.e2),
        deny(RestoreUpgradeDenial::TargetNotAuthoritative, fallback),
    );
    check_input(
        |_, i| i.sandbox_source = None,
        deny(RestoreUpgradeDenial::UnattributedSource, fallback),
    );
    check_input(
        |f, i| i.sandbox_source = Some(f.e2),
        deny(RestoreUpgradeDenial::SourceUnlisted, non_ordinary),
    );
    check_input(
        |_, i| i.snapshot = PolicySnapshotState::Unavailable,
        deny(RestoreUpgradeDenial::PolicyUnavailable, fallback),
    );
    check_input(
        |_, i| i.snapshot = PolicySnapshotState::Unreadable,
        deny(RestoreUpgradeDenial::PolicyUnreadable, fallback),
    );

    let check_fixture = |mutate: fn(&mut E0ToE1Fixture), expected: RestoreUpgradeAdmission| {
        let mut fixture = E0ToE1Fixture::new(11);
        mutate(&mut fixture);
        assert_eq!(
            decide_restore_upgrade_admission(&fixture.base_input(fixture.enabled())),
            expected
        );
    };
    check_fixture(
        |f| {
            f.policy_record
                .policy
                .environments
                .insert(f.e0, RuntimeEnvironmentState::Allowed);
        },
        deny(RestoreUpgradeDenial::SourceNotDeprecated, fallback),
    );
    check_fixture(
        |f| {
            f.policy_record
                .policy
                .environments
                .insert(f.e0, RuntimeEnvironmentState::Blocked);
        },
        deny(RestoreUpgradeDenial::SourceBlocked, non_ordinary),
    );
    check_fixture(
        |f| {
            f.policy_record.memory_retired_environments.insert(f.e0);
        },
        deny(RestoreUpgradeDenial::SourceMemoryRetired, non_ordinary),
    );
    check_fixture(
        |f| f.policy_record.policy.default_environment = None,
        deny(RestoreUpgradeDenial::NoAllowedDefault, fallback),
    );
    // Empty bootstrap policy (no default, no environment rows) preserves ordinary restore.
    check_fixture(
        |f| {
            f.policy_record.policy.default_environment = None;
            f.policy_record.policy.environments.clear();
            assert_eq!(f.ordinary_e0_restore_plan(), RuntimePlan::AsRecorded);
        },
        deny(RestoreUpgradeDenial::NoAllowedDefault, fallback),
    );
    check_fixture(
        |f| f.catalog = vec![catalog_entry(f.e0, [], []), catalog_entry(f.e1, [], [])],
        deny(RestoreUpgradeDenial::EdgeNotCertified, fallback),
    );
    check_fixture(
        |f| {
            f.catalog = vec![
                catalog_entry(f.e0, [f.e1], [f.e1]),
                catalog_entry(f.e1, [], []),
            ]
        },
        deny(RestoreUpgradeDenial::MemoryEdgePreferred, fallback),
    );

    let mut ambiguous = E0ToE1Fixture::new(11);
    ambiguous
        .policy_record
        .policy
        .environments
        .insert(ambiguous.e2, RuntimeEnvironmentState::Deprecated);
    ambiguous
        .catalog
        .push(catalog_entry(ambiguous.e2, [ambiguous.e1], []));
    assert_eq!(
        authoritative_restore_upgrade_pair(&ambiguous.policy_record, &ambiguous.catalog),
        Err(RestoreUpgradeDenial::AmbiguousAuthoritativePair)
    );
    assert_eq!(
        decide_restore_upgrade_admission(&ambiguous.base_input(ambiguous.enabled())),
        deny(RestoreUpgradeDenial::AmbiguousAuthoritativePair, fallback)
    );
}

#[test]
fn mandatory_restore_handling_stays_independent_of_optional_upgrade_gates() {
    let expected = deny(
        RestoreUpgradeDenial::FlagDisabled,
        OrdinaryRestoreDisposition::NotOrdinarySuspendedRestore,
    );

    let mut blocked = E0ToE1Fixture::new(12);
    blocked
        .policy_record
        .policy
        .environments
        .insert(blocked.e0, RuntimeEnvironmentState::Blocked);
    assert_eq!(
        decide_restore_upgrade_admission(&blocked.base_input(blocked.disabled())),
        expected
    );

    let mut memory_retired = E0ToE1Fixture::new(12);
    memory_retired
        .policy_record
        .memory_retired_environments
        .insert(memory_retired.e0);
    assert_eq!(
        decide_restore_upgrade_admission(&memory_retired.base_input(memory_retired.disabled())),
        expected
    );
    let mut unattributed_while_retired = memory_retired.base_input(memory_retired.disabled());
    unattributed_while_retired.sandbox_source = None;
    assert_eq!(
        decide_restore_upgrade_admission(&unattributed_while_retired),
        expected
    );
}

#[tokio::test(start_paused = true)]
async fn flag_cache_hits_same_generation_enforces_monotonic_observation_ttl_and_never_caches_errors()
 {
    let cache = RestoreUpgradeFlagCache::with_ttl(Duration::from_secs(5));
    let epoch = cache.invalidation_epoch();
    let t0 = Instant::now();
    let unreachable_db = Db::unreachable_for_tests();

    cache.record_committed_snapshot(epoch, t0, RestoreUpgradeFlagState::Unavailable);
    cache.record_committed_snapshot(epoch, t0, RestoreUpgradeFlagState::Unreadable);
    assert_eq!(cache.get_for_generation(3), None);

    cache.record_committed_snapshot(
        epoch,
        t0,
        RestoreUpgradeFlagState::Disabled { generation: 3 },
    );
    assert_eq!(
        cache.get_for_generation(3),
        Some(RestoreUpgradeFlagState::Disabled { generation: 3 })
    );
    assert_eq!(cache.get_for_generation(4), None);
    // Steady-state hit uses zero DB queries (unreachable DB proves no query ran).
    assert_eq!(
        resolve_restore_upgrade_flag_for_committed_policy(&unreachable_db, &cache, 3).await,
        RestoreUpgradeFlagState::Disabled { generation: 3 }
    );

    // Observation-start TTL: read observed at t2 and published 2s later expires at
    // t2 + 5s; delayed earlier observation (t1 < t2) can't overwrite or restart TTL.
    tokio::time::advance(Duration::from_secs(1)).await;
    let t1 = Instant::now();
    tokio::time::advance(Duration::from_secs(1)).await;
    let t2 = Instant::now();
    tokio::time::advance(Duration::from_secs(2)).await;
    cache.record_committed_snapshot(
        epoch,
        t2,
        RestoreUpgradeFlagState::Enabled { generation: 4 },
    );
    cache.record_committed_snapshot(
        epoch,
        t1,
        RestoreUpgradeFlagState::Disabled { generation: 4 },
    );
    assert_eq!(
        cache.get_for_generation(4),
        Some(RestoreUpgradeFlagState::Enabled { generation: 4 })
    );
    tokio::time::advance(Duration::from_secs(3)).await;
    assert_eq!(cache.get_for_generation(4), None);

    // Even after gen 4 expires, an older delayed generation can't replace it.
    cache.record_committed_snapshot(
        epoch,
        Instant::now(),
        RestoreUpgradeFlagState::Disabled { generation: 3 },
    );
    assert_eq!(cache.get_for_generation(3), None);

    cache.invalidate();
    cache.record_committed_snapshot(
        epoch,
        Instant::now(),
        RestoreUpgradeFlagState::Enabled { generation: 4 },
    );
    assert_eq!(cache.get_for_generation(4), None);

    let epoch_after = cache.invalidation_epoch();
    cache.record_committed_snapshot(
        epoch_after,
        Instant::now(),
        RestoreUpgradeFlagState::Enabled { generation: 5 },
    );
    assert_eq!(
        resolve_restore_upgrade_flag_for_committed_policy(&unreachable_db, &cache, 5).await,
        RestoreUpgradeFlagState::Enabled { generation: 5 }
    );
    tokio::time::advance(Duration::from_secs(5)).await;
    assert_eq!(cache.get_for_generation(5), None);
}

struct MockSwitch {
    state: AsyncMutex<UpgradeSwitchState>,
    calls: AtomicU32,
}

impl MockSwitch {
    fn enabled_at(generation: u64) -> Self {
        Self {
            state: AsyncMutex::new(UpgradeSwitchState {
                generation,
                enabled: true,
            }),
            calls: AtomicU32::new(0),
        }
    }
}

#[derive(Debug)]
struct MockSwitchError;

impl fmt::Display for MockSwitchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("mock switch error")
    }
}

impl UpgradeSwitch for MockSwitch {
    type Error = MockSwitchError;

    async fn disable_if<F>(&self, decide: F) -> Result<SwitchWrite, Self::Error>
    where
        F: FnOnce(UpgradeSwitchState) -> Option<PolicyChange> + Send,
    {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let mut state = self.state.lock().await;
        let current = *state;
        if decide(current).is_some() {
            state.enabled = false;
            state.generation += 1;
            Ok(SwitchWrite::Disabled {
                previous_generation: current.generation,
                generation: state.generation,
            })
        } else {
            Ok(SwitchWrite::Unchanged(current))
        }
    }
}

// Alert event fields and correlation are tested by the owning module in
// `pplx_space_substrate::restore_upgrade_auto_disable::tests`.
#[tokio::test]
async fn encrypted_sandbox_skips_before_admission_keeps_ordinary_restore_and_never_auto_disables() {
    let fixture = E0ToE1Fixture::new(15);
    assert_eq!(
        precheck_restore_upgrade_eligibility(RestoreUpgradePrecheckInput {
            lifecycle: SandboxLifecycle::Suspended,
            allows_runtime_upgrade: true,
            volume_encryption: true,
            node_gate: NodeRestoreUpgradeGate::Confirmed,
        }),
        Err(RestoreUpgradeDenial::EncryptedSandbox),
    );

    let mut input = fixture.base_input(fixture.enabled());
    input.volume_encryption = true;
    assert_denies_only_upgrade_and_keeps_ordinary_e0_restore(
        &fixture,
        &input,
        RestoreUpgradeDenial::EncryptedSandbox,
    );

    let decision = decide_restore_upgrade_admission(&input);
    let switch = MockSwitch::enabled_at(15);
    let failure = RestoreFailure {
        sandbox_id: SandboxId::new(),
        activation_attempt_id: Some(SandboxActivationAttemptId::new()),
        kind: decision.restore_kind(),
        detail: "simulated ordinary restore error on encrypted sandbox",
    };
    assert_eq!(
        disable_restore_upgrades_on_failure(&switch, &failure)
            .await
            .expect("not an upgrade"),
        DisableOutcome::NotAnUpgrade
    );
    assert_eq!(switch.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn admitted_upgrade_failure_disables_switch_and_ordinary_failure_leaves_it_untouched() {
    let fixture = E0ToE1Fixture::new(20);
    let admitted = decide_restore_upgrade_admission(&fixture.base_input(fixture.enabled()));
    let switch = MockSwitch::enabled_at(20);
    let (sandbox_id, attempt_id) = (SandboxId::new(), SandboxActivationAttemptId::new());

    let failure = RestoreFailure {
        sandbox_id,
        activation_attempt_id: Some(attempt_id),
        kind: admitted.restore_kind(),
        detail: "attempt disk boot failed on target runtime",
    };
    assert_eq!(
        disable_restore_upgrades_on_failure(&switch, &failure)
            .await
            .expect("disable"),
        DisableOutcome::Disabled {
            admitted_generation: 20,
            generation: 21,
            policy_changed_since_admission: false,
        }
    );
    assert_eq!(switch.calls.load(Ordering::SeqCst), 1);

    assert_eq!(
        disable_restore_upgrades_on_failure(&switch, &failure)
            .await
            .expect("already disabled"),
        DisableOutcome::AlreadyDisabled { generation: 21 }
    );

    let ordinary = decide_restore_upgrade_admission(&fixture.base_input(fixture.disabled()));
    let calls_before = switch.calls.load(Ordering::SeqCst);
    let ordinary_failure = RestoreFailure {
        sandbox_id,
        activation_attempt_id: Some(attempt_id),
        kind: ordinary.restore_kind(),
        detail: "ordinary E0 restore error",
    };
    assert_eq!(
        disable_restore_upgrades_on_failure(&switch, &ordinary_failure)
            .await
            .expect("ordinary"),
        DisableOutcome::NotAnUpgrade
    );
    assert_eq!(switch.calls.load(Ordering::SeqCst), calls_before);
}

async fn commit_flag(
    db: &Db,
    enabled: bool,
    expected_gen: Option<u64>,
    reason: &str,
) -> Result<u64, Box<dyn std::error::Error + Send + Sync>> {
    let mut tx = db.begin().await?;
    let generation = set_upgrade_on_restore_enabled(
        &mut tx,
        enabled,
        expected_gen,
        &PolicyChange {
            actor: None,
            reason: PolicyChangeReason::new(reason)?,
        },
    )
    .await?;
    tx.commit().await?;
    Ok(generation)
}

#[tokio::test]
async fn postgres_snapshot_reads_off_enabled_rolled_back_corrupt_and_missing_row_consistently()
-> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let db_handle = Db::from(db.pool.clone());
    let unreachable_db = Db::unreachable_for_tests();
    let cache = RestoreUpgradeFlagCache::default();

    // 1. Default off + zero-DB-query steady-state hit.
    let initial = read_restore_upgrade_flag_snapshot(&db_handle, &cache).await;
    let initial_gen = initial
        .policy_record
        .as_ref()
        .expect("seed row")
        .policy
        .generation;
    assert_eq!(
        initial.flag,
        RestoreUpgradeFlagState::Disabled {
            generation: initial_gen
        }
    );
    assert_eq!(
        resolve_restore_upgrade_flag_for_committed_policy(&unreachable_db, &cache, initial_gen)
            .await,
        RestoreUpgradeFlagState::Disabled {
            generation: initial_gen
        }
    );

    // 2. Rolled-back enable at initial_gen + 1 never leaks into cache; a later
    // committed pause at that same generation reads Disabled.
    let mut rolled_back_tx = db_handle.begin().await?;
    let speculative_gen = set_upgrade_on_restore_enabled(
        &mut rolled_back_tx,
        true,
        Some(initial_gen),
        &PolicyChange {
            actor: None,
            reason: PolicyChangeReason::new("rolled-back enable test")?,
        },
    )
    .await?;
    assert_eq!(speculative_gen, initial_gen + 1);
    assert_eq!(
        read_restore_upgrade_flag_snapshot(&db_handle, &cache)
            .await
            .flag,
        RestoreUpgradeFlagState::Disabled {
            generation: initial_gen
        }
    );
    rolled_back_tx.rollback().await?;

    let paused_gen = commit_flag(&db_handle, false, Some(initial_gen), "commit pause").await?;
    assert_eq!(paused_gen, speculative_gen);
    assert_eq!(
        resolve_restore_upgrade_flag_for_committed_policy(&db_handle, &cache, paused_gen).await,
        RestoreUpgradeFlagState::Disabled {
            generation: paused_gen
        }
    );

    // 3. Enable via typed setter bumps generation and hits cache with zero DB queries.
    let enabled_gen = commit_flag(&db_handle, true, Some(paused_gen), "enable test").await?;
    assert_ne!(enabled_gen, paused_gen);
    let enabled_read = read_restore_upgrade_flag_snapshot(&db_handle, &cache).await;
    assert_eq!(
        enabled_read.flag,
        RestoreUpgradeFlagState::Enabled {
            generation: enabled_gen
        }
    );
    assert_eq!(
        enabled_read
            .policy_record
            .as_ref()
            .expect("policy row")
            .policy
            .generation,
        enabled_gen
    );
    assert_eq!(
        resolve_restore_upgrade_flag_for_committed_policy(&unreachable_db, &cache, enabled_gen)
            .await,
        RestoreUpgradeFlagState::Enabled {
            generation: enabled_gen
        }
    );

    // 4. Corrupt config JSON reads Unreadable and isn't cached.
    cache.invalidate();
    sqlx::query(sql!(
        "UPDATE runtime_environment_policy
         SET config = '{\"upgrade_on_restore_enabled\": \"true\"}'::jsonb
         WHERE singleton"
    ))
    .execute(&db.pool)
    .await?;
    let corrupt_read = read_restore_upgrade_flag_snapshot(&db_handle, &cache).await;
    assert_eq!(corrupt_read.flag, RestoreUpgradeFlagState::Unreadable);
    assert_eq!(cache.get_for_generation(enabled_gen), None);

    // 5. Missing policy row reads Unavailable without returning an error.
    sqlx::query(sql!("DELETE FROM runtime_environment_policy"))
        .execute(&db.pool)
        .await?;
    let missing_read = read_restore_upgrade_flag_snapshot(&db_handle, &cache).await;
    assert_eq!(missing_read.flag, RestoreUpgradeFlagState::Unavailable);
    assert!(missing_read.policy_record.is_none());

    Ok(())
}
