use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use pplx_space_accounts::NodeId;
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_node_model::NodeRole;
use pplx_space_node_registration_store::{K8sNodeRegistration, register_k8s_node};
use pplx_space_postgres_pool::Db;
use pplx_space_runtime_environment_catalog_store::{
    CatalogIdentity, CertificationOutcome, CertifiedEnvironment, record_node_certifications,
};
use pplx_space_runtime_environment_policy_store::{
    PolicyChange, PolicyChangeReason, RuntimeEnvironmentPolicy, RuntimeEnvironmentPolicyRecord,
    RuntimeEnvironmentState, set_default, set_environment_state, set_upgrade_on_restore_enabled,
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

fn flag_on(generation: u64) -> RestoreUpgradeFlagState {
    RestoreUpgradeFlagState::Enabled { generation }
}

fn flag_off(generation: u64) -> RestoreUpgradeFlagState {
    RestoreUpgradeFlagState::Disabled { generation }
}

fn precheck(
    lifecycle: SandboxLifecycle,
    allows_runtime_upgrade: bool,
    volume_encryption: bool,
    node_gate: NodeRestoreUpgradeGate,
) -> Result<(), RestoreUpgradeDenial> {
    precheck_restore_upgrade_eligibility(RestoreUpgradePrecheckInput {
        lifecycle,
        allows_runtime_upgrade,
        volume_encryption,
        node_gate,
    })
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

fn fallback_deny(reason: RestoreUpgradeDenial) -> RestoreUpgradeAdmission {
    deny(
        reason,
        OrdinaryRestoreDisposition::FallbackToOrdinaryRestore,
    )
}

fn non_ordinary_deny(reason: RestoreUpgradeDenial) -> RestoreUpgradeAdmission {
    deny(
        reason,
        OrdinaryRestoreDisposition::NotOrdinarySuspendedRestore,
    )
}

fn assert_denies_only_upgrade_and_keeps_ordinary_e0_restore(
    fixture: &E0ToE1Fixture,
    input: &RestoreUpgradeAdmissionInput<'_>,
    expected: RestoreUpgradeDenial,
) {
    let decision = decide_restore_upgrade_admission(input);
    assert_eq!(decision, fallback_deny(expected));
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
            precheck(SandboxLifecycle::Suspended, true, false, gate),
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
                precheck(
                    lifecycle,
                    true,
                    volume_encryption,
                    NodeRestoreUpgradeGate::Confirmed
                ),
                Err(RestoreUpgradeDenial::NotSuspendedRestore)
            );
            let mut input = fixture.base_input(fixture.enabled());
            input.lifecycle = lifecycle;
            input.volume_encryption = volume_encryption;
            assert_eq!(
                decide_restore_upgrade_admission(&input),
                non_ordinary_deny(RestoreUpgradeDenial::NotSuspendedRestore)
            );
        }
    }

    assert_eq!(
        precheck(
            SandboxLifecycle::Suspended,
            false,
            false,
            NodeRestoreUpgradeGate::Confirmed
        ),
        Err(RestoreUpgradeDenial::UpgradeDisallowedByIntent)
    );
    let mut evacuation = fixture.base_input(fixture.enabled());
    evacuation.allows_runtime_upgrade = false;
    assert_eq!(
        decide_restore_upgrade_admission(&evacuation),
        fallback_deny(RestoreUpgradeDenial::UpgradeDisallowedByIntent)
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

    cache.record_committed_snapshot(epoch, t0, RestoreUpgradeFlagState::Unavailable);
    cache.record_committed_snapshot(epoch, t0, RestoreUpgradeFlagState::Unreadable);
    assert_eq!(cache.get_for_generation(3), None);

    cache.record_committed_snapshot(epoch, t0, flag_off(3));
    assert_eq!(cache.get_for_generation(3), Some(flag_off(3)));
    assert_eq!(cache.get_for_generation(4), None);

    // Observation-start TTL: read observed at t2 and published 2s later expires at
    // t2 + 5s; delayed earlier observation (t1 < t2) can't overwrite or restart TTL.
    tokio::time::advance(Duration::from_secs(1)).await;
    let t1 = Instant::now();
    tokio::time::advance(Duration::from_secs(1)).await;
    let t2 = Instant::now();
    tokio::time::advance(Duration::from_secs(2)).await;
    cache.record_committed_snapshot(epoch, t2, flag_on(4));
    cache.record_committed_snapshot(epoch, t1, flag_off(4));
    assert_eq!(cache.get_for_generation(4), Some(flag_on(4)));
    tokio::time::advance(Duration::from_secs(3)).await;
    assert_eq!(cache.get_for_generation(4), None);

    // Even after gen 4 expires, an older delayed generation can't replace it.
    cache.record_committed_snapshot(epoch, Instant::now(), flag_off(3));
    assert_eq!(cache.get_for_generation(3), None);

    cache.invalidate();
    cache.record_committed_snapshot(epoch, Instant::now(), flag_on(4));
    assert_eq!(cache.get_for_generation(4), None);

    let epoch_after = cache.invalidation_epoch();
    cache.record_committed_snapshot(epoch_after, Instant::now(), flag_on(5));
    assert_eq!(cache.get_for_generation(5), Some(flag_on(5)));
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

impl UpgradeSwitch for MockSwitch {
    type Error = String;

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
        precheck(
            SandboxLifecycle::Suspended,
            true,
            true,
            NodeRestoreUpgradeGate::Confirmed
        ),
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
async fn postgres_serialized_reads_off_enabled_rolled_back_corrupt_and_missing_row_consistently()
-> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let db_handle = Db::from(db.pool.clone());
    let cache = RestoreUpgradeFlagCache::default();

    // 1. Default off + steady-state hit skips get_config (flag_from_cache == true).
    let initial = read_serialized_policy_catalog_and_flag(&db_handle, &cache).await?;
    let initial_gen = initial.policy_record.policy.generation;
    assert_eq!(initial.flag, flag_off(initial_gen));
    assert!(!initial.flag_from_cache);
    let initial_hit = read_serialized_policy_catalog_and_flag(&db_handle, &cache).await?;
    assert_eq!(initial_hit.flag, initial.flag);
    assert!(initial_hit.flag_from_cache);

    // 2. Rolled-back enable at initial_gen + 1 never leaks; a later committed
    // pause at that same generation reads Disabled.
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
    rolled_back_tx.rollback().await?;
    let after_rollback = read_serialized_policy_catalog_and_flag(&db_handle, &cache).await?;
    assert_eq!(after_rollback.flag, flag_off(initial_gen));

    let paused_gen = commit_flag(&db_handle, false, Some(initial_gen), "commit pause").await?;
    assert_eq!(paused_gen, speculative_gen);
    let paused_read = read_serialized_policy_catalog_and_flag(&db_handle, &cache).await?;
    assert_eq!(paused_read.flag, flag_off(paused_gen));
    assert!(!paused_read.flag_from_cache);

    // 3. Enable bumps generation, reads Enabled, and hits cache on steady-state follow-up.
    let enabled_gen = commit_flag(&db_handle, true, Some(paused_gen), "enable test").await?;
    assert_ne!(enabled_gen, paused_gen);
    let enabled_read = read_serialized_policy_catalog_and_flag(&db_handle, &cache).await?;
    assert_eq!(enabled_read.flag, flag_on(enabled_gen));
    assert!(!enabled_read.flag_from_cache);
    let enabled_hit = read_serialized_policy_catalog_and_flag(&db_handle, &cache).await?;
    assert_eq!(enabled_hit.flag, enabled_read.flag);
    assert!(enabled_hit.flag_from_cache);

    // 4. Corrupt config JSON denies only upgrade (Unreadable, uncached) while keeping policy+catalog.
    cache.invalidate();
    sqlx::query(sql!(
        "UPDATE runtime_environment_policy
         SET config = '{\"upgrade_on_restore_enabled\": \"true\"}'::jsonb
         WHERE singleton"
    ))
    .execute(&db.pool)
    .await?;
    let corrupt_read = read_serialized_policy_catalog_and_flag(&db_handle, &cache).await?;
    assert_eq!(corrupt_read.flag, RestoreUpgradeFlagState::Unreadable);
    assert_eq!(cache.get_for_generation(enabled_gen), None);
    assert_eq!(
        decide_from_serialized(&corrupt_read, env_ref('0')),
        fallback_deny(RestoreUpgradeDenial::FlagUnreadable)
    );

    // 5. Missing policy row fails policy read (matching store::runtime_environment_policy_and_catalog_serialized).
    sqlx::query(sql!("DELETE FROM runtime_environment_policy"))
        .execute(&db.pool)
        .await?;
    assert!(matches!(
        read_serialized_policy_catalog_and_flag(&db_handle, &cache).await,
        Err(SubstrateError::Failed { .. })
    ));

    Ok(())
}

struct PgUpgradeSwitch {
    db: Db,
    local_cache: Arc<RestoreUpgradeFlagCache>,
}

impl UpgradeSwitch for PgUpgradeSwitch {
    type Error = String;

    async fn disable_if<F>(&self, decide: F) -> Result<SwitchWrite, Self::Error>
    where
        F: FnOnce(UpgradeSwitchState) -> Option<PolicyChange> + Send,
    {
        let mut tx = self.db.begin().await.map_err(|e| e.to_string())?;
        let generation = pplx_space_runtime_environment_policy_store::lock_generation(&mut tx)
            .await
            .map_err(|e| e.to_string())?;
        let enabled = pplx_space_runtime_environment_policy_store::get_config(&mut tx)
            .await
            .map_err(|e| e.to_string())?
            .upgrade_on_restore_enabled();
        let current = UpgradeSwitchState {
            generation,
            enabled,
        };
        let Some(change) = decide(current) else {
            tx.rollback().await.map_err(|e| e.to_string())?;
            return Ok(SwitchWrite::Unchanged(current));
        };
        let new_gen = set_upgrade_on_restore_enabled(&mut tx, false, Some(generation), &change)
            .await
            .map_err(|e| e.to_string())?;
        tx.commit().await.map_err(|e| e.to_string())?;
        self.local_cache.invalidate();
        Ok(SwitchWrite::Disabled {
            previous_generation: generation,
            generation: new_gen,
        })
    }
}

async fn seed_e0_to_e1_pg(
    db: &Db,
    e0: EnvironmentReference,
    e1: EnvironmentReference,
) -> Result<u64, Box<dyn std::error::Error + Send + Sync>> {
    let node_id = NodeId::new();
    let name = format!("space-test-node-{}", node_id.as_uuid().simple());
    let uid = format!("uid-{node_id}");
    let mut tx = db.begin().await?;
    register_k8s_node(
        &mut tx,
        K8sNodeRegistration {
            node_id,
            name: &name,
            uid: &uid,
            role: NodeRole::Worker,
            address: Some("10.0.0.95"),
            state: "ready",
            manage_state: true,
            instance_id: None,
        },
        |_| {},
    )
    .await?;
    let cert = |reference, ver, fmt, edge| CertifiedEnvironment {
        reference,
        identity: Some(CatalogIdentity {
            runtime: "firecracker".to_owned(),
            runtime_version: ver,
            kernel_version: "6.1.155".to_owned(),
            state_format_name: "firecracker-snapshot".to_owned(),
            state_format_version: fmt,
        }),
        version_sort_key: None,
        upgrade_edges: BTreeSet::from([edge]),
        memory_edges: BTreeSet::new(),
    };
    let outcome = record_node_certifications(
        &mut tx,
        node_id,
        &[
            cert(e0, "1.15.1".to_owned(), "9.0.0".to_owned(), e1),
            cert(e1, "1.17.0".to_owned(), "12.0.0".to_owned(), e0),
        ],
    )
    .await?;
    assert_eq!(outcome, CertificationOutcome::Recorded);
    let change = PolicyChange {
        actor: None,
        reason: PolicyChangeReason::new("seed e0->e1 policy")?,
    };
    set_default(&mut tx, e1, &change).await?;
    set_environment_state(&mut tx, e0, RuntimeEnvironmentState::Deprecated, &change).await?;
    let enabled_gen = set_upgrade_on_restore_enabled(&mut tx, true, None, &change).await?;
    tx.commit().await?;
    Ok(enabled_gen)
}

fn decide_from_serialized(
    snapshot: &SerializedRestoreUpgradeSnapshot,
    source: EnvironmentReference,
) -> RestoreUpgradeAdmission {
    decide_restore_upgrade_admission(&RestoreUpgradeAdmissionInput {
        lifecycle: SandboxLifecycle::Suspended,
        allows_runtime_upgrade: true,
        volume_encryption: false,
        flag: snapshot.flag,
        node_gate: NodeRestoreUpgradeGate::Confirmed,
        snapshot: PolicySnapshotState::Available(RestoreUpgradePolicySnapshot {
            policy_record: &snapshot.policy_record,
            catalog: &snapshot.catalog,
        }),
        sandbox_source: Some(source),
        requested_target: None,
    })
}

#[tokio::test]
async fn replica_b_committed_disable_immediately_denies_replica_a_next_admission_despite_warm_cache()
-> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let db_handle = Db::from(db.pool.clone());
    let (e0, e1) = (env_ref('0'), env_ref('1'));
    let enabled_gen = seed_e0_to_e1_pg(&db_handle, e0, e1).await?;

    // Long TTL (60s) proves denial comes from generation mismatch on the live
    // FOR KEY SHARE read, never from TTL expiry or cross-replica invalidation.
    let replica_a_cache = Arc::new(RestoreUpgradeFlagCache::with_ttl(Duration::from_secs(60)));
    let replica_b_cache = Arc::new(RestoreUpgradeFlagCache::with_ttl(Duration::from_secs(60)));

    // 1. Replica A admits E0 -> E1 and warms its local 60s cache at enabled_gen.
    let snap_a1 = read_serialized_policy_catalog_and_flag(&db_handle, &replica_a_cache).await?;
    assert!(!snap_a1.flag_from_cache);
    let admit = decide_from_serialized(&snap_a1, e0);
    assert_eq!(
        admit,
        RestoreUpgradeAdmission::Admit(AdmittedRestoreUpgrade {
            pair: RestoreUpgradePair {
                source: e0,
                target: e1,
            },
            admitted_generation: enabled_gen,
        })
    );
    let snap_a1_hit = read_serialized_policy_catalog_and_flag(&db_handle, &replica_a_cache).await?;
    assert!(snap_a1_hit.flag_from_cache);
    assert_eq!(decide_from_serialized(&snap_a1_hit, e0), admit);

    // 2. Replica B commits auto-disable; only Replica B's cache is invalidated.
    let replica_b_switch = PgUpgradeSwitch {
        db: db_handle.clone(),
        local_cache: Arc::clone(&replica_b_cache),
    };
    let failure = RestoreFailure {
        sandbox_id: SandboxId::new(),
        activation_attempt_id: Some(SandboxActivationAttemptId::new()),
        kind: admit.restore_kind(),
        detail: "replica B upgrade attempt failed",
    };
    let disabled_gen = match disable_restore_upgrades_on_failure(&replica_b_switch, &failure)
        .await
        .expect("pg auto-disable")
    {
        DisableOutcome::Disabled {
            generation,
            admitted_generation,
            policy_changed_since_admission,
        } => {
            assert_eq!(admitted_generation, enabled_gen);
            assert!(!policy_changed_since_admission);
            generation
        }
        other => panic!("expected Disabled outcome, got {other:?}"),
    };
    assert_eq!(disabled_gen, enabled_gen + 1);
    assert_eq!(
        replica_a_cache.get_for_generation(enabled_gen),
        Some(flag_on(enabled_gen))
    );

    // 3. Replica A's very next admission immediately observes disabled_gen and
    // denies only the upgrade while preserving ordinary E0 restore.
    let snap_a2 = read_serialized_policy_catalog_and_flag(&db_handle, &replica_a_cache).await?;
    assert!(!snap_a2.flag_from_cache);
    assert_eq!(snap_a2.policy_record.policy.generation, disabled_gen);
    assert_eq!(snap_a2.flag, flag_off(disabled_gen));
    assert_eq!(
        decide_from_serialized(&snap_a2, e0),
        fallback_deny(RestoreUpgradeDenial::FlagDisabled)
    );
    let snap_a2_hit = read_serialized_policy_catalog_and_flag(&db_handle, &replica_a_cache).await?;
    assert!(snap_a2_hit.flag_from_cache);
    assert_eq!(snap_a2_hit.flag, snap_a2.flag);

    // 4. In-flight FOR UPDATE pause on Replica B blocks Replica A's FOR KEY SHARE
    // read until commit, then Replica A immediately observes the disabled gen.
    let reenabled_gen = commit_flag(&db_handle, true, Some(disabled_gen), "re-enable").await?;
    let snap_a3 = read_serialized_policy_catalog_and_flag(&db_handle, &replica_a_cache).await?;
    assert!(decide_from_serialized(&snap_a3, e0).admitted().is_some());

    let mut tx_b = db.pool.begin().await?;
    let in_flight_gen = set_upgrade_on_restore_enabled(
        &mut *tx_b,
        false,
        Some(reenabled_gen),
        &PolicyChange {
            actor: None,
            reason: PolicyChangeReason::new("in-flight pause")?,
        },
    )
    .await?;
    let db_a = db_handle.clone();
    let cache_a = Arc::clone(&replica_a_cache);
    let handle_a =
        tokio::spawn(async move { read_serialized_policy_catalog_and_flag(&db_a, &cache_a).await });
    let wait_deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let blocked: bool = sqlx::query_scalar(sql!(
            "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE NOT granted AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))"
        ))
        .fetch_one(&mut *tx_b)
        .await?;
        if blocked {
            break;
        }
        assert!(
            Instant::now() < wait_deadline,
            "timed out waiting for PostgreSQL to report Replica A blocked on Replica B's FOR UPDATE lock"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        !handle_a.is_finished(),
        "Replica A must remain blocked behind Replica B's uncommitted FOR UPDATE pause"
    );
    tx_b.commit().await?;
    let snap_a4 = handle_a.await??;
    assert_eq!(snap_a4.policy_record.policy.generation, in_flight_gen);
    assert_eq!(
        decide_from_serialized(&snap_a4, e0),
        fallback_deny(RestoreUpgradeDenial::FlagDisabled)
    );

    Ok(())
}
