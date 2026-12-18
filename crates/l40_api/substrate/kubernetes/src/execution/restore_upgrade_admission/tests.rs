use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_runtime_environment_policy_store::{
    PolicyChange, PolicyChangeReason, RuntimeEnvironmentPolicy, RuntimeEnvironmentPolicyRecord,
    RuntimeEnvironmentState, set_upgrade_on_restore_enabled,
};
use pplx_space_sandbox_model::{SandboxActivationAttemptId, SandboxId, SandboxLifecycle};
use pplx_space_sql_locator::sql;
use pplx_space_substrate::restore_upgrade_auto_disable::{
    AUTO_DISABLE_EVENT, AUTO_DISABLE_TARGET, DisableOutcome, RestoreFailure, RestoreKind,
    SwitchWrite, UpgradeSwitch, UpgradeSwitchState, disable_restore_upgrades_on_failure,
};
use pplx_space_substrate::runtime_upgrade::{
    CatalogEnvironment, RuntimePlan, UpgradeActivation, decide,
};
use tokio::sync::Mutex as AsyncMutex;
use tracing::Level;
use tracing::field::{Field, Visit};
use tracing::instrument::WithSubscriber;
use tracing_subscriber::layer::{Context, SubscriberExt};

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
        let e0 = env_ref('0');
        let e1 = env_ref('1');
        let e2 = env_ref('2');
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

    fn snapshot(&self) -> RestoreUpgradePolicySnapshot<'_> {
        RestoreUpgradePolicySnapshot {
            policy_record: &self.policy_record,
            catalog: &self.catalog,
        }
    }

    fn base_input(&self, flag: RestoreUpgradeFlagState) -> RestoreUpgradeAdmissionInput<'_> {
        RestoreUpgradeAdmissionInput {
            lifecycle: SandboxLifecycle::Suspended,
            allows_runtime_upgrade: true,
            volume_encryption: false,
            flag,
            node_gate: NodeRestoreUpgradeGate::Confirmed,
            snapshot: PolicySnapshotState::Available(self.snapshot()),
            sandbox_source: Some(self.e0),
            requested_target: None,
        }
    }

    /// Ordinary restore decision on `origin/main` for a suspended E0 sandbox.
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

fn assert_denies_only_upgrade_and_keeps_ordinary_e0_restore(
    fixture: &E0ToE1Fixture,
    input: &RestoreUpgradeAdmissionInput<'_>,
    expected: RestoreUpgradeDenial,
) {
    let decision = decide_restore_upgrade_admission(input);
    assert_eq!(
        decision,
        RestoreUpgradeAdmission::Deny {
            reason: expected,
            ordinary_restore: OrdinaryRestoreDisposition::FallbackToOrdinaryRestore,
        }
    );
    assert!(decision.falls_back_to_ordinary_restore());
    assert_eq!(decision.restore_kind(), RestoreKind::Ordinary);
    assert_eq!(fixture.ordinary_e0_restore_plan(), RuntimePlan::AsRecorded);
}

#[test]
fn explicit_enabled_flag_and_exact_authoritative_pair_admits_with_snapshot_generation() {
    let fixture = E0ToE1Fixture::new(42);
    let decision =
        decide_restore_upgrade_admission(&fixture.base_input(RestoreUpgradeFlagState::Enabled));

    assert_eq!(
        decision,
        RestoreUpgradeAdmission::Admit(AdmittedRestoreUpgrade {
            pair: RestoreUpgradePair {
                source: fixture.e0,
                target: fixture.e1,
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

    let mut matching_target = fixture.base_input(RestoreUpgradeFlagState::Enabled);
    matching_target.requested_target = Some(fixture.e1);
    assert_eq!(decide_restore_upgrade_admission(&matching_target), decision);
}

#[test]
fn flag_off_denies_only_upgrade_and_keeps_ordinary_e0_restore_allowed() {
    let fixture = E0ToE1Fixture::new(7);
    assert_denies_only_upgrade_and_keeps_ordinary_e0_restore(
        &fixture,
        &fixture.base_input(RestoreUpgradeFlagState::Disabled),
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
        let mut input = fixture.base_input(RestoreUpgradeFlagState::Enabled);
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
        assert_eq!(
            precheck_restore_upgrade_eligibility(RestoreUpgradePrecheckInput {
                lifecycle,
                allows_runtime_upgrade: true,
                volume_encryption: false,
                node_gate: NodeRestoreUpgradeGate::Confirmed,
            }),
            Err(RestoreUpgradeDenial::NotSuspendedRestore)
        );
        let mut input = fixture.base_input(RestoreUpgradeFlagState::Enabled);
        input.lifecycle = lifecycle;
        assert_eq!(
            decide_restore_upgrade_admission(&input),
            RestoreUpgradeAdmission::Deny {
                reason: RestoreUpgradeDenial::NotSuspendedRestore,
                ordinary_restore: OrdinaryRestoreDisposition::NotOrdinarySuspendedRestore,
            }
        );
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
    let mut evacuation = fixture.base_input(RestoreUpgradeFlagState::Enabled);
    evacuation.allows_runtime_upgrade = false;
    assert_eq!(
        decide_restore_upgrade_admission(&evacuation),
        RestoreUpgradeAdmission::Deny {
            reason: RestoreUpgradeDenial::UpgradeDisallowedByIntent,
            ordinary_restore: OrdinaryRestoreDisposition::FallbackToOrdinaryRestore,
        }
    );
}

#[test]
fn arbitrary_and_non_authoritative_pairs_are_denied() {
    let deny = |reason, ordinary_restore| RestoreUpgradeAdmission::Deny {
        reason,
        ordinary_restore,
    };
    let fallback = OrdinaryRestoreDisposition::FallbackToOrdinaryRestore;
    let non_ordinary = OrdinaryRestoreDisposition::NotOrdinarySuspendedRestore;

    let check_input = |mutate: fn(&E0ToE1Fixture, &mut RestoreUpgradeAdmissionInput<'_>),
                       expected: RestoreUpgradeAdmission| {
        let fixture = E0ToE1Fixture::new(11);
        let mut input = fixture.base_input(RestoreUpgradeFlagState::Enabled);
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
            decide_restore_upgrade_admission(&fixture.base_input(RestoreUpgradeFlagState::Enabled)),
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
    check_fixture(
        |f| f.catalog = vec![catalog_entry(f.e0, [], []), catalog_entry(f.e1, [], [])],
        deny(RestoreUpgradeDenial::EdgeNotCertified, fallback),
    );
    check_fixture(
        |f| {
            f.catalog = vec![
                catalog_entry(f.e0, [f.e1], [f.e1]),
                catalog_entry(f.e1, [], []),
            ];
        },
        deny(RestoreUpgradeDenial::MemoryEdgePreferred, fallback),
    );

    // Two Deprecated sources both with certified cold-boot edges to E1: fail closed.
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
        decide_restore_upgrade_admission(&ambiguous.base_input(RestoreUpgradeFlagState::Enabled)),
        deny(RestoreUpgradeDenial::AmbiguousAuthoritativePair, fallback)
    );
}

#[tokio::test(start_paused = true)]
async fn flag_cache_hits_same_generation_busts_on_bump_and_never_caches_errors() {
    let cache = RestoreUpgradeFlagCache::with_ttl(Duration::from_secs(5));
    let epoch = cache.invalidation_epoch();

    // Errors are never cached.
    cache.record_for_generation(epoch, 3, RestoreUpgradeFlagState::Unavailable);
    cache.record_for_generation(epoch, 3, RestoreUpgradeFlagState::Unreadable);
    assert_eq!(cache.get_for_generation(3), None);

    // Valid Disabled caches for gen 3, hits at gen 3, misses at gen 4.
    cache.record_for_generation(epoch, 3, RestoreUpgradeFlagState::Disabled);
    assert_eq!(
        cache.get_for_generation(3),
        Some(RestoreUpgradeFlagState::Disabled)
    );
    assert_eq!(cache.get_for_generation(4), None);

    // Generation bump immediately replaces older entry.
    cache.record_for_generation(epoch, 4, RestoreUpgradeFlagState::Enabled);
    assert_eq!(
        cache.get_for_generation(4),
        Some(RestoreUpgradeFlagState::Enabled)
    );
    assert_eq!(cache.get_for_generation(3), None);

    // Explicit invalidation clears immediately.
    cache.invalidate();
    assert_eq!(cache.get_for_generation(4), None);

    // Stale read from before invalidation can't repopulate the cache.
    cache.record_for_generation(epoch, 4, RestoreUpgradeFlagState::Enabled);
    assert_eq!(cache.get_for_generation(4), None);

    // Fresh entry expires after TTL.
    let epoch_after = cache.invalidation_epoch();
    cache.record_for_generation(epoch_after, 5, RestoreUpgradeFlagState::Enabled);
    assert_eq!(
        cache.get_for_generation(5),
        Some(RestoreUpgradeFlagState::Enabled)
    );
    tokio::time::advance(Duration::from_secs(5)).await;
    assert_eq!(cache.get_for_generation(5), None);
}

#[derive(Clone, Debug)]
struct CapturedEvent {
    level: Level,
    fields: BTreeMap<String, String>,
}

struct AlertCapture {
    events: Arc<Mutex<Vec<CapturedEvent>>>,
}

impl AlertCapture {
    fn new() -> (Self, Arc<Mutex<Vec<CapturedEvent>>>) {
        let events = Arc::new(Mutex::new(Vec::new()));
        (
            Self {
                events: Arc::clone(&events),
            },
            events,
        )
    }
}

struct FieldCollector(BTreeMap<String, String>);

impl Visit for FieldCollector {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.0.insert(field.name().to_owned(), format!("{value:?}"));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name().to_owned(), value.to_owned());
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.0.insert(field.name().to_owned(), value.to_string());
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.0.insert(field.name().to_owned(), value.to_string());
    }
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for AlertCapture {
    fn on_event(&self, event: &tracing::Event<'_>, _ctx: Context<'_, S>) {
        if event.metadata().target() != AUTO_DISABLE_TARGET {
            return;
        }
        let mut collector = FieldCollector(BTreeMap::new());
        event.record(&mut collector);
        self.events
            .lock()
            .expect("capture lock")
            .push(CapturedEvent {
                level: *event.metadata().level(),
                fields: collector.0,
            });
    }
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

    let mut input = fixture.base_input(RestoreUpgradeFlagState::Enabled);
    input.volume_encryption = true;
    assert_denies_only_upgrade_and_keeps_ordinary_e0_restore(
        &fixture,
        &input,
        RestoreUpgradeDenial::EncryptedSandbox,
    );

    // Even if the subsequent ordinary restore fails, the encrypted skip never
    // counts as an upgrade failure or triggers auto-disable.
    let decision = decide_restore_upgrade_admission(&input);
    let switch = MockSwitch::enabled_at(15);
    let (layer, captured) = AlertCapture::new();
    let failure = RestoreFailure {
        sandbox_id: SandboxId::new(),
        activation_attempt_id: Some(SandboxActivationAttemptId::new()),
        kind: decision.restore_kind(),
        detail: "simulated ordinary restore error on encrypted sandbox",
    };
    let outcome = disable_restore_upgrades_on_failure(&switch, &failure)
        .with_subscriber(tracing_subscriber::registry().with(layer))
        .await
        .expect("not an upgrade");

    assert_eq!(outcome, DisableOutcome::NotAnUpgrade);
    assert_eq!(switch.calls.load(Ordering::SeqCst), 0);
    assert!(captured.lock().expect("capture lock").is_empty());
}

#[tokio::test]
async fn admitted_upgrade_failure_disables_with_correlated_alerts_and_ordinary_emits_none() {
    let fixture = E0ToE1Fixture::new(20);
    let admitted =
        decide_restore_upgrade_admission(&fixture.base_input(RestoreUpgradeFlagState::Enabled));
    let switch = MockSwitch::enabled_at(20);
    let sandbox_id = SandboxId::new();
    let attempt_id = SandboxActivationAttemptId::new();

    let (layer, captured) = AlertCapture::new();
    let subscriber = tracing_subscriber::registry().with(layer);
    let failure = RestoreFailure {
        sandbox_id,
        activation_attempt_id: Some(attempt_id),
        kind: admitted.restore_kind(),
        detail: "attempt disk boot failed on target runtime",
    };
    let outcome = disable_restore_upgrades_on_failure(&switch, &failure)
        .with_subscriber(subscriber)
        .await
        .expect("disable should succeed");

    assert_eq!(
        outcome,
        DisableOutcome::Disabled {
            admitted_generation: 20,
            generation: 21,
            policy_changed_since_admission: false,
        }
    );
    assert_eq!(switch.calls.load(Ordering::SeqCst), 1);

    let events = captured.lock().expect("capture lock").clone();
    assert_eq!(events.len(), 2, "expected disabling + one outcome event");
    assert_eq!(events[0].level, Level::WARN);
    assert_eq!(events[1].level, Level::WARN);
    assert_eq!(
        events[0].fields.get("event").map(String::as_str),
        Some(AUTO_DISABLE_EVENT)
    );
    assert_eq!(
        events[0].fields.get("outcome").map(String::as_str),
        Some("disabling")
    );
    assert_eq!(
        events[1].fields.get("outcome").map(String::as_str),
        Some("disabled")
    );
    assert_eq!(
        events[0].fields.get("report_id"),
        events[1].fields.get("report_id"),
        "disabling and outcome events must share one report_id"
    );
    assert_eq!(
        events[1]
            .fields
            .get("admitted_generation")
            .map(String::as_str),
        Some("20")
    );
    assert_eq!(
        events[1].fields.get("generation").map(String::as_str),
        Some("21")
    );

    // A second failure after the switch is already off sees AlreadyDisabled
    // and doesn't write a second disable.
    let second = disable_restore_upgrades_on_failure(&switch, &failure)
        .await
        .expect("already disabled");
    assert_eq!(second, DisableOutcome::AlreadyDisabled { generation: 21 });

    // Ordinary failure (from flag-off denial) never calls the switch or emits events.
    let ordinary =
        decide_restore_upgrade_admission(&fixture.base_input(RestoreUpgradeFlagState::Disabled));
    let (ordinary_layer, ordinary_captured) = AlertCapture::new();
    let ordinary_subscriber = tracing_subscriber::registry().with(ordinary_layer);
    let ordinary_failure = RestoreFailure {
        sandbox_id,
        activation_attempt_id: Some(attempt_id),
        kind: ordinary.restore_kind(),
        detail: "ordinary E0 restore error",
    };
    let ordinary_outcome = disable_restore_upgrades_on_failure(&switch, &ordinary_failure)
        .with_subscriber(ordinary_subscriber)
        .await
        .expect("ordinary");
    assert_eq!(ordinary_outcome, DisableOutcome::NotAnUpgrade);
    assert!(ordinary_captured.lock().expect("capture lock").is_empty());
}

#[tokio::test]
async fn postgres_snapshot_reads_off_enabled_corrupt_and_missing_row_consistently()
-> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let db_handle = pplx_space_postgres_pool::Db::from(db.pool.clone());
    let cache = RestoreUpgradeFlagCache::default();

    // 1. Default off: flag reads Disabled, ordinary restore stays allowed.
    let initial = read_restore_upgrade_flag_snapshot(&db_handle, &cache).await;
    assert_eq!(initial.flag, RestoreUpgradeFlagState::Disabled);
    let initial_gen = initial
        .policy_record
        .as_ref()
        .expect("seed policy row exists")
        .policy
        .generation;
    assert_eq!(
        cache.get_for_generation(initial_gen),
        Some(RestoreUpgradeFlagState::Disabled),
        "steady-state flag-off restores at the same generation hit the cache"
    );

    // 2. Enable via the policy store's typed setter (bumps generation).
    let mut tx = db_handle.begin().await?;
    let enabled_gen = set_upgrade_on_restore_enabled(
        &mut tx,
        true,
        Some(initial_gen),
        &PolicyChange {
            actor: None,
            reason: PolicyChangeReason::new("enable restore upgrade test")?,
        },
    )
    .await?;
    tx.commit().await?;
    assert_ne!(enabled_gen, initial_gen);

    // Bumped generation misses the cached gen-0 Disabled entry and reads Enabled.
    let enabled_read = read_restore_upgrade_flag_snapshot(&db_handle, &cache).await;
    assert_eq!(enabled_read.flag, RestoreUpgradeFlagState::Enabled);
    assert_eq!(
        enabled_read
            .policy_record
            .as_ref()
            .expect("policy row")
            .policy
            .generation,
        enabled_gen
    );

    // Reading inside an existing transaction hits the cache for enabled_gen
    // and reads directly on cache miss after invalidation.
    let mut tx = db_handle.begin().await?;
    assert_eq!(
        read_restore_upgrade_flag_in_tx(&cache, &mut tx, enabled_gen).await,
        RestoreUpgradeFlagState::Enabled
    );
    cache.invalidate();
    assert_eq!(
        read_restore_upgrade_flag_in_tx(&cache, &mut tx, enabled_gen).await,
        RestoreUpgradeFlagState::Enabled
    );
    tx.rollback().await?;

    // 3. Corrupt config JSON reads Unreadable and isn't cached.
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

    // 4. Missing policy row reads Unavailable and doesn't error.
    sqlx::query(sql!("DELETE FROM runtime_environment_policy"))
        .execute(&db.pool)
        .await?;
    let missing_read = read_restore_upgrade_flag_snapshot(&db_handle, &cache).await;
    assert_eq!(missing_read.flag, RestoreUpgradeFlagState::Unavailable);
    assert!(missing_read.policy_record.is_none());

    Ok(())
}
