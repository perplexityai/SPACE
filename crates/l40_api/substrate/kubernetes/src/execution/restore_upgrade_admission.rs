//! Admission policy decision for upgrading a suspended sandbox onto a newer
//! runtime environment during restore.
//!
//! Owns the pure policy decision, authoritative per-cluster `(source, target)`
//! pair derivation, and a generation-keyed cache over the existing
//! `upgrade_on_restore_enabled` policy flag. Dispatch wiring from
//! `drive_prepared_wake` and pod creation is deferred until the per-attempt
//! disk copy, quarantine-first failure handling, and node-side restore-upgrade
//! guard land; nothing on the live restore path calls this module yet.
//!
//! Fail-closed rules:
//! - Encrypted sandboxes (`volume_encryption == true`) skip before admission
//!   and fall back to ordinary restore until encrypted attempt-disk support
//!   lands; they map to [`RestoreKind::Ordinary`] and never trigger
//!   auto-disable.
//! - One cluster flag (`upgrade_on_restore_enabled`): off, unavailable,
//!   unreadable, or mismatched generation denies only the upgrade while
//!   ordinary restore stays governed by cluster policy unchanged.
//! - Target node gate must confirm `upgrade_on_restore_enabled` is active.
//! - Exact authoritative per-cluster `(source, target)` pair derived from
//!   `runtime_environment_policy` and unretired `runtime_environments`;
//!   arbitrary or ambiguous pairs are denied.
//! - In-memory pre-checks short-circuit ineligible restores with zero DB reads;
//!   steady-state eligible restores hit [`RestoreUpgradeFlagCache`] keyed by
//!   committed `policy.generation` with zero extra queries, and cache misses
//!   coalesce behind one committed read-only `REPEATABLE READ` snapshot.

#![allow(
    dead_code,
    reason = "dispatch wiring from drive_prepared_wake is deferred until per-attempt disk copy, quarantine-first failure handling, and the restore-upgrade guard land"
)]

use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_postgres_pool::{Db, Tx};
use pplx_space_runtime_environment_policy_store::{
    ClusterRuntimeEnvironmentConfig, GetPolicyError, GetRuntimeEnvironmentConfigError,
    RuntimeEnvironmentPolicyRecord, RuntimeEnvironmentState,
};
use pplx_space_sandbox_model::SandboxLifecycle;
use pplx_space_substrate::restore_upgrade_auto_disable::RestoreKind;
use pplx_space_substrate::runtime_upgrade::{CatalogEnvironment, POLICY_CACHE_TTL};
use tokio::time::Instant;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RestoreUpgradePair {
    pub(crate) source: EnvironmentReference,
    pub(crate) target: EnvironmentReference,
}

/// State of `upgrade_on_restore_enabled`, bound to its observed `generation`
/// when valid so a stale read can't admit against a different policy snapshot.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RestoreUpgradeFlagState {
    Enabled { generation: u64 },
    Disabled { generation: u64 },
    Unavailable,
    Unreadable,
}

impl RestoreUpgradeFlagState {
    pub(crate) fn from_bool(generation: u64, enabled: bool) -> Self {
        if enabled {
            Self::Enabled { generation }
        } else {
            Self::Disabled { generation }
        }
    }

    pub(crate) fn from_config_result(
        generation: u64,
        result: Result<ClusterRuntimeEnvironmentConfig, GetRuntimeEnvironmentConfigError>,
    ) -> Self {
        match result {
            Ok(config) => Self::from_bool(generation, config.upgrade_on_restore_enabled()),
            Err(GetRuntimeEnvironmentConfigError::InvalidConfig(_)) => Self::Unreadable,
            Err(
                GetRuntimeEnvironmentConfigError::PolicyRowMissing
                | GetRuntimeEnvironmentConfigError::Database(_),
            ) => Self::Unavailable,
        }
    }
}

/// Whether the target node confirmed `upgrade_on_restore_enabled` is active.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) enum NodeRestoreUpgradeGate {
    Confirmed,
    Disabled,
    #[default]
    Unknown,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct RestoreUpgradePolicySnapshot<'a> {
    pub(crate) policy_record: &'a RuntimeEnvironmentPolicyRecord,
    pub(crate) catalog: &'a [CatalogEnvironment],
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum PolicySnapshotState<'a> {
    Available(RestoreUpgradePolicySnapshot<'a>),
    Unavailable,
    Unreadable,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RestoreUpgradePrecheckInput {
    pub(crate) lifecycle: SandboxLifecycle,
    pub(crate) allows_runtime_upgrade: bool,
    pub(crate) volume_encryption: bool,
    pub(crate) node_gate: NodeRestoreUpgradeGate,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct RestoreUpgradeAdmissionInput<'a> {
    pub(crate) lifecycle: SandboxLifecycle,
    pub(crate) allows_runtime_upgrade: bool,
    pub(crate) volume_encryption: bool,
    pub(crate) flag: RestoreUpgradeFlagState,
    pub(crate) node_gate: NodeRestoreUpgradeGate,
    pub(crate) snapshot: PolicySnapshotState<'a>,
    pub(crate) sandbox_source: Option<EnvironmentReference>,
    pub(crate) requested_target: Option<EnvironmentReference>,
}

/// Whether ordinary suspended restore remains available when upgrade is denied.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum OrdinaryRestoreDisposition {
    FallbackToOrdinaryRestore,
    NotOrdinarySuspendedRestore,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RestoreUpgradeDenial {
    NotSuspendedRestore,
    EncryptedSandbox,
    UpgradeDisallowedByIntent,
    FlagDisabled,
    FlagUnavailable,
    FlagUnreadable,
    FlagGenerationMismatch,
    TargetNodeGateUnconfirmed,
    PolicyUnavailable,
    PolicyUnreadable,
    NoAllowedDefault,
    UnattributedSource,
    AlreadyOnTarget,
    SourceNotDeprecated,
    SourceBlocked,
    SourceMemoryRetired,
    SourceUnlisted,
    MemoryEdgePreferred,
    EdgeNotCertified,
    NoAuthoritativePair,
    AmbiguousAuthoritativePair,
    TargetNotAuthoritative,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct AdmittedRestoreUpgrade {
    pub(crate) pair: RestoreUpgradePair,
    pub(crate) admitted_generation: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RestoreUpgradeAdmission {
    Admit(AdmittedRestoreUpgrade),
    Deny {
        reason: RestoreUpgradeDenial,
        ordinary_restore: OrdinaryRestoreDisposition,
    },
}

impl RestoreUpgradeAdmission {
    pub(crate) fn admitted(&self) -> Option<AdmittedRestoreUpgrade> {
        match *self {
            Self::Admit(admitted) => Some(admitted),
            Self::Deny { .. } => None,
        }
    }

    pub(crate) fn denial(&self) -> Option<RestoreUpgradeDenial> {
        match *self {
            Self::Admit(_) => None,
            Self::Deny { reason, .. } => Some(reason),
        }
    }

    pub(crate) fn falls_back_to_ordinary_restore(&self) -> bool {
        matches!(
            self,
            Self::Deny {
                ordinary_restore: OrdinaryRestoreDisposition::FallbackToOrdinaryRestore,
                ..
            }
        )
    }

    /// Map to the circuit breaker's [`RestoreKind`]. Every denied or skipped
    /// path — encrypted sandboxes included — maps to [`RestoreKind::Ordinary`].
    pub(crate) fn restore_kind(&self) -> RestoreKind {
        match *self {
            Self::Admit(admitted) => RestoreKind::Upgrade {
                admitted_generation: admitted.admitted_generation,
            },
            Self::Deny { .. } => RestoreKind::Ordinary,
        }
    }
}

/// Derive whether ordinary suspended restore remains available independently of
/// optional upgrade gates (`flag`, `volume_encryption`, `node_gate`,
/// `allows_runtime_upgrade`, `requested_target`).
fn ordinary_restore_disposition(
    input: &RestoreUpgradeAdmissionInput<'_>,
) -> OrdinaryRestoreDisposition {
    if input.lifecycle != SandboxLifecycle::Suspended {
        return OrdinaryRestoreDisposition::NotOrdinarySuspendedRestore;
    }
    let PolicySnapshotState::Available(snapshot) = input.snapshot else {
        return OrdinaryRestoreDisposition::FallbackToOrdinaryRestore;
    };
    let policy = &snapshot.policy_record.policy;
    // Without a default, policy narrows nothing (`runtime_upgrade::decide`).
    if policy.default_environment.is_none() {
        return OrdinaryRestoreDisposition::FallbackToOrdinaryRestore;
    }
    let Some(source) = input.sandbox_source else {
        return if snapshot
            .policy_record
            .memory_retired_environments
            .is_empty()
        {
            OrdinaryRestoreDisposition::FallbackToOrdinaryRestore
        } else {
            OrdinaryRestoreDisposition::NotOrdinarySuspendedRestore
        };
    };
    if snapshot
        .policy_record
        .memory_retired_environments
        .contains(&source)
    {
        return OrdinaryRestoreDisposition::NotOrdinarySuspendedRestore;
    }
    match policy.environments.get(&source) {
        Some(RuntimeEnvironmentState::Allowed | RuntimeEnvironmentState::Deprecated) => {
            OrdinaryRestoreDisposition::FallbackToOrdinaryRestore
        }
        Some(RuntimeEnvironmentState::Blocked) | None => {
            OrdinaryRestoreDisposition::NotOrdinarySuspendedRestore
        }
    }
}

/// Fast in-memory pre-check run before any policy/catalog DB read.
pub(crate) fn precheck_restore_upgrade_eligibility(
    input: RestoreUpgradePrecheckInput,
) -> Result<(), RestoreUpgradeDenial> {
    if input.lifecycle != SandboxLifecycle::Suspended {
        return Err(RestoreUpgradeDenial::NotSuspendedRestore);
    }
    if input.volume_encryption {
        return Err(RestoreUpgradeDenial::EncryptedSandbox);
    }
    if !input.allows_runtime_upgrade {
        return Err(RestoreUpgradeDenial::UpgradeDisallowedByIntent);
    }
    if input.node_gate != NodeRestoreUpgradeGate::Confirmed {
        return Err(RestoreUpgradeDenial::TargetNodeGateUnconfirmed);
    }
    Ok(())
}

/// Derive the cluster's single authoritative `(source, target)` restore-upgrade
/// pair: `target` is the `Allowed` default in the unretired catalog, `source`
/// is the unique `Deprecated`, non-memory-retired environment with a certified
/// cold-boot `upgrade_edges` entry and no `memory_edges` entry to `target`.
pub(crate) fn authoritative_restore_upgrade_pair(
    policy_record: &RuntimeEnvironmentPolicyRecord,
    catalog: &[CatalogEnvironment],
) -> Result<RestoreUpgradePair, RestoreUpgradeDenial> {
    let policy = &policy_record.policy;
    let Some(target) = policy.default_environment else {
        return Err(RestoreUpgradeDenial::NoAllowedDefault);
    };
    if policy.environments.get(&target) != Some(&RuntimeEnvironmentState::Allowed) {
        return Err(RestoreUpgradeDenial::NoAllowedDefault);
    }
    if !catalog.iter().any(|row| row.reference == target) {
        return Err(RestoreUpgradeDenial::NoAuthoritativePair);
    }

    let mut matched: Option<EnvironmentReference> = None;
    for (&source, &state) in &policy.environments {
        if source == target
            || state != RuntimeEnvironmentState::Deprecated
            || policy_record.memory_retired_environments.contains(&source)
        {
            continue;
        }
        let Some(row) = catalog.iter().find(|entry| entry.reference == source) else {
            continue;
        };
        if row.memory_edges.contains(&target) || !row.upgrade_edges.contains(&target) {
            continue;
        }
        if matched.replace(source).is_some() {
            return Err(RestoreUpgradeDenial::AmbiguousAuthoritativePair);
        }
    }

    matched
        .map(|source| RestoreUpgradePair { source, target })
        .ok_or(RestoreUpgradeDenial::NoAuthoritativePair)
}

/// Evaluate restore-upgrade admission policy purely from its inputs.
pub(crate) fn decide_restore_upgrade_admission(
    input: &RestoreUpgradeAdmissionInput<'_>,
) -> RestoreUpgradeAdmission {
    let deny = |reason| RestoreUpgradeAdmission::Deny {
        reason,
        ordinary_restore: ordinary_restore_disposition(input),
    };

    if input.lifecycle != SandboxLifecycle::Suspended {
        return deny(RestoreUpgradeDenial::NotSuspendedRestore);
    }
    if input.volume_encryption {
        return deny(RestoreUpgradeDenial::EncryptedSandbox);
    }
    if !input.allows_runtime_upgrade {
        return deny(RestoreUpgradeDenial::UpgradeDisallowedByIntent);
    }

    let flag_generation = match input.flag {
        RestoreUpgradeFlagState::Enabled { generation } => generation,
        RestoreUpgradeFlagState::Disabled { .. } => {
            return deny(RestoreUpgradeDenial::FlagDisabled);
        }
        RestoreUpgradeFlagState::Unavailable => return deny(RestoreUpgradeDenial::FlagUnavailable),
        RestoreUpgradeFlagState::Unreadable => return deny(RestoreUpgradeDenial::FlagUnreadable),
    };

    if input.node_gate != NodeRestoreUpgradeGate::Confirmed {
        return deny(RestoreUpgradeDenial::TargetNodeGateUnconfirmed);
    }

    let snapshot = match input.snapshot {
        PolicySnapshotState::Available(snapshot) => snapshot,
        PolicySnapshotState::Unavailable => return deny(RestoreUpgradeDenial::PolicyUnavailable),
        PolicySnapshotState::Unreadable => return deny(RestoreUpgradeDenial::PolicyUnreadable),
    };

    let policy = &snapshot.policy_record.policy;
    if flag_generation != policy.generation {
        return deny(RestoreUpgradeDenial::FlagGenerationMismatch);
    }

    // Check for an allowed default before classifying `source` so an empty
    // bootstrap policy preserves ordinary restore (`runtime_upgrade::decide`).
    let Some(target) = policy.default_environment else {
        return deny(RestoreUpgradeDenial::NoAllowedDefault);
    };
    if policy.environments.get(&target) != Some(&RuntimeEnvironmentState::Allowed) {
        return deny(RestoreUpgradeDenial::NoAllowedDefault);
    }

    let Some(source) = input.sandbox_source else {
        return deny(RestoreUpgradeDenial::UnattributedSource);
    };
    if snapshot
        .policy_record
        .memory_retired_environments
        .contains(&source)
    {
        return deny(RestoreUpgradeDenial::SourceMemoryRetired);
    }
    match policy.environments.get(&source) {
        Some(RuntimeEnvironmentState::Deprecated) => {}
        Some(RuntimeEnvironmentState::Allowed) => {
            return deny(if source == target {
                RestoreUpgradeDenial::AlreadyOnTarget
            } else {
                RestoreUpgradeDenial::SourceNotDeprecated
            });
        }
        Some(RuntimeEnvironmentState::Blocked) => return deny(RestoreUpgradeDenial::SourceBlocked),
        None => return deny(RestoreUpgradeDenial::SourceUnlisted),
    }
    if source == target {
        return deny(RestoreUpgradeDenial::AlreadyOnTarget);
    }

    let target_in_catalog = snapshot.catalog.iter().any(|row| row.reference == target);
    let source_catalog = snapshot.catalog.iter().find(|row| row.reference == source);
    let Some(source_row) = source_catalog.filter(|_| target_in_catalog) else {
        return deny(RestoreUpgradeDenial::EdgeNotCertified);
    };
    if source_row.memory_edges.contains(&target) {
        return deny(RestoreUpgradeDenial::MemoryEdgePreferred);
    }
    if !source_row.upgrade_edges.contains(&target) {
        return deny(RestoreUpgradeDenial::EdgeNotCertified);
    }

    let authoritative_pair =
        match authoritative_restore_upgrade_pair(snapshot.policy_record, snapshot.catalog) {
            Ok(pair) => pair,
            Err(denial) => return deny(denial),
        };
    if authoritative_pair != (RestoreUpgradePair { source, target }) {
        return deny(RestoreUpgradeDenial::NoAuthoritativePair);
    }
    if input
        .requested_target
        .is_some_and(|requested| requested != authoritative_pair.target)
    {
        return deny(RestoreUpgradeDenial::TargetNotAuthoritative);
    }

    RestoreUpgradeAdmission::Admit(AdmittedRestoreUpgrade {
        pair: authoritative_pair,
        admitted_generation: flag_generation,
    })
}

#[derive(Clone, Copy, Debug)]
struct CachedFlagEntry {
    generation: u64,
    enabled: bool,
    observed_at: Instant,
}

#[derive(Clone, Copy, Debug)]
struct CacheState {
    epoch: u64,
    highest_generation: Option<u64>,
    entry: Option<CachedFlagEntry>,
}

/// Process-local cache of committed `upgrade_on_restore_enabled` readings
/// keyed by `runtime_environment_policy.generation`.
///
/// Populated only after dedicated read-only `REPEATABLE READ` snapshots
/// commit. TTL is anchored to snapshot observation start, older generations
/// never replace newer ones even after expiry, and errors are never cached.
#[derive(Debug)]
pub(crate) struct RestoreUpgradeFlagCache {
    ttl: Duration,
    invalidation_epoch: AtomicU64,
    cached: Mutex<CacheState>,
    refresh_lock: tokio::sync::Mutex<()>,
}

impl Default for RestoreUpgradeFlagCache {
    fn default() -> Self {
        Self::with_ttl(POLICY_CACHE_TTL)
    }
}

impl RestoreUpgradeFlagCache {
    pub(crate) fn with_ttl(ttl: Duration) -> Self {
        Self {
            ttl,
            invalidation_epoch: AtomicU64::new(0),
            cached: Mutex::new(CacheState {
                epoch: 0,
                highest_generation: None,
                entry: None,
            }),
            refresh_lock: tokio::sync::Mutex::new(()),
        }
    }

    pub(crate) fn get_for_generation(&self, generation: u64) -> Option<RestoreUpgradeFlagState> {
        let epoch = self.invalidation_epoch.load(Ordering::Acquire);
        let guard = self.cached.lock().unwrap_or_else(|e| e.into_inner());
        if guard.epoch != epoch {
            return None;
        }
        let entry = guard.entry?;
        if entry.generation != generation || entry.observed_at.elapsed() >= self.ttl {
            return None;
        }
        Some(RestoreUpgradeFlagState::from_bool(
            entry.generation,
            entry.enabled,
        ))
    }

    fn record_committed_snapshot(
        &self,
        epoch_before: u64,
        observed_at: Instant,
        state: RestoreUpgradeFlagState,
    ) {
        let (generation, enabled) = match state {
            RestoreUpgradeFlagState::Enabled { generation } => (generation, true),
            RestoreUpgradeFlagState::Disabled { generation } => (generation, false),
            RestoreUpgradeFlagState::Unavailable | RestoreUpgradeFlagState::Unreadable => return,
        };
        if observed_at.elapsed() >= self.ttl {
            return;
        }
        let mut guard = self.cached.lock().unwrap_or_else(|e| e.into_inner());
        if self.invalidation_epoch.load(Ordering::Acquire) != epoch_before {
            return;
        }
        if guard.epoch == epoch_before {
            if guard
                .highest_generation
                .is_some_and(|highest| generation < highest)
            {
                return;
            }
            if guard.entry.is_some_and(|existing| {
                existing.generation == generation && observed_at < existing.observed_at
            }) {
                return;
            }
        }
        *guard = CacheState {
            epoch: epoch_before,
            highest_generation: Some(generation),
            entry: Some(CachedFlagEntry {
                generation,
                enabled,
                observed_at,
            }),
        };
    }

    pub(crate) fn invalidation_epoch(&self) -> u64 {
        self.invalidation_epoch.load(Ordering::Acquire)
    }

    pub(crate) fn invalidate(&self) {
        let epoch = self
            .invalidation_epoch
            .fetch_add(1, Ordering::AcqRel)
            .wrapping_add(1);
        if let Ok(mut guard) = self.cached.try_lock() {
            *guard = CacheState {
                epoch,
                highest_generation: None,
                entry: None,
            };
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct FlagSnapshotRead {
    pub(crate) policy_record: Option<RuntimeEnvironmentPolicyRecord>,
    pub(crate) flag: RestoreUpgradeFlagState,
}

impl FlagSnapshotRead {
    fn unavailable() -> Self {
        Self {
            policy_record: None,
            flag: RestoreUpgradeFlagState::Unavailable,
        }
    }

    fn unreadable() -> Self {
        Self {
            policy_record: None,
            flag: RestoreUpgradeFlagState::Unreadable,
        }
    }
}

async fn rollback_snapshot(snapshot: Tx<'_>) {
    if let Err(err) = snapshot.rollback().await {
        tracing::warn!(
            error = %err,
            "failed to roll back read-only restore-upgrade policy snapshot"
        );
    }
}

/// Resolve `upgrade_on_restore_enabled` for an already-committed policy
/// `generation` with zero DB queries on steady-state cache hits; concurrent
/// misses coalesce onto one committed read-only `REPEATABLE READ` snapshot.
pub(crate) async fn resolve_restore_upgrade_flag_for_committed_policy(
    db: &Db,
    cache: &RestoreUpgradeFlagCache,
    committed_generation: u64,
) -> RestoreUpgradeFlagState {
    if let Some(cached) = cache.get_for_generation(committed_generation) {
        return cached;
    }
    let _refresh_guard = cache.refresh_lock.lock().await;
    if let Some(cached) = cache.get_for_generation(committed_generation) {
        return cached;
    }
    read_restore_upgrade_flag_snapshot_locked(db, cache)
        .await
        .flag
}

/// Read `policy_record` and `upgrade_on_restore_enabled` together in one
/// committed read-only `REPEATABLE READ` snapshot, failing closed on DB,
/// commit, missing-row, or config-decode errors.
pub(crate) async fn read_restore_upgrade_flag_snapshot(
    db: &Db,
    cache: &RestoreUpgradeFlagCache,
) -> FlagSnapshotRead {
    let _refresh_guard = cache.refresh_lock.lock().await;
    read_restore_upgrade_flag_snapshot_locked(db, cache).await
}

async fn read_restore_upgrade_flag_snapshot_locked(
    db: &Db,
    cache: &RestoreUpgradeFlagCache,
) -> FlagSnapshotRead {
    let observed_at = Instant::now();
    let epoch_before = cache.invalidation_epoch();
    let mut snapshot = match db.begin_snapshot().await {
        Ok(snapshot) => snapshot,
        Err(err) => {
            tracing::warn!(
                error = %err,
                "failed to begin read-only restore-upgrade policy snapshot; failing closed"
            );
            return FlagSnapshotRead::unavailable();
        }
    };
    let policy_record =
        match pplx_space_runtime_environment_policy_store::get_record(&mut snapshot).await {
            Ok(record) => record,
            Err(GetPolicyError::PolicyRowMissing | GetPolicyError::Database(_)) => {
                rollback_snapshot(snapshot).await;
                return FlagSnapshotRead::unavailable();
            }
            Err(_) => {
                rollback_snapshot(snapshot).await;
                return FlagSnapshotRead::unreadable();
            }
        };
    let generation = policy_record.policy.generation;
    let (flag, should_cache) = if let Some(cached) = cache.get_for_generation(generation) {
        (cached, false)
    } else {
        let state = RestoreUpgradeFlagState::from_config_result(
            generation,
            pplx_space_runtime_environment_policy_store::get_config(&mut snapshot).await,
        );
        (state, true)
    };
    if let Err(err) = snapshot.commit().await {
        tracing::warn!(
            error = %err,
            generation,
            "failed to commit read-only restore-upgrade policy snapshot; failing closed"
        );
        return FlagSnapshotRead::unavailable();
    }
    if should_cache {
        cache.record_committed_snapshot(epoch_before, observed_at, flag);
    }
    FlagSnapshotRead {
        policy_record: Some(policy_record),
        flag,
    }
}

#[cfg(test)]
mod tests;
