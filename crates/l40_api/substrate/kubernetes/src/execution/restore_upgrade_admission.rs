//! Admission policy decision for upgrading a suspended sandbox onto a newer
//! runtime environment during restore.
//!
//! This module owns the pure policy decision, authoritative per-cluster
//! `(source, target)` pair derivation, and a generation-keyed cache over the
//! existing `upgrade_on_restore_enabled` policy flag. Dispatch wiring from the
//! detached restore leader (`drive_prepared_wake`) and pod-creation path is
//! intentionally deferred until the per-attempt disk copy, quarantine-first
//! failure handling, and node-side restore-upgrade guard land; nothing on the
//! live restore path calls this module yet.
//!
//! # Fail-closed rules
//!
//! - **Encrypted sandboxes skip before admission** (`volume_encryption == true`).
//!   Nodes currently refuse encrypted attempt clones, so encrypted sandboxes
//!   fall back to ordinary restore unchanged until encrypted attempt-disk
//!   support lands. That skip maps to [`RestoreKind::Ordinary`], so it never
//!   counts as an upgrade failure or triggers automatic disable.
//! - **One cluster flag (`upgrade_on_restore_enabled`)**: off (`Disabled`),
//!   missing/unreachable (`Unavailable`), or unreadable/corrupt (`Unreadable`)
//!   denies *only* the upgrade; ordinary restore remains available unchanged.
//! - **Target node gate confirmation**: when the target node can't confirm that
//!   `upgrade_on_restore_enabled` is on, admission fails closed to ordinary
//!   restore.
//! - **Exact authoritative per-cluster pair**: upgrades are admitted only for
//!   the cluster's single authoritative `(source, target)` pair derived from
//!   `runtime_environment_policy` and unretired `runtime_environments`
//!   (`source` `Deprecated` and not memory-retired, `target` the `Allowed`
//!   cluster default, certified cold-boot `upgrade_edges` with no
//!   `memory_edges`, and no ambiguous second eligible source). Arbitrary or
//!   mismatched pairs are denied.
//! - **DB load**: in-memory pre-checks short-circuit non-suspended restores,
//!   drain evacuations, encrypted skips, and unconfirmed target nodes with zero
//!   DB reads. Eligible suspended restores reuse the policy/catalog reads the
//!   restore path already performs and cache `upgrade_on_restore_enabled` by
//!   `policy.generation` (bounded by [`POLICY_CACHE_TTL`]), so steady-state
//!   flag-off and flag-on restores add zero extra queries.

#![allow(
    dead_code,
    reason = "dispatch wiring from drive_prepared_wake is deferred until per-attempt disk copy, quarantine-first failure handling, and the restore-upgrade guard land"
)]

use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_postgres_pool::{Db, Executor};
use pplx_space_runtime_environment_policy_store::{
    GetPolicyError, GetRuntimeEnvironmentConfigError, RuntimeEnvironmentPolicyRecord,
    RuntimeEnvironmentState,
};
use pplx_space_sandbox_model::SandboxLifecycle;
use pplx_space_substrate::restore_upgrade_auto_disable::RestoreKind;
use pplx_space_substrate::runtime_upgrade::{CatalogEnvironment, POLICY_CACHE_TTL};
use tokio::time::Instant;

/// An authoritative `(source, target)` runtime-environment upgrade pair for a
/// cluster.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RestoreUpgradePair {
    pub(crate) source: EnvironmentReference,
    pub(crate) target: EnvironmentReference,
}

/// The state of the cluster's single `upgrade_on_restore_enabled` policy flag.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RestoreUpgradeFlagState {
    /// Stored and explicitly `true` at the policy generation read with it.
    Enabled,
    /// Explicitly `false` or absent in a valid policy config object (default off).
    Disabled,
    /// The policy store or policy row wasn't available to read.
    Unavailable,
    /// The stored config JSON couldn't be decoded or held an invalid value type.
    Unreadable,
}

impl RestoreUpgradeFlagState {
    pub(crate) fn from_bool(enabled: bool) -> Self {
        if enabled {
            Self::Enabled
        } else {
            Self::Disabled
        }
    }

    pub(crate) fn from_config_result(
        result: Result<
            pplx_space_runtime_environment_policy_store::ClusterRuntimeEnvironmentConfig,
            GetRuntimeEnvironmentConfigError,
        >,
    ) -> Self {
        match result {
            Ok(config) => Self::from_bool(config.upgrade_on_restore_enabled()),
            Err(GetRuntimeEnvironmentConfigError::InvalidConfig(_)) => Self::Unreadable,
            Err(
                GetRuntimeEnvironmentConfigError::PolicyRowMissing
                | GetRuntimeEnvironmentConfigError::Database(_),
            ) => Self::Unavailable,
        }
    }
}

/// Whether the target node has confirmed that `upgrade_on_restore_enabled` is
/// active in its enforced execution policy.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) enum NodeRestoreUpgradeGate {
    /// Target node confirmed the flag is on.
    Confirmed,
    /// Target node explicitly reports the flag is off.
    Disabled,
    /// Target node hasn't reported the gate state, its policy is unreadable,
    /// or the target node isn't known yet.
    #[default]
    Unknown,
}

/// Authoritative cluster policy and unretired catalog read at one point in
/// time.
#[derive(Clone, Copy, Debug)]
pub(crate) struct RestoreUpgradePolicySnapshot<'a> {
    pub(crate) policy_record: &'a RuntimeEnvironmentPolicyRecord,
    pub(crate) catalog: &'a [CatalogEnvironment],
}

/// Availability of the cluster's policy and catalog snapshot.
#[derive(Clone, Copy, Debug)]
pub(crate) enum PolicySnapshotState<'a> {
    Available(RestoreUpgradePolicySnapshot<'a>),
    Unavailable,
    Unreadable,
}

/// In-memory pre-admission inputs available before touching the policy store.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RestoreUpgradePrecheckInput {
    pub(crate) lifecycle: SandboxLifecycle,
    pub(crate) allows_runtime_upgrade: bool,
    pub(crate) volume_encryption: bool,
    pub(crate) node_gate: NodeRestoreUpgradeGate,
}

/// Full input to [`decide_restore_upgrade_admission`].
#[derive(Clone, Copy, Debug)]
pub(crate) struct RestoreUpgradeAdmissionInput<'a> {
    pub(crate) lifecycle: SandboxLifecycle,
    pub(crate) allows_runtime_upgrade: bool,
    pub(crate) volume_encryption: bool,
    pub(crate) flag: RestoreUpgradeFlagState,
    pub(crate) node_gate: NodeRestoreUpgradeGate,
    pub(crate) snapshot: PolicySnapshotState<'a>,
    /// The checkpoint's attributed source environment, if attribution succeeded.
    pub(crate) sandbox_source: Option<EnvironmentReference>,
    /// Optional explicit target environment requested by a caller; denied if
    /// it doesn't exactly match the cluster's authoritative target.
    pub(crate) requested_target: Option<EnvironmentReference>,
}

/// What happens to the ordinary restore path when an upgrade is denied.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum OrdinaryRestoreDisposition {
    /// Deny only the upgrade; ordinary restore stays available unchanged on
    /// the sandbox's recorded environment wherever ordinary restore policy
    /// permits it.
    FallbackToOrdinaryRestore,
    /// Not an ordinary suspended-restore fallback (for example, a
    /// non-suspended lifecycle or a `blocked` / `memory_retired` environment
    /// governed by mandatory blocked or memory-drop handling).
    NotOrdinarySuspendedRestore,
}

/// Why a restore-time runtime upgrade wasn't admitted.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RestoreUpgradeDenial {
    /// Encrypted sandboxes skip the upgrade before admission until encrypted
    /// attempt-disk support lands; ordinary restore continues unchanged.
    EncryptedSandbox,
    /// Only suspended sandboxes are eligible for restore-time upgrades.
    NotSuspendedRestore,
    /// The restore intent (such as a node-drain evacuation) keeps the
    /// sandbox's recorded environment.
    UpgradeDisallowedByIntent,
    /// Per-cluster `upgrade_on_restore_enabled` is off.
    FlagDisabled,
    /// Per-cluster `upgrade_on_restore_enabled` couldn't be reached.
    FlagUnavailable,
    /// Per-cluster `upgrade_on_restore_enabled` was unreadable or malformed.
    FlagUnreadable,
    /// Target node couldn't confirm that `upgrade_on_restore_enabled` is on.
    TargetNodeGateUnconfirmed,
    /// Cluster policy or catalog snapshot wasn't available.
    PolicyUnavailable,
    /// Cluster policy or catalog snapshot was unreadable.
    PolicyUnreadable,
    /// The checkpoint couldn't be attributed to a single known environment.
    UnattributedSource,
    /// The sandbox is already on the cluster default environment.
    AlreadyOnTarget,
    /// The source environment isn't `deprecated` (for example, still `allowed`).
    SourceNotDeprecated,
    /// The source environment is `blocked`; mandatory blocked-environment
    /// handling applies rather than the optional restore-upgrade switch.
    SourceBlocked,
    /// The source environment has retired checkpoint memory; mandatory
    /// memory-drop handling applies rather than the optional restore-upgrade
    /// switch.
    SourceMemoryRetired,
    /// The source environment has no state in cluster policy.
    SourceUnlisted,
    /// The cluster has no `allowed` default environment.
    NoAllowedDefault,
    /// A certified memory edge connects source to target, so the sandbox
    /// should keep memory on default rather than cold-boot upgrading.
    MemoryEdgePreferred,
    /// No certified cold-boot upgrade edge connects source to target in the
    /// unretired catalog.
    EdgeNotCertified,
    /// The cluster policy and catalog don't yield an authoritative upgrade
    /// pair.
    NoAuthoritativePair,
    /// More than one `deprecated` environment has a certified cold-boot
    /// upgrade edge to the default; fail closed instead of picking one.
    AmbiguousAuthoritativePair,
    /// The caller's requested target doesn't match the cluster's authoritative
    /// target.
    TargetNotAuthoritative,
}

impl RestoreUpgradeDenial {
    pub(crate) fn ordinary_restore_disposition(self) -> OrdinaryRestoreDisposition {
        match self {
            Self::NotSuspendedRestore
            | Self::SourceBlocked
            | Self::SourceMemoryRetired
            | Self::SourceUnlisted => OrdinaryRestoreDisposition::NotOrdinarySuspendedRestore,
            Self::EncryptedSandbox
            | Self::UpgradeDisallowedByIntent
            | Self::FlagDisabled
            | Self::FlagUnavailable
            | Self::FlagUnreadable
            | Self::TargetNodeGateUnconfirmed
            | Self::PolicyUnavailable
            | Self::PolicyUnreadable
            | Self::UnattributedSource
            | Self::AlreadyOnTarget
            | Self::SourceNotDeprecated
            | Self::NoAllowedDefault
            | Self::MemoryEdgePreferred
            | Self::EdgeNotCertified
            | Self::NoAuthoritativePair
            | Self::AmbiguousAuthoritativePair
            | Self::TargetNotAuthoritative => OrdinaryRestoreDisposition::FallbackToOrdinaryRestore,
        }
    }
}

/// An admitted restore-time upgrade, carrying the exact pair and the policy
/// generation read in the same snapshot as `upgrade_on_restore_enabled`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct AdmittedRestoreUpgrade {
    pub(crate) pair: RestoreUpgradePair,
    pub(crate) admitted_generation: u64,
}

/// Result of evaluating restore-upgrade admission policy.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RestoreUpgradeAdmission {
    Admit(AdmittedRestoreUpgrade),
    Deny {
        reason: RestoreUpgradeDenial,
        ordinary_restore: OrdinaryRestoreDisposition,
    },
}

impl RestoreUpgradeAdmission {
    fn deny(reason: RestoreUpgradeDenial) -> Self {
        Self::Deny {
            reason,
            ordinary_restore: reason.ordinary_restore_disposition(),
        }
    }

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

    /// Whether ordinary restore remains available on the sandbox's recorded
    /// environment when this decision denied the upgrade.
    pub(crate) fn falls_back_to_ordinary_restore(&self) -> bool {
        matches!(
            self,
            Self::Deny {
                ordinary_restore: OrdinaryRestoreDisposition::FallbackToOrdinaryRestore,
                ..
            }
        )
    }

    /// Map the admission decision to the circuit breaker's [`RestoreKind`].
    ///
    /// Every denied or skipped path — encrypted sandboxes included — maps to
    /// [`RestoreKind::Ordinary`], so a failure on any non-upgraded restore
    /// never counts as an upgrade failure or triggers automatic disable.
    pub(crate) fn restore_kind(&self) -> RestoreKind {
        match *self {
            Self::Admit(admitted) => RestoreKind::Upgrade {
                admitted_generation: admitted.admitted_generation,
            },
            Self::Deny { .. } => RestoreKind::Ordinary,
        }
    }
}

/// Fast in-memory pre-check that runs before any policy or catalog DB read.
///
/// Returns `Ok(())` only for an unencrypted suspended restore whose intent
/// allows runtime upgrades and whose target node confirmed the gate is on.
/// Every rejected path pays zero extra DB queries.
pub(crate) fn precheck_restore_upgrade_eligibility(
    input: RestoreUpgradePrecheckInput,
) -> Result<(), RestoreUpgradeDenial> {
    if input.volume_encryption {
        return Err(RestoreUpgradeDenial::EncryptedSandbox);
    }
    if input.lifecycle != SandboxLifecycle::Suspended {
        return Err(RestoreUpgradeDenial::NotSuspendedRestore);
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
/// pair from cluster policy and the unretired environment catalog.
///
/// A pair is authoritative iff:
/// 1. `policy.default_environment` is `Some(target)`, its state is `Allowed`,
///    and `target` is present in the unretired catalog.
/// 2. `source != target`, `source`'s state is `Deprecated`, `source` isn't in
///    `memory_retired_environments`, and `source`'s unretired catalog row
///    certifies a cold-boot `upgrade_edges` entry to `target` without a
///    `memory_edges` entry to `target`.
/// 3. Exactly one such `source` exists for `target`. Zero yields
///    [`RestoreUpgradeDenial::NoAuthoritativePair`]; two or more yields
///    [`RestoreUpgradeDenial::AmbiguousAuthoritativePair`].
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

/// Evaluate the restore-upgrade admission policy purely from its inputs.
pub(crate) fn decide_restore_upgrade_admission(
    input: &RestoreUpgradeAdmissionInput<'_>,
) -> RestoreUpgradeAdmission {
    // Encrypted sandboxes always skip before admission (fail-closed until
    // encrypted attempt-disk support lands).
    if input.volume_encryption {
        return RestoreUpgradeAdmission::deny(RestoreUpgradeDenial::EncryptedSandbox);
    }
    if input.lifecycle != SandboxLifecycle::Suspended {
        return RestoreUpgradeAdmission::deny(RestoreUpgradeDenial::NotSuspendedRestore);
    }
    if !input.allows_runtime_upgrade {
        return RestoreUpgradeAdmission::deny(RestoreUpgradeDenial::UpgradeDisallowedByIntent);
    }

    // One-flag gate: off, unavailable, or unreadable denies only the upgrade,
    // keeping ordinary restore available unchanged.
    match input.flag {
        RestoreUpgradeFlagState::Enabled => {}
        RestoreUpgradeFlagState::Disabled => {
            return RestoreUpgradeAdmission::deny(RestoreUpgradeDenial::FlagDisabled);
        }
        RestoreUpgradeFlagState::Unavailable => {
            return RestoreUpgradeAdmission::deny(RestoreUpgradeDenial::FlagUnavailable);
        }
        RestoreUpgradeFlagState::Unreadable => {
            return RestoreUpgradeAdmission::deny(RestoreUpgradeDenial::FlagUnreadable);
        }
    }

    if input.node_gate != NodeRestoreUpgradeGate::Confirmed {
        return RestoreUpgradeAdmission::deny(RestoreUpgradeDenial::TargetNodeGateUnconfirmed);
    }

    let snapshot = match input.snapshot {
        PolicySnapshotState::Available(snapshot) => snapshot,
        PolicySnapshotState::Unavailable => {
            return RestoreUpgradeAdmission::deny(RestoreUpgradeDenial::PolicyUnavailable);
        }
        PolicySnapshotState::Unreadable => {
            return RestoreUpgradeAdmission::deny(RestoreUpgradeDenial::PolicyUnreadable);
        }
    };

    let Some(source) = input.sandbox_source else {
        return RestoreUpgradeAdmission::deny(RestoreUpgradeDenial::UnattributedSource);
    };

    let policy = &snapshot.policy_record.policy;
    if snapshot
        .policy_record
        .memory_retired_environments
        .contains(&source)
    {
        return RestoreUpgradeAdmission::deny(RestoreUpgradeDenial::SourceMemoryRetired);
    }
    match policy.environments.get(&source) {
        Some(RuntimeEnvironmentState::Deprecated) => {}
        Some(RuntimeEnvironmentState::Allowed) => {
            if policy.default_environment == Some(source) {
                return RestoreUpgradeAdmission::deny(RestoreUpgradeDenial::AlreadyOnTarget);
            }
            return RestoreUpgradeAdmission::deny(RestoreUpgradeDenial::SourceNotDeprecated);
        }
        Some(RuntimeEnvironmentState::Blocked) => {
            return RestoreUpgradeAdmission::deny(RestoreUpgradeDenial::SourceBlocked);
        }
        None => {
            return RestoreUpgradeAdmission::deny(RestoreUpgradeDenial::SourceUnlisted);
        }
    }

    let Some(target) = policy.default_environment else {
        return RestoreUpgradeAdmission::deny(RestoreUpgradeDenial::NoAllowedDefault);
    };
    if source == target {
        return RestoreUpgradeAdmission::deny(RestoreUpgradeDenial::AlreadyOnTarget);
    }
    if policy.environments.get(&target) != Some(&RuntimeEnvironmentState::Allowed) {
        return RestoreUpgradeAdmission::deny(RestoreUpgradeDenial::NoAllowedDefault);
    }

    let target_in_catalog = snapshot.catalog.iter().any(|row| row.reference == target);
    let source_catalog = snapshot.catalog.iter().find(|row| row.reference == source);
    let Some(source_row) = source_catalog.filter(|_| target_in_catalog) else {
        return RestoreUpgradeAdmission::deny(RestoreUpgradeDenial::EdgeNotCertified);
    };
    if source_row.memory_edges.contains(&target) {
        return RestoreUpgradeAdmission::deny(RestoreUpgradeDenial::MemoryEdgePreferred);
    }
    if !source_row.upgrade_edges.contains(&target) {
        return RestoreUpgradeAdmission::deny(RestoreUpgradeDenial::EdgeNotCertified);
    }

    let authoritative_pair =
        match authoritative_restore_upgrade_pair(snapshot.policy_record, snapshot.catalog) {
            Ok(pair) => pair,
            Err(denial) => return RestoreUpgradeAdmission::deny(denial),
        };

    if authoritative_pair != (RestoreUpgradePair { source, target }) {
        return RestoreUpgradeAdmission::deny(RestoreUpgradeDenial::NoAuthoritativePair);
    }
    if input
        .requested_target
        .is_some_and(|requested| requested != authoritative_pair.target)
    {
        return RestoreUpgradeAdmission::deny(RestoreUpgradeDenial::TargetNotAuthoritative);
    }

    RestoreUpgradeAdmission::Admit(AdmittedRestoreUpgrade {
        pair: authoritative_pair,
        admitted_generation: policy.generation,
    })
}

/// Cached `upgrade_on_restore_enabled` value tied to one exact policy
/// generation.
#[derive(Clone, Copy, Debug)]
struct CachedFlagEntry {
    generation: u64,
    enabled: bool,
    read_at: Instant,
}

/// Process-local cache of `upgrade_on_restore_enabled` keyed by
/// `runtime_environment_policy.generation`.
///
/// Every policy write (including enabling, pausing, and auto-disabling
/// `upgrade_on_restore_enabled`) bumps `generation`, so a newer `policy_record`
/// already read by the restore path busts this cache immediately. A bounded TTL
/// (`POLICY_CACHE_TTL` by default) also limits exposure to out-of-band DB
/// edits. `Unavailable` and `Unreadable` results are never cached so transient
/// failures recover on the next eligible restore.
#[derive(Debug)]
pub(crate) struct RestoreUpgradeFlagCache {
    ttl: Duration,
    invalidation_epoch: AtomicU64,
    cached: Mutex<(u64, Option<CachedFlagEntry>)>,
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
            cached: Mutex::new((0, None)),
        }
    }

    /// Return the cached flag state if it matches `generation` and is fresh.
    pub(crate) fn get_for_generation(&self, generation: u64) -> Option<RestoreUpgradeFlagState> {
        let epoch = self.invalidation_epoch.load(Ordering::Acquire);
        let guard = self.cached.lock().unwrap_or_else(|e| e.into_inner());
        if guard.0 != epoch {
            return None;
        }
        let entry = guard.1?;
        if entry.generation != generation || entry.read_at.elapsed() >= self.ttl {
            return None;
        }
        Some(RestoreUpgradeFlagState::from_bool(entry.enabled))
    }

    /// Record a successfully read flag value for `generation` if no
    /// invalidation raced with the read.
    pub(crate) fn record_for_generation(
        &self,
        epoch_before: u64,
        generation: u64,
        state: RestoreUpgradeFlagState,
    ) {
        let enabled = match state {
            RestoreUpgradeFlagState::Enabled => true,
            RestoreUpgradeFlagState::Disabled => false,
            RestoreUpgradeFlagState::Unavailable | RestoreUpgradeFlagState::Unreadable => return,
        };
        let mut guard = self.cached.lock().unwrap_or_else(|e| e.into_inner());
        if self.invalidation_epoch.load(Ordering::Acquire) != epoch_before {
            return;
        }
        if guard.0 == epoch_before
            && let Some(existing) = guard.1
            && existing.read_at.elapsed() < self.ttl
            && generation < existing.generation
        {
            return;
        }
        *guard = (
            epoch_before,
            Some(CachedFlagEntry {
                generation,
                enabled,
                read_at: Instant::now(),
            }),
        );
    }

    pub(crate) fn invalidation_epoch(&self) -> u64 {
        self.invalidation_epoch.load(Ordering::Acquire)
    }

    /// Synchronously clear any cached entry (call alongside
    /// `RuntimePolicyCache::invalidate`).
    pub(crate) fn invalidate(&self) {
        let epoch = self
            .invalidation_epoch
            .fetch_add(1, Ordering::AcqRel)
            .wrapping_add(1);
        if let Ok(mut guard) = self.cached.try_lock() {
            *guard = (epoch, None);
        }
    }
}

/// Read `upgrade_on_restore_enabled` inside an already-open transaction that
/// holds the policy row at `generation` (such as
/// `runtime_environment_policy_and_catalog_serialized`), using `cache` so
/// steady-state restores at the same generation add zero extra queries.
pub(crate) async fn read_restore_upgrade_flag_in_tx<'a>(
    cache: &RestoreUpgradeFlagCache,
    tx: impl Executor<'a>,
    generation: u64,
) -> RestoreUpgradeFlagState {
    if let Some(cached) = cache.get_for_generation(generation) {
        return cached;
    }
    let epoch_before = cache.invalidation_epoch();
    let state = RestoreUpgradeFlagState::from_config_result(
        pplx_space_runtime_environment_policy_store::get_config(tx).await,
    );
    cache.record_for_generation(epoch_before, generation, state);
    state
}

/// Standalone snapshot result pairing a policy generation with its flag state
/// from one `REPEATABLE READ` snapshot.
#[derive(Clone, Debug)]
pub(crate) struct FlagSnapshotRead {
    pub(crate) policy_record: Option<RuntimeEnvironmentPolicyRecord>,
    pub(crate) flag: RestoreUpgradeFlagState,
}

/// Read `policy_record` and `upgrade_on_restore_enabled` together in one
/// `REPEATABLE READ` snapshot so the admitted generation and flag state always
/// come from the same row version, failing closed on missing rows, DB errors,
/// or corrupt config JSON without returning a restore-blocking error.
pub(crate) async fn read_restore_upgrade_flag_snapshot(
    db: &Db,
    cache: &RestoreUpgradeFlagCache,
) -> FlagSnapshotRead {
    let epoch_before = cache.invalidation_epoch();
    let Ok(mut snapshot) = db.begin_snapshot().await else {
        return FlagSnapshotRead {
            policy_record: None,
            flag: RestoreUpgradeFlagState::Unavailable,
        };
    };
    let policy_record =
        match pplx_space_runtime_environment_policy_store::get_record(&mut snapshot).await {
            Ok(record) => record,
            Err(GetPolicyError::PolicyRowMissing | GetPolicyError::Database(_)) => {
                let _ = snapshot.commit().await;
                return FlagSnapshotRead {
                    policy_record: None,
                    flag: RestoreUpgradeFlagState::Unavailable,
                };
            }
            Err(_) => {
                let _ = snapshot.commit().await;
                return FlagSnapshotRead {
                    policy_record: None,
                    flag: RestoreUpgradeFlagState::Unreadable,
                };
            }
        };
    let generation = policy_record.policy.generation;
    let flag = if let Some(cached) = cache.get_for_generation(generation) {
        cached
    } else {
        let state = RestoreUpgradeFlagState::from_config_result(
            pplx_space_runtime_environment_policy_store::get_config(&mut snapshot).await,
        );
        cache.record_for_generation(epoch_before, generation, state);
        state
    };
    let _ = snapshot.commit().await;
    FlagSnapshotRead {
        policy_record: Some(policy_record),
        flag,
    }
}

#[cfg(test)]
mod tests;
