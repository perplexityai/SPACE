//! Per-client live cap: the most sandboxes (and optionally total declared
//! memory in MiB) with a live runtime one client key may hold at once.
//!
//! A cap check counts the client's live sandboxes from two places
//! (RFC "Per-client admission independent of the substrate", Decision 5):
//!
//! - the substrate, through [`AdmissionSignals::live_sandboxes_for_client`]
//!   (or [`AdmissionSignals::live_sandbox_usage_for_client`] when a memory cap
//!   is set): on Kubernetes, the sandbox and restore pods the reflector shows
//!   labeled with the client's id. Direct can't count and answers unknown, so
//!   the cap admits there.
//! - the *pending set*, a short-lived Redis record of recent admissions whose
//!   pods no reflector has seen yet ([`LivePendingSet`]). Without it, a client
//!   could be admitted many times over the cap inside one watch delay.
//!
//! An admitted activation holds a [`LiveReservation`] until its pod exists or
//! it ends. The substrate counts only the visible sandboxes the pending set
//! doesn't already hold, so nothing counts twice.
//!
//! # Keys and caps
//!
//! A cap applies to a *key*, never a raw id: a listed id is its own key, and
//! every other ECW id shares `unknown`. `native` has no cap. The key set is the
//! env allowlist (`SPACE_API_CLIENT_CONCURRENCY_KNOWN_CLIENTS`) plus the ids
//! the quotas flag names. Count caps come from the env defaults
//! `SPACE_API_CLIENT_LIVE_CAP_PER_CLIENT` (listed keys) and
//! `SPACE_API_CLIENT_LIVE_CAP_UNKNOWN`; optional declared-memory caps in MiB
//! come from `SPACE_API_CLIENT_LIVE_MEMORY_CAP_MIB_PER_CLIENT` and
//! `SPACE_API_CLIENT_LIVE_MEMORY_CAP_MIB_UNKNOWN`. Unset or zero means no cap.
//! The quotas flag's `live` and `live_memory_mib` maps override them per key,
//! but only where the matching env default is set: the flag tunes and assigns
//! caps the environment enabled. Listing an id in the flag moves it from
//! `unknown` to its own key under the per-client default, so it changes which
//! cap applies, never whether a kind of cap exists. A `0` entry is ignored.
//!
//! When a memory cap is active, an incoming create or live sandbox whose
//! declared memory is omitted is charged [`DEFAULT_LIVE_CAP_MEMORY_MIB`].
//!
//! When the flag stops resolving, its last valid value stands for
//! `KEY_SET_STALENESS`, then the env allowlist alone lists ids. The RFC's
//! degraded mode (`SPACE_API_CLIENT_QUOTAS_FLAG_REQUIRED`, counting each
//! unlisted id on its own while degraded) belongs with the shared key
//! resolver and isn't implemented here.
//!
//! # Guardrail, not accounting
//!
//! Every failure fails open with its own metric reason: no usable Redis, a
//! Redis error (or a check whose every pass found its read too old, which
//! reports the same `store_unavailable`), an unsupported substrate,
//! attribution switched off, or a cold reflector. A component with no cap
//! configured emits nothing.
//! A stale reflector doesn't fail open: the check counts the pending set
//! alone, so a frozen index can't refuse and a burst still can't pass the cap
//! within one pending window. A cap that never fires can be told apart from
//! one that can't see.

use std::collections::{BTreeSet, HashMap};
use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::Duration;

use crate::metrics::client_live_cap::{self, Check, Decision, Reason};
use pplx_space_accounts::ClientId;
use pplx_space_feature_flags::{
    Attributes, FeatureFlagClient, SPACE_API_CLIENT_CONCURRENCY_QUOTAS_FLAG,
};
use pplx_space_sandbox_admission_store::{
    CountedIds, LivePendingSet, Member, MemoryCapCheck, MemoryCapScope, PendingOwners, PendingRead,
    PendingTiming, ReserveVerdict,
};
use pplx_space_sandbox_model::SandboxId;

use crate::AdmissionSignals;
use pplx_space_substrate::{
    ActivationAttribution, KeyResolution, LiveSandboxCount, LiveSandboxCountUnknown,
    LiveSandboxUsage,
};

#[cfg(test)]
mod tests;

pub use pplx_space_substrate::client_live_cap::{LiveHandoff, LiveReservation};

const PER_CLIENT_ENV: &str = "SPACE_API_CLIENT_LIVE_CAP_PER_CLIENT";
const UNKNOWN_ENV: &str = "SPACE_API_CLIENT_LIVE_CAP_UNKNOWN";
const PER_CLIENT_MEMORY_MIB_ENV: &str = "SPACE_API_CLIENT_LIVE_MEMORY_CAP_MIB_PER_CLIENT";
const UNKNOWN_MEMORY_MIB_ENV: &str = "SPACE_API_CLIENT_LIVE_MEMORY_CAP_MIB_UNKNOWN";
const REDIS_URL_ENV: &str = "SPACE_REDIS_URL";

/// Fallback memory (MiB) charged by the memory-weighted live cap when an
/// incoming create omits memory or a live pod / pending entry lacks a declared
/// size. Matches the default base-snapshot and admission-reserve size.
pub const DEFAULT_LIVE_CAP_MEMORY_MIB: u64 = 1024;

/// How long a pending member counts after its last renewal. Once its pod
/// exists it only has to cover one watch delay.
const LIVE_PENDING_TTL: Duration = Duration::from_secs(30);
/// How long after its expiry a member is kept before pruning may delete it,
/// so pruning never removes a member between one check's read and its
/// reserve. A forget, or the last owner's release, still deletes a member
/// at once.
const LIVE_PENDING_GRACE: Duration = Duration::from_secs(60);
/// How long the last valid quotas-flag value stands in for a flag that
/// doesn't resolve, before the key set falls back to the env allowlist (RFC
/// Decision 2). A short provider outage changes no client's key.
const KEY_SET_STALENESS: Duration = Duration::from_secs(10 * 60);
/// Passes of read, count and reserve before a refusal that keeps finding new
/// members stands.
const MAX_CHECK_PASSES: usize = 3;
/// The earliest second a refused client's retry could succeed: a cap lifts
/// when the client releases a sandbox, which this can't predict, so retries
/// spread over the cluster limiter's jitter window above this floor.
const RETRY_AFTER_EARLIEST: Duration = Duration::from_secs(5);

/// The live cap's configuration. The default caps nothing.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ClientLiveCapConfig {
    /// The count cap for a listed key without a flag override. `None`: listed
    /// keys aren't count-capped, and the flag can't count-cap them either.
    pub per_client: Option<NonZeroU64>,
    /// The count cap of the shared `unknown` key. `None`: not count-capped.
    pub unknown: Option<NonZeroU64>,
    /// The declared-memory cap (MiB) for a listed key without a flag override.
    /// `None`: listed keys aren't memory-capped, and the flag can't memory-cap
    /// them either.
    pub per_client_memory_mib: Option<NonZeroU64>,
    /// The declared-memory cap (MiB) of the shared `unknown` key. `None`: not
    /// memory-capped.
    pub unknown_memory_mib: Option<NonZeroU64>,
    /// The env allowlist, part of the key set.
    pub known_clients: BTreeSet<String>,
    /// Whether the concurrency limiter's mode isn't `off`, so the ids its
    /// `overrides` map names join the key set.
    pub concurrency_overrides_active: bool,
    pub redis_url: Option<String>,
}

impl ClientLiveCapConfig {
    pub fn from_env() -> Self {
        let concurrency = crate::client_concurrency::ClientConcurrencyConfig::from_env();
        Self {
            per_client: parse_cap_env(PER_CLIENT_ENV),
            unknown: parse_cap_env(UNKNOWN_ENV),
            per_client_memory_mib: parse_cap_env(PER_CLIENT_MEMORY_MIB_ENV),
            unknown_memory_mib: parse_cap_env(UNKNOWN_MEMORY_MIB_ENV),
            known_clients: concurrency.known_clients,
            concurrency_overrides_active: concurrency.mode != crate::client_concurrency::Mode::Off,
            redis_url: std::env::var(REDIS_URL_ENV)
                .ok()
                .map(|url| url.trim().to_string())
                .filter(|url| !url.is_empty()),
        }
    }

    fn any_cap(&self) -> bool {
        self.per_client.is_some()
            || self.unknown.is_some()
            || self.per_client_memory_mib.is_some()
            || self.unknown_memory_mib.is_some()
    }
}

fn parse_cap_env(name: &str) -> Option<NonZeroU64> {
    let raw = std::env::var(name).ok()?;
    parse_cap(name, &raw)
}

fn parse_cap(name: &str, raw: &str) -> Option<NonZeroU64> {
    match raw.trim().parse::<u64>() {
        Ok(value) => NonZeroU64::new(value),
        Err(error) => {
            tracing::warn!(var = name, %error, "invalid live cap; leaving it unset");
            None
        }
    }
}

/// The quotas flag's fields the live cap reads. Each decodes on its own, so a
/// malformed one drops only itself, and each accepts an object delivered as
/// text (flagd stringifies nested objects).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct QuotasFlag {
    /// Per-key live count caps, `unknown` included.
    live: HashMap<String, u64>,
    /// Per-key live declared-memory caps in MiB, `unknown` included.
    live_memory_mib: HashMap<String, u64>,
    /// The ids the concurrency limiter's `overrides` map names, as the
    /// limiter itself decodes them.
    override_ids: BTreeSet<String>,
}

fn parse_cap_map(value: &serde_json::Value, field: &str) -> HashMap<String, u64> {
    // Decoded entry by entry, so one malformed entry drops only itself rather
    // than every override.
    decode_field::<HashMap<String, serde_json::Value>>(value, field)
        .unwrap_or_default()
        .into_iter()
        .filter_map(|(id, cap)| match cap.as_u64() {
            // A flag tunes a cap and never lifts one: lifting a cap is the
            // environment's call.
            Some(0) => {
                tracing::warn!(
                    client = %id,
                    field,
                    "ignoring a zero live cap in the client quotas flag"
                );
                None
            }
            Some(cap) => Some((id, cap)),
            None => {
                tracing::warn!(
                    client = %id,
                    field,
                    value = %cap,
                    "ignoring an invalid live cap in the client quotas flag"
                );
                None
            }
        })
        .collect()
}

impl QuotasFlag {
    fn parse(value: &serde_json::Value) -> Self {
        Self {
            live: parse_cap_map(value, "live"),
            live_memory_mib: parse_cap_map(value, "live_memory_mib"),
            override_ids: crate::client_concurrency::override_ids(value).unwrap_or_default(),
        }
    }
}

fn decode_field<T: serde::de::DeserializeOwned>(
    value: &serde_json::Value,
    field: &str,
) -> Option<T> {
    let raw = value.get(field)?;
    let decoded = match raw {
        serde_json::Value::String(text) => serde_json::from_str(text),
        other => serde_json::from_value(other.clone()),
    };
    match decoded {
        Ok(decoded) => Some(decoded),
        Err(error) => {
            tracing::warn!(
                %error,
                field,
                flag = SPACE_API_CLIENT_CONCURRENCY_QUOTAS_FLAG.key(),
                "invalid client quotas flag field; ignoring it"
            );
            None
        }
    }
}

/// One cap dimension (either count or declared memory), resolved from one
/// key-set snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
struct DimensionCheck {
    /// The resolved key, for metrics and refusal messages.
    key: String,
    ids: CountedIds,
    cap: NonZeroU64,
}

/// One cap check, resolved independently per dimension so a memory assignment
/// never changes which count bucket applies and vice versa.
#[derive(Debug, Clone, PartialEq, Eq)]
struct CapCheck {
    count: Option<DimensionCheck>,
    memory: Option<DimensionCheck>,
}

struct ReadCounts {
    primary_read: PendingRead,
    visible_count: u64,
    visible_mib: u64,
    memory_read: Option<PendingRead>,
    degraded: Option<Reason>,
}

impl CapCheck {
    fn metric_key(&self) -> &str {
        self.count
            .as_ref()
            .or(self.memory.as_ref())
            .map(|dim| dim.key.as_str())
            .expect("CapCheck always has at least one dimension")
    }
}

fn resolve_dimension(
    known_clients: &BTreeSet<String>,
    per_client: Option<NonZeroU64>,
    unknown: Option<NonZeroU64>,
    overrides: &HashMap<String, u64>,
    override_ids: &BTreeSet<String>,
    concurrency_overrides_active: bool,
    id: &ClientId,
) -> Option<DimensionCheck> {
    let mut key_set: BTreeSet<ClientId> = known_clients
        .iter()
        .map(String::as_str)
        // An id the flag names, in this dimension's overrides or in
        // concurrency `overrides`, is listed only while this dimension's
        // per-client cap is enabled: an id listed with no per-client cap would
        // leave `unknown`'s cap for no cap, so a flag push would turn its cap
        // off.
        .chain(
            overrides
                .keys()
                .map(String::as_str)
                .filter(|_| per_client.is_some()),
        )
        .chain(
            override_ids
                .iter()
                .map(String::as_str)
                .filter(|_| concurrency_overrides_active && per_client.is_some()),
        )
        .filter(|candidate| {
            !ClientId::RESERVED
                .iter()
                .any(|reserved| reserved.eq_ignore_ascii_case(candidate))
        })
        .filter_map(|candidate| ClientId::parse(candidate).ok())
        .collect();
    // A flag tunes only a cap the environment turned on. Zero overrides were
    // dropped at parse, so an override never lifts a cap.
    let flag_cap = |key: &str, env: Option<NonZeroU64>| match overrides.get(key) {
        Some(&value) => env.and(NonZeroU64::new(value)),
        None => env,
    };
    if key_set.contains(id) {
        let cap = flag_cap(id.as_str(), per_client)?;
        return Some(DimensionCheck {
            key: id.as_str().to_string(),
            ids: CountedIds::Exactly(vec![id.clone()]),
            cap,
        });
    }
    let cap = flag_cap(ClientId::UNKNOWN, unknown)?;
    key_set.remove(&ClientId::unknown());
    Some(DimensionCheck {
        key: ClientId::UNKNOWN.to_string(),
        ids: CountedIds::AllExcept(key_set.into_iter().collect()),
        cap,
    })
}

/// Turn `id` into the check its key needs, or `None` when neither count nor
/// memory caps apply. `flag` is the quotas flag's value, if it resolved.
fn resolve(
    config: &ClientLiveCapConfig,
    flag: Option<&QuotasFlag>,
    id: &ClientId,
) -> Option<CapCheck> {
    if *id == ClientId::native() {
        return None;
    }
    let empty = QuotasFlag::default();
    let flag = flag.unwrap_or(&empty);
    let count = resolve_dimension(
        &config.known_clients,
        config.per_client,
        config.unknown,
        &flag.live,
        &flag.override_ids,
        config.concurrency_overrides_active,
        id,
    );
    let memory = resolve_dimension(
        &config.known_clients,
        config.per_client_memory_mib,
        config.unknown_memory_mib,
        &flag.live_memory_mib,
        &flag.override_ids,
        config.concurrency_overrides_active,
        id,
    );
    if count.is_none() && memory.is_none() {
        return None;
    }
    Some(CapCheck { count, memory })
}

/// A teardown's snapshot of the pending entries it may forget.
#[must_use = "forget the snapshot once the teardown confirms"]
pub struct LiveTeardown {
    sandbox: SandboxId,
    /// `None` when there was no set to read, or it couldn't be read.
    owners: Option<PendingOwners>,
}

/// A client at its live cap.
#[derive(Debug, Clone, thiserror::Error)]
#[error("{message}")]
pub struct LiveCapRefusal {
    pub message: String,
    pub retry_after: Duration,
}

impl LiveCapRefusal {
    fn count(key: &str, cap: NonZeroU64) -> Self {
        Self {
            message: format!(
                "Client live sandbox cap reached: client key {key:?} is at its cap of {cap} \
                 sandboxes with a live runtime. Free one by suspending or deleting it (on \
                 the ECW API, pausing or killing it), then retry."
            ),
            retry_after: crate::cluster_admission::jittered_retry_after(RETRY_AFTER_EARLIEST),
        }
    }

    fn memory(key: &str, cap_mib: NonZeroU64) -> Self {
        Self {
            message: format!(
                "Client live sandbox memory cap reached: client key {key:?} would exceed its \
                 cap of {cap_mib} MiB across sandboxes with a live runtime. Free one by \
                 suspending or deleting it (on the ECW API, pausing or killing it), then retry."
            ),
            retry_after: crate::cluster_admission::jittered_retry_after(RETRY_AFTER_EARLIEST),
        }
    }

    fn for_check(check: &CapCheck) -> Self {
        if let Some(count) = &check.count {
            Self::count(&count.key, count.cap)
        } else if let Some(memory) = &check.memory {
            Self::memory(&memory.key, memory.cap)
        } else {
            unreachable!("CapCheck always has at least one dimension")
        }
    }
}

#[derive(Clone)]
pub struct ClientLiveCap {
    inner: Arc<Inner>,
}

struct Inner {
    substrate: Box<dyn AdmissionSignals>,
    store: Option<LivePendingSet>,
    config: ClientLiveCapConfig,
    feature_flags: FeatureFlagClient,
    /// What the quotas flag is evaluated with besides its constant subject:
    /// this process's cluster id (see [`crate::limiter_flags`]).
    flag_attributes: Attributes,
    timing: PendingTiming,
    last_flag: FlagRetention,
}

/// The last valid quotas-flag value, its parse, and when it resolved.
#[derive(Default)]
struct FlagRetention {
    last: std::sync::Mutex<Option<RetainedFlag>>,
}

struct RetainedFlag {
    at: std::time::Instant,
    raw: serde_json::Value,
    parsed: QuotasFlag,
}

impl FlagRetention {
    /// The flag to resolve keys with at `now`: `fresh` when it resolved,
    /// otherwise the last valid value while it's younger than
    /// [`KEY_SET_STALENESS`], otherwise none (the env allowlist alone).
    /// A value is parsed only when it differs from the retained one, so its
    /// warnings log once per flag change rather than on every check.
    fn get(&self, fresh: Option<serde_json::Value>, now: std::time::Instant) -> Option<QuotasFlag> {
        let mut last = self
            .last
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match fresh {
            Some(raw) => {
                match last.as_mut() {
                    Some(retained) if retained.raw == raw => retained.at = now,
                    _ => {
                        let parsed = QuotasFlag::parse(&raw);
                        *last = Some(RetainedFlag {
                            at: now,
                            raw,
                            parsed,
                        });
                    }
                }
                last.as_ref().map(|retained| retained.parsed.clone())
            }
            None => last
                .as_ref()
                .filter(|retained| now.saturating_duration_since(retained.at) <= KEY_SET_STALENESS)
                .map(|retained| retained.parsed.clone()),
        }
    }
}

fn emit(check: Check, decision: Decision, reason: Reason, key: &str) {
    client_live_cap::decision(check, decision, reason, key);
}

fn unknown_reason(reason: LiveSandboxCountUnknown) -> Reason {
    match reason {
        LiveSandboxCountUnknown::Unsupported => Reason::Unsupported,
        LiveSandboxCountUnknown::PodCacheCold => Reason::PodCacheCold,
        LiveSandboxCountUnknown::PodCacheStale => Reason::PodCacheStale,
    }
}

impl ClientLiveCap {
    pub fn new(substrate: impl AdmissionSignals, feature_flags: FeatureFlagClient) -> Self {
        Self::with_config(substrate, ClientLiveCapConfig::from_env(), feature_flags)
    }

    pub fn with_config(
        substrate: impl AdmissionSignals,
        config: ClientLiveCapConfig,
        feature_flags: FeatureFlagClient,
    ) -> Self {
        let store = match config.redis_url.as_deref() {
            Some(url) if config.any_cap() => match LivePendingSet::from_url(url) {
                Ok(store) => Some(store),
                Err(error) => {
                    tracing::error!(%error, "failed to build the live cap's Redis pool; failing open");
                    None
                }
            },
            _ => None,
        };
        Self {
            inner: Arc::new(Inner {
                substrate: Box::new(substrate),
                store,
                config,
                feature_flags,
                flag_attributes: crate::limiter_flags::process_attributes(),
                timing: PendingTiming {
                    ttl: LIVE_PENDING_TTL,
                    grace: LIVE_PENDING_GRACE,
                },
                last_flag: FlagRetention::default(),
            }),
        }
    }

    /// A cap of `per_client` on the listed `client`, over its own pending-set
    /// prefix in the Redis at `redis_url`, whose members lapse after `ttl`:
    /// for other modules' tests that need a real cap.
    #[cfg(any(test, feature = "test-support"))]
    pub fn for_tests(
        substrate: impl AdmissionSignals,
        redis_url: &str,
        client: &str,
        per_client: NonZeroU64,
        ttl: Duration,
    ) -> Self {
        Self::with_config(
            substrate,
            ClientLiveCapConfig {
                per_client: Some(per_client),
                unknown: None,
                per_client_memory_mib: None,
                unknown_memory_mib: None,
                known_clients: BTreeSet::from([client.to_string()]),
                concurrency_overrides_active: false,
                redis_url: Some(redis_url.to_string()),
            },
            FeatureFlagClient::disabled(),
        )
        .isolated(
            &uuid::Uuid::now_v7().simple().to_string(),
            PendingTiming {
                ttl,
                grace: Duration::from_secs(60),
            },
        )
    }

    /// This cap with its flag evaluated as if this process ran in
    /// `cluster_id`.
    #[cfg(test)]
    fn with_flag_cluster_id(
        mut self,
        cluster_id: Option<&pplx_space_cluster_id::ClusterId>,
    ) -> Self {
        Arc::get_mut(&mut self.inner)
            .expect("flag cluster id set before the cap is shared")
            .flag_attributes = crate::limiter_flags::attributes(cluster_id);
        self
    }

    /// This cap with its pending set under its own prefix, and `timing`.
    #[cfg(any(test, feature = "test-support"))]
    pub fn isolated(mut self, name: &str, timing: PendingTiming) -> Self {
        let inner = Arc::get_mut(&mut self.inner).expect("isolated before the cap is shared");
        inner.store = inner.store.take().map(|store| store.isolated(name));
        inner.timing = timing;
        self
    }

    /// Whether any live cap (count or memory) is set. With none, every check
    /// admits without a metric, and callers can skip the work that only feeds
    /// one.
    pub fn is_configured(&self) -> bool {
        self.inner.config.any_cap()
    }

    /// Whether any live memory cap is configured.
    pub fn has_memory_cap(&self) -> bool {
        self.inner.config.per_client_memory_mib.is_some()
            || self.inner.config.unknown_memory_mib.is_some()
    }

    pub fn has_memory_cap_for(&self, client: &ClientId) -> bool {
        self.has_memory_cap()
            && self
                .check_for(client)
                .is_some_and(|check| check.memory.is_some())
    }

    /// Whether a live memory cap applies to `attribution` (or could apply when
    /// the client key is still unresolved).
    pub fn has_memory_cap_for_attribution(&self, attribution: &ActivationAttribution) -> bool {
        match attribution.key() {
            KeyResolution::Resolved(Some(client)) => self.has_memory_cap_for(client),
            KeyResolution::Resolved(None) => false,
            KeyResolution::Unresolved => self.has_memory_cap(),
        }
    }

    fn check_for(&self, client: &ClientId) -> Option<CapCheck> {
        let config = &self.inner.config;
        if !config.any_cap() {
            return None;
        }
        let flag = self
            .inner
            .feature_flags
            .json_override_with_attributes(
                config.any_cap(),
                SPACE_API_CLIENT_CONCURRENCY_QUOTAS_FLAG,
                crate::limiter_flags::SUBJECT,
                self.inner.flag_attributes.clone(),
            )
            .resolved();
        let flag = self.inner.last_flag.get(flag, std::time::Instant::now());
        resolve(config, flag.as_ref(), client)
    }

    /// Whether the substrate can count this check: it labels pods with their
    /// activating client, and answers a per-client count at all. Without
    /// either there's nothing to count but the pending set's last half
    /// minute, which would cap a rate rather than live sandboxes, so the
    /// check admits before any Redis round trip. The probe counts no ids, so
    /// on Kubernetes it's an O(1) cache read that only tells whether the
    /// substrate can count at all.
    fn counts_clients(&self, check: Check, cap: &CapCheck) -> bool {
        let substrate = &self.inner.substrate;
        let reason = if !substrate.activation_client_attribution().is_enabled() {
            Reason::AttributionDisabled
        } else if matches!(
            substrate.live_sandboxes_for_client(
                &CountedIds::Exactly(Vec::new()),
                None,
                &std::collections::HashSet::new()
            ),
            LiveSandboxCount::Unknown(LiveSandboxCountUnknown::Unsupported)
        ) {
            Reason::Unsupported
        } else {
            return true;
        };
        emit(check, Decision::Admitted, reason, cap.metric_key());
        false
    }

    /// Reserve a live slot for `client` activating `sandbox`, before any token
    /// is spent. `Ok(None)` admits without a reservation: no cap applies, or
    /// the check failed open. `Ok(Some(_))` admits; hold the reservation until
    /// the activation ends.
    pub async fn reserve(
        &self,
        client: &ClientId,
        sandbox: SandboxId,
    ) -> Result<Option<LiveReservation>, LiveCapRefusal> {
        self.reserve_with_memory(client, sandbox, None).await
    }

    /// Same as [`Self::reserve`], charging `incoming_memory_mib` (or
    /// [`DEFAULT_LIVE_CAP_MEMORY_MIB`] when `None` or `0`) against the client's
    /// optional live memory cap.
    pub async fn reserve_with_memory(
        &self,
        client: &ClientId,
        sandbox: SandboxId,
        incoming_memory_mib: Option<u64>,
    ) -> Result<Option<LiveReservation>, LiveCapRefusal> {
        let Some(check) = self.check_for(client) else {
            return Ok(None);
        };
        if !self.counts_clients(Check::Reserve, &check) {
            return Ok(None);
        }
        let Some(store) = self.inner.store.as_ref() else {
            emit(
                Check::Reserve,
                Decision::Admitted,
                Reason::Misconfigured,
                check.metric_key(),
            );
            return Ok(None);
        };
        let incoming_mib = incoming_memory_mib
            .filter(|&mib| mib > 0)
            .unwrap_or(DEFAULT_LIVE_CAP_MEMORY_MIB);
        let owner = uuid::Uuid::now_v7().simple().to_string();
        let member = Member {
            client,
            sandbox,
            owner: &owner,
        };
        let primary_ids = check
            .count
            .as_ref()
            .or(check.memory.as_ref())
            .map(|dim| &dim.ids)
            .expect("CapCheck always has at least one dimension");
        let mut contended = false;
        for _ in 0..MAX_CHECK_PASSES {
            let counts = match self.read_and_count(store, &check, sandbox).await {
                Ok(counted) => counted,
                Err(reason) => {
                    emit(
                        Check::Reserve,
                        Decision::Admitted,
                        reason,
                        check.metric_key(),
                    );
                    return Ok(None);
                }
            };
            let memory_check = check.memory.as_ref().map(|mem| MemoryCapCheck {
                cap_mib: mem.cap.get(),
                visible_mib: counts.visible_mib,
                incoming_mib,
                fallback_mib: DEFAULT_LIVE_CAP_MEMORY_MIB,
                scope: counts.memory_read.as_ref().map(|read| MemoryCapScope {
                    ids: &mem.ids,
                    read,
                }),
            });
            let verdict = store
                .reserve_with_memory(
                    primary_ids,
                    &counts.primary_read,
                    &member,
                    check.count.as_ref().map(|dim| dim.cap.get()),
                    counts.visible_count,
                    memory_check,
                    self.inner.timing,
                )
                .await;
            match verdict {
                Ok(verdict @ (ReserveVerdict::Admitted | ReserveVerdict::Renewed)) => {
                    let reason = match (verdict, counts.degraded) {
                        (ReserveVerdict::Renewed, _) => Reason::AlreadyPending,
                        (_, Some(degraded)) => degraded,
                        _ => Reason::UnderCap,
                    };
                    emit(
                        Check::Reserve,
                        Decision::Admitted,
                        reason,
                        check.metric_key(),
                    );
                    return Ok(Some(LiveReservation::hold(
                        store.clone(),
                        client.clone(),
                        sandbox,
                        owner,
                        self.inner.timing,
                    )));
                }
                Ok(ReserveVerdict::Refused) => {
                    let count = check
                        .count
                        .as_ref()
                        .expect("Refused only returned when a count cap is set");
                    emit(
                        Check::Reserve,
                        Decision::Rejected,
                        Reason::AtCap,
                        &count.key,
                    );
                    return Err(LiveCapRefusal::count(&count.key, count.cap));
                }
                Ok(ReserveVerdict::RefusedMemory) => {
                    let memory = check
                        .memory
                        .as_ref()
                        .expect("RefusedMemory only returned when a memory cap is set");
                    emit(
                        Check::Reserve,
                        Decision::Rejected,
                        Reason::AtMemoryCap,
                        &memory.key,
                    );
                    return Err(LiveCapRefusal::memory(&memory.key, memory.cap));
                }
                Ok(ReserveVerdict::Retry) => {
                    contended = true;
                    continue;
                }
                // The read and the script ran too far apart to agree: redo
                // the check. Its own timing, not the client's count.
                Ok(ReserveVerdict::Stale) => continue,
                Err(error) => {
                    tracing::warn!(%error, "live cap pending set unavailable; admitting (fail open)");
                    emit(
                        Check::Reserve,
                        Decision::Admitted,
                        Reason::StoreUnavailable,
                        check.metric_key(),
                    );
                    return Ok(None);
                }
            }
        }
        if !contended {
            // Every pass went stale: an internal timing failure, so fail
            // open like the other store failures.
            tracing::warn!("live cap checks kept going stale; admitting (fail open)");
            emit(
                Check::Reserve,
                Decision::Admitted,
                Reason::StoreUnavailable,
                check.metric_key(),
            );
            return Ok(None);
        }
        emit(
            Check::Reserve,
            Decision::Rejected,
            Reason::Contended,
            check.metric_key(),
        );
        Err(LiveCapRefusal::for_check(&check))
    }

    /// A read-only check of the same count, for a path that's about to spend
    /// a deferred charge before it knows whether it creates a pod: refuse
    /// before anything is spent when `client` is already at its cap.
    pub async fn precheck(
        &self,
        client: &ClientId,
        sandbox: SandboxId,
    ) -> Result<(), LiveCapRefusal> {
        self.precheck_with_memory(client, sandbox, None).await
    }

    /// Same as [`Self::precheck`], also checking `incoming_memory_mib` (or
    /// [`DEFAULT_LIVE_CAP_MEMORY_MIB`] when `None` or `0`) against the client's
    /// optional live memory cap.
    pub async fn precheck_with_memory(
        &self,
        client: &ClientId,
        sandbox: SandboxId,
        incoming_memory_mib: Option<u64>,
    ) -> Result<(), LiveCapRefusal> {
        let Some(check) = self.check_for(client) else {
            return Ok(());
        };
        if !self.counts_clients(Check::Precheck, &check) {
            return Ok(());
        }
        let Some(store) = self.inner.store.as_ref() else {
            emit(
                Check::Precheck,
                Decision::Admitted,
                Reason::Misconfigured,
                check.metric_key(),
            );
            return Ok(());
        };
        let incoming_mib = incoming_memory_mib
            .filter(|&mib| mib > 0)
            .unwrap_or(DEFAULT_LIVE_CAP_MEMORY_MIB);
        match self.read_and_count(store, &check, sandbox).await {
            Ok(counts) => {
                if let Some(count) = &check.count {
                    let pending_count = counts
                        .primary_read
                        .members()
                        .iter()
                        .filter(|member| **member != sandbox)
                        .count();
                    let total = counts.visible_count.saturating_add(pending_count as u64);
                    if total >= count.cap.get() {
                        emit(
                            Check::Precheck,
                            Decision::Rejected,
                            Reason::AtCap,
                            &count.key,
                        );
                        return Err(LiveCapRefusal::count(&count.key, count.cap));
                    }
                }
                if let Some(memory) = &check.memory {
                    let mem_read = counts.memory_read.as_ref().unwrap_or(&counts.primary_read);
                    let pending_mib: u64 = mem_read
                        .members()
                        .iter()
                        .filter(|member| **member != sandbox)
                        .map(|member| {
                            mem_read
                                .memory_mib(member)
                                .unwrap_or(DEFAULT_LIVE_CAP_MEMORY_MIB)
                        })
                        .fold(0u64, u64::saturating_add);
                    let total_mib = counts
                        .visible_mib
                        .saturating_add(pending_mib)
                        .saturating_add(incoming_mib);
                    if total_mib > memory.cap.get() {
                        emit(
                            Check::Precheck,
                            Decision::Rejected,
                            Reason::AtMemoryCap,
                            &memory.key,
                        );
                        return Err(LiveCapRefusal::memory(&memory.key, memory.cap));
                    }
                }
                emit(
                    Check::Precheck,
                    Decision::Admitted,
                    counts.degraded.unwrap_or(Reason::UnderCap),
                    check.metric_key(),
                );
                Ok(())
            }
            Err(reason) => {
                emit(
                    Check::Precheck,
                    Decision::Admitted,
                    reason,
                    check.metric_key(),
                );
                Ok(())
            }
        }
    }

    /// Read the pending members and count the visible sandboxes (and declared
    /// memory when a memory cap is active) not among them. `Err` carries the
    /// fail-open reason.
    ///
    /// A stale pod cache counts no visible sandboxes, and `degraded` says so:
    /// the check then bounds admissions by the pending set alone. A frozen
    /// index must not refuse, since it may still hold sandboxes the client has
    /// deleted, and the pending set still keeps the admissions of one pending
    /// window within the cap.
    async fn read_count_only(
        &self,
        store: &LivePendingSet,
        ids: &CountedIds,
        sandbox: SandboxId,
    ) -> Result<(PendingRead, u64, Option<Reason>), Reason> {
        let read = store.read(ids).await.map_err(|error| {
            tracing::warn!(%error, "live cap pending set unavailable; admitting (fail open)");
            Reason::StoreUnavailable
        })?;
        let (visible, degraded) =
            match self
                .inner
                .substrate
                .live_sandboxes_for_client(ids, Some(sandbox), read.members())
            {
                LiveSandboxCount::Known(visible) => (visible, None),
                LiveSandboxCount::Unknown(LiveSandboxCountUnknown::PodCacheStale) => {
                    (0, Some(Reason::PodCacheStale))
                }
                LiveSandboxCount::Unknown(reason) => return Err(unknown_reason(reason)),
            };
        Ok((read, visible, degraded))
    }

    async fn read_with_memory_usage(
        &self,
        store: &LivePendingSet,
        ids: &CountedIds,
        sandbox: SandboxId,
    ) -> Result<(PendingRead, u64, u64, Option<Reason>), Reason> {
        let read = store.read_with_memory(ids).await.map_err(|error| {
            tracing::warn!(%error, "live cap pending set unavailable; admitting (fail open)");
            Reason::StoreUnavailable
        })?;
        let (visible, visible_mib, degraded) =
            match self.inner.substrate.live_sandbox_usage_for_client(
                ids,
                Some(sandbox),
                read.members(),
                DEFAULT_LIVE_CAP_MEMORY_MIB,
            ) {
                LiveSandboxUsage::Known { count, memory_mib } => (count, memory_mib, None),
                LiveSandboxUsage::Unknown(LiveSandboxCountUnknown::PodCacheStale) => {
                    (0, 0, Some(Reason::PodCacheStale))
                }
                LiveSandboxUsage::Unknown(reason) => return Err(unknown_reason(reason)),
            };
        Ok((read, visible, visible_mib, degraded))
    }

    async fn read_and_count(
        &self,
        store: &LivePendingSet,
        check: &CapCheck,
        sandbox: SandboxId,
    ) -> Result<ReadCounts, Reason> {
        match (&check.count, &check.memory) {
            (Some(count), None) => {
                let (primary_read, visible_count, degraded) =
                    self.read_count_only(store, &count.ids, sandbox).await?;
                Ok(ReadCounts {
                    primary_read,
                    visible_count,
                    visible_mib: 0,
                    memory_read: None,
                    degraded,
                })
            }
            (None, Some(memory)) => {
                let (primary_read, visible_count, visible_mib, degraded) = self
                    .read_with_memory_usage(store, &memory.ids, sandbox)
                    .await?;
                Ok(ReadCounts {
                    primary_read,
                    visible_count,
                    visible_mib,
                    memory_read: None,
                    degraded,
                })
            }
            (Some(count), Some(memory)) if count.ids == memory.ids => {
                let (primary_read, visible_count, visible_mib, degraded) = self
                    .read_with_memory_usage(store, &count.ids, sandbox)
                    .await?;
                Ok(ReadCounts {
                    primary_read,
                    visible_count,
                    visible_mib,
                    memory_read: None,
                    degraded,
                })
            }
            (Some(count), Some(memory)) => {
                let (primary_read, visible_count, count_degraded) =
                    self.read_count_only(store, &count.ids, sandbox).await?;
                let (mem_read, _mem_count, visible_mib, mem_degraded) = self
                    .read_with_memory_usage(store, &memory.ids, sandbox)
                    .await?;
                Ok(ReadCounts {
                    primary_read,
                    visible_count,
                    visible_mib,
                    memory_read: Some(mem_read),
                    degraded: count_degraded.or(mem_degraded),
                })
            }
            (None, None) => unreachable!("CapCheck always has at least one dimension"),
        }
    }

    /// The pending entries a teardown of `sandbox` may forget: those that
    /// exist before its substrate call. Take it first, then
    /// [`Self::forget`] it once the teardown confirms, so a reservation made
    /// in between (a wake that reserved once a suspend committed) keeps
    /// counting. An unreadable set snapshots nothing, and the entries lapse.
    pub async fn teardown_snapshot(&self, sandbox: SandboxId) -> LiveTeardown {
        let owners = match self.inner.store.as_ref() {
            Some(store) => match store.owners(sandbox).await {
                Ok(owners) => Some(owners),
                Err(error) => {
                    tracing::warn!(%error, %sandbox, "failed to read a sandbox's live-cap pending entries");
                    None
                }
            },
            None => None,
        };
        LiveTeardown { sandbox, owners }
    }

    /// Stop counting the entries `teardown` snapshotted.
    pub async fn forget(&self, teardown: LiveTeardown) {
        let (Some(store), Some(owners)) = (self.inner.store.as_ref(), teardown.owners) else {
            return;
        };
        if let Err(error) = store.forget(owners).await {
            tracing::warn!(%error, sandbox = %teardown.sandbox, "failed to forget a sandbox's live-cap pending entries");
        }
    }
}
