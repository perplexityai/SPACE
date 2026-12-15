//! Shared rollback records, deadline budgeting, target-lock preamble, and
//! template-release queries for `space-admin-cli runtime upgrade` subcommands.

use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    path::Path,
    time::Duration,
};

use pplx_space_execution_catalog::catalog::initial_environment_reference;
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_template_model::TemplateName;
use serde::{Deserialize, Serialize};
use tokio::time::Instant;
use uuid::Uuid;

pub(super) use super::records::{FencedPoolShape, SavedWarmPoolConfig};
use super::{
    Counts, UpgradePolicy, UpgradePopulation, UpgradeState, UpgradeStateStore, decode, opt_env,
    state::{ClusterIdentity, StateFileLock},
};
use crate::admin_client::{ADMIN_API_PREFIX, AdminClient, CliError, WarmPoolConfigResponse};

/// Atomic pre-campaign cluster inventory captured once before starting template campaigns.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PreCampaignBaseline {
    pub(crate) exclusively_on_sources: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) non_target_releases: Option<u64>,
    pub(crate) release_ids: Vec<Uuid>,
    pub(crate) pool_ids: Vec<Uuid>,
    pub(crate) build_keys: Vec<String>,
}

/// Persisted campaign baselines and discovered target twin release IDs for
/// idempotent re-runs and warm-pool retirement verification.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CampaignRollbackState {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) source_environments: Vec<EnvironmentReference>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) baseline: Option<PreCampaignBaseline>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) twin_release_ids: Vec<Uuid>,
}

impl CampaignRollbackState {
    pub(crate) fn is_empty(&self) -> bool {
        self.source_environments.is_empty()
            && self.baseline.is_none()
            && self.twin_release_ids.is_empty()
    }

    pub(crate) fn record_sources(
        &mut self,
        sources: impl IntoIterator<Item = EnvironmentReference>,
    ) -> bool {
        extend_unique(&mut self.source_environments, sources)
    }
}

pub(super) type PoolShapeKey = (String, String, u32, u32, Option<u32>, String, bool);

pub(super) fn canonical_digest(content_hash: &str) -> String {
    let trimmed = content_hash.trim();
    let hex = trimmed
        .get(..7)
        .filter(|p| p.eq_ignore_ascii_case("sha256:"))
        .and_then(|_| trimmed.get(7..))
        .unwrap_or(trimmed);
    hex.to_ascii_lowercase()
}

pub(super) fn build_key(template_name: &str, content_hash: &str) -> Option<String> {
    let digest = canonical_digest(content_hash);
    (!digest.is_empty()).then(|| format!("{template_name}@{digest}"))
}

pub(super) fn pool_shape_key(row: &WarmPoolConfigResponse) -> PoolShapeKey {
    (
        row.template_name.clone(),
        canonical_digest(&row.content_hash),
        row.vcpu,
        row.memory_mib,
        row.disk_mib,
        if row.namespace.is_empty() {
            "default".into()
        } else {
            row.namespace.clone()
        },
        row.encryptable,
    )
}

pub(super) fn saved_pool_shape_key(saved: &SavedWarmPoolConfig) -> PoolShapeKey {
    let (name, vcpu, mem, disk, ns, enc) = match saved.retired_shape.as_ref() {
        Some(s) => (
            s.template_name.as_str(),
            s.vcpu,
            s.memory_mib,
            s.disk_mib,
            s.namespace.as_deref(),
            s.encryptable.unwrap_or(saved.encryptable),
        ),
        None => (
            saved.template_name.as_str(),
            saved.vcpu,
            saved.memory_mib,
            saved.disk_mib,
            saved.namespace.as_deref(),
            saved.encryptable,
        ),
    };
    (
        name.to_string(),
        canonical_digest(&saved.content_hash),
        vcpu,
        mem,
        disk,
        ns.filter(|ns| !ns.is_empty()).unwrap_or("default").into(),
        enc,
    )
}

pub(super) fn to_saved_config(
    row: &WarmPoolConfigResponse,
    replacement_twin_pool_id: Option<Uuid>,
) -> Result<SavedWarmPoolConfig, CliError> {
    let mut saved = SavedWarmPoolConfig::try_from(row.clone())?;
    saved.pending_retirement = true;
    saved.replacement_twin_pool_id = replacement_twin_pool_id;
    Ok(saved)
}

pub(super) fn campaign_sources_match(
    state: &UpgradeState,
    sources: &[EnvironmentReference],
) -> bool {
    !sources.is_empty()
        && !state.campaign.source_environments.is_empty()
        && sources
            .iter()
            .all(|env| state.campaign.source_environments.contains(env))
        && state
            .campaign
            .source_environments
            .iter()
            .all(|env| sources.contains(env))
}

pub(super) fn population_counts(
    population: &UpgradePopulation,
    sources: &[EnvironmentReference],
    target: EnvironmentReference,
) -> (u64, u64, u64) {
    let initial = initial_environment_reference();
    let mut source_in_use = sources.iter().fold(0u64, |acc, &s| {
        acc.saturating_add(population.counts_for(s).template_releases_in_use)
    });
    if sources.contains(&initial) {
        source_in_use = source_in_use.saturating_add(population.unbound.template_releases_in_use);
    }

    let mut other_in_use = population
        .invalid
        .template_releases_in_use
        .saturating_add(population.unrecorded.template_releases_in_use);
    for entry in &population.environments {
        if entry.environment_ref != target && !sources.contains(&entry.environment_ref) {
            other_in_use = other_in_use.saturating_add(entry.counts.template_releases_in_use);
        }
    }
    if initial != target && !sources.contains(&initial) {
        other_in_use = other_in_use.saturating_add(population.unbound.template_releases_in_use);
    }
    let non_target = non_target_release_count(population, target);
    (source_in_use, other_in_use, non_target)
}

pub(super) fn release_tags_sig(releases: &[WireTemplateRelease]) -> BTreeMap<Uuid, BTreeSet<&str>> {
    releases
        .iter()
        .map(|r| (r.id, r.tags.iter().map(String::as_str).collect()))
        .collect()
}

pub(super) fn warm_pools_sig(
    pools: &[WarmPoolConfigResponse],
) -> BTreeMap<Uuid, (Uuid, bool, &str)> {
    pools
        .iter()
        .map(|p| (p.id, (p.template_release_id, p.enabled, &*p.updated_at)))
        .collect()
}

pub(super) fn target_twins_confirmed(
    (releases, pools): (&[WireTemplateRelease], &[WarmPoolConfigResponse]),
    state: &UpgradeState,
    sources: &[EnvironmentReference],
    (non_target_releases, release_stable): (u64, bool),
) -> bool {
    let Some(base) = state.campaign.baseline.as_ref() else {
        return false;
    };
    let present: BTreeSet<Uuid> = releases
        .iter()
        .map(|r| r.id)
        .chain(pools.iter().map(|p| p.template_release_id))
        .collect();
    release_stable
        && campaign_sources_match(state, sources)
        && base.non_target_releases == Some(non_target_releases)
        && base.release_ids.iter().all(|id| present.contains(id))
}

pub(super) const fn missing_baseline_reason(campaign_sources_ok: bool) -> &'static str {
    if campaign_sources_ok {
        "pre-campaign baseline was skipped due to prior campaign history; retire verified --from pools with `space-admin-cli warm-pool retire <pool_id>` first"
    } else {
        "no matching campaign baseline for --from; run `space-admin-cli runtime upgrade campaign` first"
    }
}

pub(super) fn non_target_release_count(
    pop: &UpgradePopulation,
    target: EnvironmentReference,
) -> u64 {
    let unbound =
        u64::from(target != initial_environment_reference()) * pop.unbound.template_releases;
    let base = unbound
        .saturating_add(pop.unrecorded.template_releases)
        .saturating_add(pop.invalid.template_releases);
    pop.environments
        .iter()
        .filter(|e| e.environment_ref != target)
        .fold(base, |acc, e| {
            acc.saturating_add(e.counts.template_releases)
        })
}

pub(super) fn same_release_population(a: &UpgradePopulation, b: &UpgradePopulation) -> bool {
    let rels = |c: &Counts| (c.template_releases, c.template_releases_in_use);
    let envs = |p: &UpgradePopulation| -> BTreeMap<EnvironmentReference, (u64, u64)> {
        p.environments
            .iter()
            .map(|e| (e.environment_ref, rels(&e.counts)))
            .collect()
    };
    a.generation == b.generation
        && rels(&a.unbound) == rels(&b.unbound)
        && rels(&a.unrecorded) == rels(&b.unrecorded)
        && rels(&a.invalid) == rels(&b.invalid)
        && envs(a) == envs(b)
}

pub(super) fn extend_unique<T: PartialEq>(
    target: &mut Vec<T>,
    items: impl IntoIterator<Item = T>,
) -> bool {
    let mut changed = false;
    for item in items {
        if !target.contains(&item) {
            target.push(item);
            changed = true;
        }
    }
    changed
}

pub(super) const PRE_WRITE_TIMEOUT: &str = "operation timed out before write request";

pub(super) fn record_saved_warm_pools(
    target: &mut Vec<SavedWarmPoolConfig>,
    items: impl IntoIterator<Item = SavedWarmPoolConfig>,
) -> bool {
    let mut changed = false;
    for item in items {
        match target.iter_mut().find(|existing| existing.id == item.id) {
            None => {
                target.push(item);
                changed = true;
            }
            Some(existing) if existing.pending_retirement && !existing.retired => {
                if *existing != item {
                    *existing = item;
                    changed = true;
                }
            }
            Some(existing) => {
                if !existing.retired && !existing.retirement_attempted {
                    existing.retirement_attempted = true;
                    changed = true;
                }
                if (!existing.retired
                    && existing.replacement_twin_pool_id != item.replacement_twin_pool_id)
                    || (existing.retired
                        && existing.replacement_twin_pool_id.is_none()
                        && item.replacement_twin_pool_id.is_some())
                {
                    existing.replacement_twin_pool_id = item.replacement_twin_pool_id;
                    changed = true;
                }
                if !existing.retired
                    && saved_pool_shape_key(existing) != saved_pool_shape_key(&item)
                {
                    existing.retired_shape = Some(FencedPoolShape {
                        template_release_id: item.template_release_id,
                        template_name: item.template_name,
                        vcpu: item.vcpu,
                        memory_mib: item.memory_mib,
                        disk_mib: item.disk_mib,
                        namespace: item.namespace,
                        encryptable: Some(item.encryptable),
                    });
                    changed = true;
                }
            }
        }
    }
    changed
}

pub(super) fn mark_warm_pools_retired(
    target: &mut [SavedWarmPoolConfig],
    retired_ids: &[Uuid],
) -> bool {
    let mut changed = false;
    for entry in target {
        if (!entry.retired || entry.pending_retirement || entry.retirement_attempted)
            && retired_ids.contains(&entry.id)
        {
            entry.retired = true;
            entry.pending_retirement = false;
            entry.retirement_attempted = false;
            changed = true;
        }
    }
    changed
}

#[derive(Clone, Copy, Debug)]
pub(super) struct UpgradeDeadline {
    pub(super) at: Instant,
    budget: Duration,
}

impl UpgradeDeadline {
    pub(super) fn new(budget: Duration) -> Result<Self, CliError> {
        let at = Instant::now().checked_add(budget).ok_or_else(|| {
            CliError::Argument(format!(
                "--timeout {}s exceeds representable deadline",
                budget.as_secs()
            ))
        })?;
        Ok(Self { at, budget })
    }

    pub(super) fn expired(self) -> bool {
        Instant::now() >= self.at
    }

    pub(super) const fn secs(self) -> u64 {
        self.budget.as_secs()
    }

    pub(super) async fn sleep(self, interval: Duration) -> bool {
        let now = Instant::now();
        if now >= self.at {
            return false;
        }
        tokio::time::sleep(interval.min(self.at - now)).await;
        true
    }

    pub(super) async fn run<T>(
        self,
        step: &str,
        fut: impl Future<Output = Result<T, CliError>>,
    ) -> Result<T, CliError> {
        tokio::time::timeout_at(self.at, fut)
            .await
            .unwrap_or_else(|_| {
                Err(CliError::Transport(format!(
                    "timed out after {}s while {step}",
                    self.secs()
                )))
            })
    }
}

#[derive(Debug, Deserialize)]
pub(super) struct WireTemplateRelease {
    pub(super) id: Uuid,
    pub(super) template_name: TemplateName,
    pub(super) content_hash: String,
    #[serde(default)]
    pub(super) tags: Vec<String>,
}

pub(super) struct OpenedUpgradeTarget {
    pub(super) cluster: ClusterIdentity,
    pub(super) store: UpgradeStateStore,
    pub(super) state: UpgradeState,
    pub(super) warnings: Vec<String>,
    pub(super) lock: Option<StateFileLock>,
}

impl AdminClient {
    pub(super) async fn send_write_until(
        &self,
        request: reqwest::RequestBuilder,
        if_generation: Option<u64>,
        check: &str,
        dl: UpgradeDeadline,
    ) -> Result<String, CliError> {
        if dl.expired() {
            return Err(CliError::Transport(PRE_WRITE_TIMEOUT.into()));
        }
        tokio::time::timeout_at(dl.at, self.send_write(request, if_generation, check))
            .await
            .unwrap_or_else(|_| {
                Err(CliError::Transport(format!(
                    "request timed out; the write may have landed, so check with `{check}` before retrying"
                )))
            })
    }

    pub(super) async fn open_upgrade_target(
        &self,
        to: EnvironmentReference,
        from: &[EnvironmentReference],
        state_file: Option<&Path>,
        dry_run: bool,
        action_hint: &str,
    ) -> Result<(OpenedUpgradeTarget, UpgradePolicy), CliError> {
        if from.contains(&to) {
            return Err(CliError::Argument("--from must not match --to".into()));
        }
        let cluster = self.fetch_cluster_identity().await?;
        let store = UpgradeStateStore::new(state_file, cluster.clone(), dry_run)?;
        let load_bound = |lock: Option<&StateFileLock>| -> Result<UpgradeState, CliError> {
            match store.load_with_lock(lock)? {
                Some(mut existing) => {
                    existing.bind_target(store.path(), store.is_custom_path(), to)?;
                    Ok(existing)
                }
                None => Ok(UpgradeState::new(&cluster)),
            }
        };
        let preloaded = load_bound(None)?;
        let policy = self.fetch_upgrade_policy().await?;
        let mut warnings = Vec::new();
        if policy.default_environment_ref != Some(to) {
            let msg = format!(
                "target environment {to} is not the cluster default (current default: {}); promote it before {action_hint}",
                opt_env(policy.default_environment_ref)
            );
            if !dry_run {
                return Err(CliError::Argument(msg));
            }
            warnings.push(msg);
        }
        let lock = store.lock_for_capture()?;
        let state = if lock.is_some() {
            load_bound(lock.as_ref())?
        } else {
            preloaded
        };
        Ok((
            OpenedUpgradeTarget {
                cluster,
                store,
                state,
                warnings,
                lock,
            },
            policy,
        ))
    }

    pub(super) async fn confirm_same_cluster(
        &self,
        expected: &ClusterIdentity,
        state_path: &Path,
    ) -> Result<(), CliError> {
        let live = self.fetch_cluster_identity().await?;
        if live.id != expected.id {
            return Err(CliError::StateFile(live.mismatch(
                state_path,
                expected.id,
                Some(expected.name.clone()),
            )));
        }
        Ok(())
    }

    pub(super) async fn confirm_target_default(
        &self,
        to: EnvironmentReference,
        dl: UpgradeDeadline,
    ) -> Result<(), CliError> {
        let pol = dl
            .run("rechecking runtime policy", self.fetch_upgrade_policy())
            .await?;
        if pol.default_environment_ref != Some(to) {
            return Err(CliError::Argument(format!(
                "target environment {to} is no longer the cluster default (current default: {})",
                opt_env(pol.default_environment_ref)
            )));
        }
        Ok(())
    }

    pub(super) async fn fetch_wire_template_releases(
        &self,
    ) -> Result<Vec<WireTemplateRelease>, CliError> {
        let url = format!("{}{ADMIN_API_PREFIX}/template-releases", self.base_url);
        decode(&self.send(self.http.get(url)).await?, "template releases")
    }
}
