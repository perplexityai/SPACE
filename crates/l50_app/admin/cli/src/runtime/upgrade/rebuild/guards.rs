//! Admin API wire records, retention-floor computation, policy guards, and
//! temporary policy / `:latest` tag restoration.

use std::{
    collections::{BTreeMap, BTreeSet},
    str::FromStr,
};

use jiff::Timestamp;
use pplx_space_content_digest::ContentHash;
use pplx_space_execution_spec::DiskIoLimits;
use reqwest::RequestBuilder;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use uuid::Uuid;

use super::{
    BUILD_POLL, PolicyGuardSummary, RebuildCtx, SavedWarmPoolPolicy, build::assign_latest_tag,
};
use crate::{
    admin_client::{ADMIN_API_PREFIX, CliError},
    runtime::{decode, upgrade::state::UpgradeState},
};

const TRANSIENT_RETRIES: usize = 3;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub(in crate::runtime::upgrade) enum PolicyDiskIoSource {
    WarmPool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum WarmPoolOwner {
    Manual,
    Autoscaler,
}

#[derive(Clone, Debug, Deserialize)]
pub(super) struct WireTemplateRelease {
    pub(super) id: Uuid,
    pub(super) template_name: String,
    pub(super) runtime: String,
    pub(super) content_hash: String,
    #[serde(default)]
    pub(super) tags: Vec<String>,
    pub(super) created_at: String,
}

#[derive(Clone, Debug, Deserialize)]
pub(super) struct WireWarmPoolConfig {
    pub(super) id: Uuid,
    pub(super) template_release_id: Uuid,
    pub(super) template_name: String,
    pub(super) content_hash: String,
    pub(super) vcpu: u32,
    pub(super) memory_mib: u32,
    #[serde(default)]
    pub(super) disk_mib: Option<u32>,
    pub(super) target_ready_slots: u32,
    pub(super) refill_per_tick: u32,
    pub(super) max_warming_slots: u32,
    pub(super) enabled: bool,
    #[serde(default)]
    pub(super) encryptable: bool,
    pub(super) managed_by: WarmPoolOwner,
    pub(super) ready_slots: u32,
    pub(super) created_at: String,
    pub(super) updated_at: String,
}

impl WireWarmPoolConfig {
    pub(super) fn matches_unencrypted(&self, id: Uuid, v: u32, m: u32) -> bool {
        !self.encryptable && (self.template_release_id, self.vcpu, self.memory_mib) == (id, v, m)
    }
}

#[derive(Clone, Debug, Deserialize)]
pub(super) struct WireWarmPoolPolicy {
    pub(super) runtime: String,
    pub(super) updated_at: String,
    #[serde(flatten)]
    pub(super) spec: SavedWarmPoolPolicy,
}

impl WireWarmPoolPolicy {
    pub(super) fn matches_fc(&self, tpl: &str, v: u32, m: u32) -> bool {
        let s = &self.spec;
        self.runtime == "fc" && (s.template_name.as_str(), s.vcpu, s.memory_mib) == (tpl, v, m)
    }
}

pub(super) fn default_disk_io() -> (u64, u64) {
    let d = DiskIoLimits::default();
    (d.max_operations_per_sec(), d.max_bandwidth_mib_per_sec())
}

pub(super) async fn fetch_disk_io_caps(ctx: &RebuildCtx<'_>) -> Result<(u64, u64), CliError> {
    let raw: serde_json::Value = ctx.admin_get("/warm-pool-policy-capabilities").await?;
    let (def_ops, def_bw) = default_disk_io();
    let u = |k| raw.get("disk_io")?.get(k)?.as_u64();
    let ops = u("max_operations_per_sec").unwrap_or(def_ops);
    Ok((ops, u("max_bandwidth_mib_per_sec").unwrap_or(def_bw)))
}

pub(super) fn policy_shape_key(template_name: &str, vcpu: u32, memory_mib: u32) -> String {
    format!("{template_name}:{vcpu}:{memory_mib}")
}

pub(super) const fn is_transient_error(err: &CliError) -> bool {
    match err {
        CliError::Transport(_) => true,
        CliError::Api { status, .. } => matches!(status, 408 | 429 | 500..=599),
        _ => false,
    }
}

impl RebuildCtx<'_> {
    pub(super) async fn send_retry(
        &self,
        mut mk: impl FnMut() -> RequestBuilder,
    ) -> Result<String, CliError> {
        for attempt in 0..=TRANSIENT_RETRIES {
            self.check_interrupted()?;
            match self.client.send(mk()).await {
                Ok(raw) => return Ok(raw),
                Err(e) if attempt < TRANSIENT_RETRIES && is_transient_error(&e) => {
                    self.sleep(BUILD_POLL).await?;
                }
                Err(e) => return Err(e),
            }
        }
        unreachable!()
    }

    pub(super) async fn admin_get<T: DeserializeOwned>(&self, path: &str) -> Result<T, CliError> {
        let url = format!("{}{ADMIN_API_PREFIX}{path}", self.client.base_url);
        decode(&self.send_retry(|| self.client.http.get(&url)).await?, path)
    }

    pub(super) async fn admin_put<B: Serialize, T: DeserializeOwned>(
        &self,
        p: &str,
        b: &B,
    ) -> Result<T, CliError> {
        let c = self.client;
        let url = format!("{}{ADMIN_API_PREFIX}{p}", c.base_url);
        decode(&self.send_retry(|| c.http.put(&url).json(b)).await?, p)
    }

    pub(super) async fn admin_delete(&self, p: &str) -> Result<(), CliError> {
        let c = self.client;
        let url = format!("{}{ADMIN_API_PREFIX}{p}", c.base_url);
        self.send_retry(|| c.http.delete(&url)).await.map(|_| ())
    }
}

pub(super) fn policy_upsert_json(
    s: &SavedWarmPoolPolicy,
    io: Option<(u64, u64)>,
) -> serde_json::Value {
    let mut val = serde_json::to_value(s).expect("serializable policy");
    let obj = val.as_object_mut().expect("policy JSON object");
    let (k_ops, k_bw) = (
        "disk_io_max_operations_per_sec",
        "disk_io_max_bandwidth_mib_per_sec",
    );
    for k in ["disk_io_source", k_ops, k_bw] {
        obj.remove(k);
    }
    let def_disk = s.disk_mib.is_none().into();
    obj.insert("reset_disk_to_template_default".into(), def_disk);
    obj.insert("reset_disk_io_to_default".into(), io.is_none().into());
    if let Some((ops, bw)) = io {
        obj.insert(k_ops.into(), ops.into());
        obj.insert(k_bw.into(), bw.into());
    }
    val
}

pub(super) fn policy_restore_json(s: &SavedWarmPoolPolicy) -> serde_json::Value {
    let custom = s.disk_io_source == Some(PolicyDiskIoSource::WarmPool);
    let ops = s.disk_io_max_operations_per_sec;
    let bw = s.disk_io_max_bandwidth_mib_per_sec;
    policy_upsert_json(s, custom.then_some(()).and(ops.zip(bw)))
}

fn compute_retention_guard_floor(
    releases: &[WireTemplateRelease],
    tpl: &str,
    incumbent: Option<ContentHash>,
    candidate: Option<ContentHash>,
) -> u32 {
    let req: BTreeSet<ContentHash> = [incumbent, candidate].into_iter().flatten().collect();
    if req.is_empty() {
        return 1;
    }
    let mut groups: BTreeMap<ContentHash, (Timestamp, bool)> = BTreeMap::new();
    for r in releases {
        if r.template_name == tpl
            && r.runtime == "fc"
            && let Ok(d) = ContentHash::from_str(&r.content_hash)
        {
            let ts = r.created_at.parse::<Timestamp>().unwrap_or(Timestamp::MAX);
            let tagged = r.tags.iter().any(|raw| !raw.trim().is_empty());
            groups
                .entry(d)
                .and_modify(|e| *e = (e.0.min(ts), e.1 | tagged))
                .or_insert((ts, tagged));
        }
    }
    let anchor = req.iter().filter_map(|h| groups.get(h).map(|g| g.0)).min();
    let mut slots = req.len() + usize::from(candidate.is_none());
    for (d, (ts, tag)) in groups {
        if !req.contains(&d) && anchor.is_none_or(|a| tag || ts >= a) {
            slots = slots.saturating_add(1);
        }
    }
    u32::try_from(slots).unwrap_or(u32::MAX)
}

pub(super) async fn apply_policy_retention_guards(
    ctx: &RebuildCtx<'_>,
    state: &mut UpgradeState,
    live: (&[WireTemplateRelease], &[WireWarmPoolPolicy]),
    candidates: &BTreeMap<String, ContentHash>,
    floors: &mut BTreeMap<String, u32>,
) -> Result<Vec<PolicyGuardSummary>, CliError> {
    let mut applied = Vec::new();
    for pol in live.1 {
        let s = &pol.spec;
        if !s.enabled || pol.runtime != "fc" || !ctx.target_templates.contains(&s.template_name) {
            continue;
        }
        let key = policy_shape_key(&s.template_name, s.vcpu, s.memory_mib);
        let cur = floors
            .get(&key)
            .copied()
            .unwrap_or(0)
            .max(s.retain_releases);
        let prior = &state.rebuild.prior_latest_releases;
        let inc = prior.get(&s.template_name).map(|p| p.content_hash);
        let cand = candidates.get(&s.template_name).copied();
        let req = compute_retention_guard_floor(live.0, &s.template_name, inc, cand);
        floors.insert(key.clone(), cur.max(req));
        if cur >= req {
            continue;
        }
        if !ctx.dry_run {
            ctx.check_interrupted()?;
            ctx.stash_policy(state, key, s.clone())?;
            let mut g = s.clone();
            g.retain_releases = req;
            let body = policy_restore_json(&g);
            let _: WireWarmPoolPolicy = ctx.admin_put("/warm-pool-policies", &body).await?;
        }
        applied.push(PolicyGuardSummary {
            template_name: s.template_name.clone(),
            vcpu: s.vcpu,
            memory_mib: s.memory_mib,
            previous_retain_releases: cur,
            guarded_retain_releases: req,
        });
    }
    Ok(applied)
}

pub(super) async fn restore_temporary_policies(
    ctx: &RebuildCtx<'_>,
    state: &mut UpgradeState,
    succeeded: bool,
) -> Result<(), CliError> {
    let rb = &state.rebuild;
    let revert = !succeeded && !rb.pending_latest_rollbacks.is_empty();
    let restore = !rb.temp_policy_restores.is_empty() && rb.pending_build_jobs.is_empty();
    if !revert && !restore {
        return Ok(());
    }
    let ctx = &RebuildCtx {
        shutdown: tokio::sync::watch::channel(None).1,
        ..*ctx
    };
    ctx.reconfirm_cluster().await?;
    let mut reverted = BTreeSet::new();
    if revert {
        while let Some((tpl, &id)) = state.rebuild.pending_latest_rollbacks.iter().next() {
            let tpl = tpl.clone();
            assign_latest_tag(ctx, id, None).await?;
            state.rebuild.pending_latest_rollbacks.remove(&tpl);
            ctx.save_state(state)?;
            reverted.insert(tpl);
        }
    }
    if restore {
        if !succeeded {
            let need: BTreeSet<_> = state
                .rebuild
                .temp_policy_restores
                .values()
                .filter(|p| p.enabled && !reverted.contains(&p.template_name))
                .map(|p| p.template_name.clone())
                .collect();
            if !need.is_empty() {
                let rels: Vec<WireTemplateRelease> = ctx.admin_get("/template-releases").await?;
                for r in rels
                    .iter()
                    .filter(|r| r.runtime == "fc" && need.contains(&r.template_name))
                {
                    if r.tags.iter().any(|t| t == "latest") {
                        match assign_latest_tag(ctx, r.id, Some(r.id)).await {
                            Ok(_) | Err(CliError::Api { status: 412, .. }) => {}
                            Err(e) => return Err(e),
                        }
                    }
                }
            }
        }
        while let Some((k, p)) = state.rebuild.temp_policy_restores.iter().next() {
            let (k, body) = (k.clone(), policy_restore_json(p));
            let _: WireWarmPoolPolicy = ctx.admin_put("/warm-pool-policies", &body).await?;
            state.rebuild.temp_policy_restores.remove(&k);
            ctx.save_state(state)?;
        }
    }
    Ok(())
}
