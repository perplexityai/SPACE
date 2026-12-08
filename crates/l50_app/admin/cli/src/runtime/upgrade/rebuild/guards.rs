//! Admin API wire records, retention-floor computation, policy guards, and
//! temporary policy restoration.

use std::{
    collections::{BTreeMap, BTreeSet},
    str::FromStr,
};

use jiff::Timestamp;
use pplx_space_content_digest::ContentHash;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use uuid::Uuid;

use super::{
    InitialSnapshot, PolicyGuardSummary, RebuildCtx, SavedWarmPoolPolicy, build::assign_latest_tag,
};
use crate::{
    admin_client::{ADMIN_API_PREFIX, AdminClient, CliError},
    runtime::{decode, upgrade::state::UpgradeState},
};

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
    pub(super) namespace: String,
    pub(super) enabled: bool,
    #[serde(default)]
    pub(super) encryptable: bool,
    pub(super) managed_by: WarmPoolOwner,
    pub(super) ready_slots: u32,
    pub(super) created_at: String,
    pub(super) updated_at: String,
}

impl WireWarmPoolConfig {
    pub(super) fn matches_unencrypted(&self, release_id: Uuid, vcpu: u32, mem: u32) -> bool {
        self.template_release_id == release_id
            && self.vcpu == vcpu
            && self.memory_mib == mem
            && !self.encryptable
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
    pub(super) fn matches_fc(&self, tpl: &str, vcpu: u32, mem: u32) -> bool {
        self.runtime == "fc"
            && self.spec.template_name == tpl
            && self.spec.vcpu == vcpu
            && self.spec.memory_mib == mem
    }
}

pub(super) async fn fetch_disk_io_caps(client: &AdminClient) -> Result<(u64, u64), CliError> {
    let raw: serde_json::Value = client.admin_get("/warm-pool-policy-capabilities").await?;
    let u = |k| {
        raw.get("disk_io")
            .and_then(|d| d.get(k))
            .and_then(serde_json::Value::as_u64)
    };
    Ok((
        u("max_operations_per_sec").unwrap_or(10_000),
        u("max_bandwidth_mib_per_sec").unwrap_or(100),
    ))
}

pub(super) fn policy_shape_key(template_name: &str, vcpu: u32, memory_mib: u32) -> String {
    format!("{template_name}:{vcpu}:{memory_mib}")
}

impl AdminClient {
    pub(super) async fn admin_get<T: DeserializeOwned>(&self, path: &str) -> Result<T, CliError> {
        let url = format!("{}{ADMIN_API_PREFIX}{path}", self.base_url);
        decode(&self.send(self.http.get(url)).await?, path)
    }

    pub(super) async fn admin_put<B: Serialize, T: DeserializeOwned>(
        &self,
        path: &str,
        body: &B,
    ) -> Result<T, CliError> {
        let url = format!("{}{ADMIN_API_PREFIX}{path}", self.base_url);
        decode(&self.send(self.http.put(url).json(body)).await?, path)
    }
}

pub(super) fn policy_upsert_json(
    s: &SavedWarmPoolPolicy,
    io: Option<(u64, u64)>,
) -> serde_json::Value {
    let mut val = serde_json::to_value(s).expect("serializable policy");
    let obj = val.as_object_mut().expect("policy JSON object");
    for k in [
        "disk_io_source",
        "disk_io_max_operations_per_sec",
        "disk_io_max_bandwidth_mib_per_sec",
    ] {
        obj.remove(k);
    }
    obj.insert(
        "reset_disk_to_template_default".into(),
        s.disk_mib.is_none().into(),
    );
    obj.insert("reset_disk_io_to_default".into(), io.is_none().into());
    if let Some((ops, bw)) = io {
        obj.insert("disk_io_max_operations_per_sec".into(), ops.into());
        obj.insert("disk_io_max_bandwidth_mib_per_sec".into(), bw.into());
    }
    val
}

pub(super) fn policy_restore_json(s: &SavedWarmPoolPolicy) -> serde_json::Value {
    let has_io = s.disk_io_source == Some(PolicyDiskIoSource::WarmPool);
    let io = has_io
        .then(|| {
            s.disk_io_max_operations_per_sec
                .zip(s.disk_io_max_bandwidth_mib_per_sec)
        })
        .flatten();
    policy_upsert_json(s, io)
}

fn compute_retention_guard_floor(releases: &[WireTemplateRelease], template_name: &str) -> u32 {
    let mut groups: BTreeMap<ContentHash, (Timestamp, bool, bool)> = BTreeMap::new();
    for r in releases
        .iter()
        .filter(|r| r.template_name == template_name && r.runtime == "fc")
    {
        let Ok(digest) = ContentHash::from_str(&r.content_hash) else {
            continue;
        };
        let ts = r.created_at.parse::<Timestamp>().unwrap_or(Timestamp::MAX);
        let (lat, tag) = (r.tags.iter().any(|t| t == "latest"), !r.tags.is_empty());
        groups
            .entry(digest)
            .and_modify(|e| *e = (e.0.min(ts), e.1 | lat, e.2 | tag))
            .or_insert((ts, lat, tag));
    }
    let Some(&(latest_ts, _, _)) = groups.values().find(|e| e.1) else {
        return 1;
    };
    let ahead = groups
        .values()
        .filter(|&&(t, lat, tag)| !lat && (tag || t >= latest_ts))
        .count();
    u32::try_from(ahead)
        .unwrap_or(u32::MAX - 2)
        .saturating_add(2)
}

pub(super) async fn apply_policy_retention_guards(
    ctx: &RebuildCtx<'_>,
    state: &mut UpgradeState,
    snap: &InitialSnapshot,
) -> Result<Vec<PolicyGuardSummary>, CliError> {
    let mut applied = Vec::new();
    for pol in &snap.policies {
        let s = &pol.spec;
        if !s.enabled || pol.runtime != "fc" || !snap.target_templates.contains(&s.template_name) {
            continue;
        }
        let req = compute_retention_guard_floor(&snap.releases, &s.template_name);
        if s.retain_releases >= req {
            continue;
        }
        if !ctx.dry_run {
            let key = policy_shape_key(&s.template_name, s.vcpu, s.memory_mib);
            ctx.stash_policy_restore(state, key, s.clone())?;
            let mut g = s.clone();
            g.retain_releases = req;
            let _: WireWarmPoolPolicy = ctx
                .client
                .admin_put("/warm-pool-policies", &policy_restore_json(&g))
                .await?;
        }
        applied.push(PolicyGuardSummary {
            template_name: s.template_name.clone(),
            vcpu: s.vcpu,
            memory_mib: s.memory_mib,
            previous_retain_releases: s.retain_releases,
            guarded_retain_releases: req,
        });
    }
    Ok(applied)
}

pub(super) async fn restore_temporary_policies(
    ctx: &RebuildCtx<'_>,
    state: &mut UpgradeState,
    succeeded: bool,
    target_templates: &BTreeSet<String>,
) -> Result<(), CliError> {
    if state.rebuild.temp_policy_restores.is_empty() || !state.rebuild.pending_build_jobs.is_empty()
    {
        return Ok(());
    }
    ctx.reconfirm_cluster().await?;
    if !succeeded {
        for tpl in target_templates {
            if let Some(prior) = state.rebuild.prior_latest_releases.get(tpl) {
                assign_latest_tag(ctx.client, prior.release_id).await?;
            }
        }
    }
    while let Some((key, body)) = state
        .rebuild
        .temp_policy_restores
        .iter()
        .next()
        .map(|(k, p)| (k.clone(), policy_restore_json(p)))
    {
        let _: WireWarmPoolPolicy = ctx.client.admin_put("/warm-pool-policies", &body).await?;
        state.rebuild.temp_policy_restores.remove(&key);
        ctx.save_state(state)?;
    }
    Ok(())
}
