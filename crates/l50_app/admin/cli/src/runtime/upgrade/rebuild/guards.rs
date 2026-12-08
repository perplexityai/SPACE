//! Admin API retry helpers, retention-floor computation, policy guards, and
//! temporary policy / `:latest` tag restoration.
use super::{
    BUILD_POLL, Ctx, PolRows, RebuildCtx, RelRows, Res, build::assign_latest_tag, prior_latest_for,
};
use crate::{
    admin_client::{CliError, WarmPoolConfigResponse, warm_pool_retire_url},
    runtime::{
        decode,
        upgrade::{
            guards::{SavedWarmPoolPolicy, TemplateReleaseRow},
            state::UpgradeState,
        },
    },
};
use jiff::Timestamp;
use pplx_space_content_digest::ContentHash;
use pplx_space_execution_spec::DiskIoLimits;
use reqwest::RequestBuilder;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use uuid::Uuid;
const TRANSIENT_RETRIES: usize = 3;
type HashPair = (Option<ContentHash>, Option<ContentHash>);
type CandMap = BTreeMap<String, ContentHash>;
type GuardMaps<'a> = (&'a CandMap, &'a mut BTreeMap<String, u32>);
type LiveRelPol<'a> = (RelRows<'a>, PolRows<'a>);
type ValVec = Vec<Value>;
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
pub(super) fn pool_matches_unencrypted(p: &WarmPoolConfigResponse, k: (Uuid, u32, u32)) -> bool {
    !p.encryptable && (p.template_release_id, p.vcpu, p.memory_mib) == k
}
pub(super) fn default_disk_io() -> (u64, u64) {
    let d = DiskIoLimits::default();
    (d.max_operations_per_sec(), d.max_bandwidth_mib_per_sec())
}
pub(super) async fn fetch_disk_io_caps(ctx: Ctx<'_>) -> Res<(u64, u64)> {
    let raw: Value = ctx.admin_get("/warm-pool-policy-capabilities").await?;
    let (def_ops, def_bw) = default_disk_io();
    let u = |k| raw.get("disk_io")?.get(k)?.as_u64();
    let ops = u("max_operations_per_sec").unwrap_or(def_ops);
    Ok((ops, u("max_bandwidth_mib_per_sec").unwrap_or(def_bw)))
}
pub(super) fn policy_shape_key(tpl: &str, vcpu: u32, mem: u32) -> String {
    format!("{tpl}:{vcpu}:{mem}")
}
pub(super) const fn is_transient_error(err: &CliError) -> bool {
    match err {
        CliError::Transport(_) => true,
        CliError::Api { status, .. } => matches!(status, 408 | 429 | 500..=599),
        _ => false,
    }
}
impl RebuildCtx<'_> {
    pub(super) async fn send_retry(&self, mut mk: impl FnMut() -> RequestBuilder) -> Res<String> {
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
    pub(super) async fn admin_get<T: DeserializeOwned>(&self, p: &str) -> Res<T> {
        let u = self.client.admin_url(p);
        decode(&self.send_retry(|| self.client.http.get(&u)).await?, p)
    }
    pub(super) async fn put<B: Serialize, T: DeserializeOwned>(&self, p: &str, b: &B) -> Res<T> {
        let u = self.client.admin_url(p);
        let raw = self.send_retry(|| self.client.http.put(&u).json(b)).await?;
        decode(&raw, p)
    }
    pub(super) async fn admin_retire_pool(&self, id: Uuid) -> Res<()> {
        let u = warm_pool_retire_url(&self.client.base_url, id);
        match self.send_retry(|| self.client.http.post(&u)).await {
            Ok(_) | Err(CliError::Api { status: 404, .. }) => Ok(()),
            Err(e) => Err(e),
        }
    }
}
pub(super) fn retention_floor(rels: RelRows<'_>, tpl: &str, (inc, cand): HashPair) -> u32 {
    let mut req = BTreeSet::new();
    req.extend(inc);
    req.extend(cand);
    if req.is_empty() {
        return 1;
    }
    let mut groups: BTreeMap<ContentHash, (Timestamp, bool)> = BTreeMap::new();
    for r in rels {
        if r.template_name.as_str() == tpl && r.is_firecracker() {
            let ts = r.created_at.unwrap_or(Timestamp::MAX);
            let tag = r.tags.iter().any(|raw| !raw.trim().is_empty());
            let ent = groups.entry(r.content_hash).or_insert((ts, tag));
            *ent = (ent.0.min(ts), ent.1 | tag);
        }
    }
    let anchor = req.iter().filter_map(|h| groups.get(h).map(|g| g.0)).min();
    let mut slots = req.len() + usize::from(cand.is_none());
    for (d, (ts, tag)) in groups {
        if !req.contains(&d) && anchor.is_none_or(|a| tag || ts >= a) {
            slots = slots.saturating_add(1);
        }
    }
    u32::try_from(slots).unwrap_or(u32::MAX)
}
pub(super) async fn apply_guards(
    c: Ctx<'_>,
    s: &mut UpgradeState,
    l: LiveRelPol<'_>,
    m: GuardMaps<'_>,
) -> Res<ValVec> {
    let (cands, floors) = m;
    let mut applied = Vec::new();
    for pol in l.1 {
        let sp = &pol.spec;
        let name = sp.template_name.as_str();
        if !sp.enabled || pol.runtime != "fc" || !c.target_templates.contains(name) {
            continue;
        }
        let key = policy_shape_key(name, sp.vcpu, sp.memory_mib);
        let prev = floors.get(&key).copied().unwrap_or(0);
        let cur = prev.max(sp.retain_releases);
        let inc = prior_latest_for(s, name).map(|p| p.content_hash);
        let req = retention_floor(l.0, name, (inc, cands.get(name).copied()));
        floors.insert(key.clone(), cur.max(req));
        if cur >= req {
            continue;
        }
        if !c.dry_run {
            c.check_interrupted()?;
            c.stash_policy(s, key, sp.clone())?;
            let mut g = sp.clone();
            g.retain_releases = req;
            let req_body = g.to_restore_request();
            let _: WireWarmPoolPolicy = c.put("/warm-pool-policies", &req_body).await?;
        }
        let row = json!({ "template_name": name, "vcpu": sp.vcpu, "memory_mib": sp.memory_mib, "previous_retain_releases": cur, "guarded_retain_releases": req });
        applied.push(row);
    }
    Ok(applied)
}

pub(super) async fn restore_policies(ctx: Ctx<'_>, st: &mut UpgradeState, ok: bool) -> Res<()> {
    let active = st
        .pending_build_jobs
        .iter()
        .any(|j| j.terminal_state.is_none());
    let revert = !ok && !st.rebuild.pending_latest_rollbacks.is_empty();
    let restore = !st.rebuild.temp_policy_restores.is_empty() && !active;
    if !revert && !restore {
        return Ok(());
    }
    let (_, shutdown) = tokio::sync::watch::channel(None);
    let ctx = &RebuildCtx { shutdown, ..*ctx };
    ctx.reconfirm_cluster().await?;
    let mut reverted = BTreeSet::new();
    if revert {
        while let Some((tpl, &id)) = st.rebuild.pending_latest_rollbacks.iter().next() {
            let tpl = tpl.clone();
            assign_latest_tag(ctx, id, None).await?;
            st.rebuild.pending_latest_rollbacks.remove(&tpl);
            ctx.save_state(st)?;
            reverted.insert(tpl);
        }
    }
    if restore {
        if !ok {
            let mut need = BTreeSet::new();
            for p in st.rebuild.temp_policy_restores.values() {
                if p.enabled && !reverted.contains(p.template_name.as_str()) {
                    need.insert(p.template_name.to_string());
                }
            }
            if !need.is_empty() {
                let rels: Vec<TemplateReleaseRow> = ctx.admin_get("/template-releases").await?;
                for r in &rels {
                    let is_lat = r.tags.iter().any(|t| t == "latest");
                    if r.is_firecracker() && need.contains(r.template_name.as_str()) && is_lat {
                        match assign_latest_tag(ctx, r.id, Some(r.id)).await {
                            Ok(_) | Err(CliError::Api { status: 412, .. }) => {}
                            Err(e) => return Err(e),
                        }
                    }
                }
            }
        }
        while let Some((k, p)) = st.rebuild.temp_policy_restores.iter().next() {
            let (k, body) = (k.clone(), p.to_restore_request());
            let _: WireWarmPoolPolicy = ctx.put("/warm-pool-policies", &body).await?;
            st.rebuild.temp_policy_restores.remove(&k);
            ctx.save_state(st)?;
        }
    }
    Ok(())
}
