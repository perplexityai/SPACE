//! Admin API retry helpers, retention floors, and policy guards/restoration.
use super::build::{rem_dl, revert_latest_tag, send_dl, touch_latest_tag};
use super::*;
use crate::admin_client::{CliError, WarmPoolConfigResponse, warm_pool_retire_url};
use crate::runtime::decode;
use crate::runtime::upgrade::guards::{SavedWarmPoolPolicy, TemplateReleaseRow};
use crate::runtime::upgrade::state::UpgradeState;
use jiff::Timestamp;
use pplx_space_content_digest::ContentHash;
use pplx_space_execution_spec::DiskIoLimits;
use reqwest::RequestBuilder;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use tokio::time::Instant;
use uuid::Uuid;
pub(super) const TRANSIENT_RETRIES: usize = 3;
pub(super) const POL_P: &str = "/warm-pool-policies";
type HashPair = (Option<ContentHash>, Option<ContentHash>);
type CandMap = BTreeMap<String, ContentHash>;
type FloorMap = BTreeMap<String, u32>;
type GuardIn<'a> = ((RelRows<'a>, PolRows<'a>), (&'a CandMap, &'a mut FloorMap));
type GetDl<'a> = (Instant, &'a dyn Fn() -> String);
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
    fn shape_key(&self) -> String {
        let s = &self.spec;
        policy_shape_key(s.template_name.as_str(), s.vcpu, s.memory_mib)
    }
}
pub(super) fn pool_matches_unencrypted(p: &WarmPoolConfigResponse, k: (Uuid, u32, u32)) -> bool {
    !p.encryptable && (p.template_release_id, p.vcpu, p.memory_mib) == k
}
pub(super) fn default_disk_io() -> (u64, u64) {
    let d = DiskIoLimits::default();
    (d.max_operations_per_sec(), d.max_bandwidth_mib_per_sec())
}
pub(super) async fn fetch_disk_io_caps(ctx: Ctx<'_>, skip: bool) -> Res<(u64, u64)> {
    let (def_ops, def_bw) = default_disk_io();
    if skip {
        return Ok((def_ops, def_bw));
    }
    let raw: Value = ctx.admin_get("/warm-pool-policy-capabilities").await?;
    let u = |k| raw.get("disk_io")?.get(k)?.as_u64();
    let ops = u("max_operations_per_sec").unwrap_or(def_ops);
    Ok((ops, u("max_bandwidth_mib_per_sec").unwrap_or(def_bw)))
}
pub(super) fn policy_shape_key(tpl: &str, vcpu: u32, mem: u32) -> String {
    format!("{tpl}:{vcpu}:{mem}")
}
pub(super) fn is_transient_error(err: &CliError) -> bool {
    let ok_b = |b: &str| {
        serde_json::from_str::<Value>(b)
            .ok()?
            .get("retryable")?
            .as_bool()
    };
    let r = |s: &u16| matches!(s, 408 | 429 | 500..=599);
    let is_api =
        matches!(err, CliError::Api { status, body } if r(status) && ok_b(body) != Some(false));
    matches!(err, CliError::Transport(_)) || is_api
}
type ReqFn<'a> = &'a mut dyn FnMut() -> RequestBuilder;
type ValVec = Vec<Value>;
impl RebuildCtx<'_> {
    pub(super) async fn retry(&self, dl: Option<GetDl<'_>>, mk: ReqFn<'_>) -> Res<String> {
        for attempt in 0..=TRANSIENT_RETRIES {
            self.check_interrupted()?;
            let res = match dl {
                Some(dt) => send_dl(self, mk(), dt).await,
                None => self.client.send(mk()).await,
            };
            match res {
                Ok(raw) => return Ok(raw),
                Err(e) if attempt < TRANSIENT_RETRIES && is_transient_error(&e) => {
                    let wait = match dl {
                        Some((d, t)) => BUILD_POLL.min(rem_dl(d, t)?),
                        None => BUILD_POLL,
                    };
                    self.sleep(wait).await?;
                }
                Err(e) => return Err(e),
            }
        }
        unreachable!()
    }
    pub(super) async fn admin_get<T: DeserializeOwned>(&self, p: &str) -> Res<T> {
        let u = self.client.admin_url(p);
        let raw = self.retry(None, &mut || self.client.http.get(&u)).await?;
        decode(&raw, p)
    }
    pub(super) async fn get_dl<T: DeserializeOwned>(&self, p: &str, dt: GetDl<'_>) -> Res<T> {
        let u = self.client.admin_url(p);
        let mut mk = || self.client.http.get(&u);
        let raw = self.retry(Some(dt), &mut mk).await?;
        decode(&raw, p)
    }
    pub(super) async fn put_1<B: Serialize, T: DeserializeOwned>(&self, p: &str, b: &B) -> Res<T> {
        self.check_interrupted()?;
        self.reconfirm_cluster().await?;
        let req = self.client.http.put(self.client.admin_url(p)).json(b);
        let raw = self.client.send(req).await?;
        decode(&raw, p)
    }
    pub(super) async fn put<B: Serialize, T: DeserializeOwned>(&self, p: &str, b: &B) -> Res<T> {
        self.reconfirm_cluster().await?;
        let u = self.client.admin_url(p);
        let mut mk = || self.client.http.put(&u).json(b);
        let raw = self.retry(None, &mut mk).await?;
        decode(&raw, p)
    }
    pub(super) async fn admin_retire_pool(&self, id: Uuid) -> Res<()> {
        self.reconfirm_cluster().await?;
        let u = warm_pool_retire_url(&self.client.base_url, id);
        match self.retry(None, &mut || self.client.http.post(&u)).await {
            Ok(_) | Err(CliError::Api { status: 404, .. }) => Ok(()),
            Err(e) => Err(e),
        }
    }
}
pub(super) fn retention_floor(rels: RelRows<'_>, tpl: &str, (inc, cand): HashPair) -> u32 {
    let req: BTreeSet<_> = inc.into_iter().chain(cand).collect();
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
pub(super) fn check_pol_rev(st: &UpgradeState, k: &str, live: Option<&str>) -> Res<()> {
    let rb = &st.rebuild;
    if rb.temp_policy_restores.contains_key(k)
        && let (Some(e), Some(c)) = (rb.policy_written_revisions.get(k), live)
        && c != e
    {
        return unsup!("policy {k} edited externally ({c} != {e})");
    }
    Ok(())
}
pub(super) async fn apply_guards(c: Ctx<'_>, s: &mut UpgradeState, a: GuardIn<'_>) -> Res<ValVec> {
    let (((rels, pols), (cands, floors)), mut applied) = (a, Vec::new());
    for pol in pols {
        let (sp, name) = (&pol.spec, pol.spec.template_name.as_str());
        if !sp.enabled || pol.runtime != "fc" || !c.target_templates.contains(name) {
            continue;
        }
        let key = pol.shape_key();
        check_pol_rev(s, &key, Some(&pol.updated_at))?;
        let prev = floors.get(&key).copied().unwrap_or(0);
        let inc = prior_latest_for(s, name).map(|p| p.content_hash);
        let req = retention_floor(rels, name, (inc, cands.get(name).copied())).max(prev);
        floors.insert(key.clone(), req.max(sp.retain_releases));
        if sp.retain_releases >= req {
            continue;
        }
        if !c.args.dry_run {
            c.check_interrupted()?;
            c.stash_policy(s, key.clone(), sp.clone())?;
            let mut g = sp.clone();
            g.retain_releases = req;
            let up: WireWarmPoolPolicy = c.put(POL_P, &g.to_restore_request()).await?;
            let revs = &mut s.rebuild.policy_written_revisions;
            revs.insert(key, up.updated_at);
            c.save_state(s)?;
        }
        applied.push(json!({ "template_name": name, "vcpu": sp.vcpu, "memory_mib": sp.memory_mib, "previous_retain_releases": sp.retain_releases, "guarded_retain_releases": req }));
    }
    Ok(applied)
}
pub(super) async fn restore_policies(ctx: Ctx<'_>, st: &mut UpgradeState, ok: bool) -> Res<()> {
    let pj = &st.pending_build_jobs;
    let active = pj.iter().any(|j| !j.drill && j.terminal_state.is_none());
    let revert = !ok && !st.rebuild.pending_latest_rollbacks.is_empty();
    let restore = !st.rebuild.temp_policy_restores.is_empty() && !active;
    if !revert && !restore {
        if !ok && !active && !st.rebuild.seed_barriers.is_empty() {
            st.rebuild.seed_barriers.clear();
            ctx.save_state(st)?;
        }
        return Ok(());
    }
    let (_, shutdown) = tokio::sync::watch::channel(None);
    let ctx = &RebuildCtx { shutdown, ..*ctx };
    ctx.reconfirm_cluster().await?;
    let (mut reverted, mut failed_tpls, mut first_err) = (BTreeSet::new(), BTreeSet::new(), None);
    if revert {
        for (tpl, ent) in st.rebuild.pending_latest_rollbacks.clone() {
            match revert_latest_tag(ctx, st, (&tpl, ent)).await {
                Ok(()) => _ = reverted.insert(tpl),
                Err(e) => _ = (failed_tpls.insert(tpl), first_err.get_or_insert(e)),
            }
        }
    }
    if restore {
        if !ok {
            let mut need = BTreeSet::new();
            let vals = st.rebuild.temp_policy_restores.values();
            for p in vals.filter(|p| p.enabled) {
                let t = p.template_name.as_str();
                if !reverted.contains(t) && !failed_tpls.contains(t) {
                    need.insert(t.to_string());
                }
            }
            if !need.is_empty() {
                let rels: Vec<TemplateReleaseRow> = ctx.admin_get("/template-releases").await?;
                for r in rels.iter().filter(|r| r.is_firecracker()) {
                    let is_l = r.tags.iter().any(|t| t == "latest");
                    if need.contains(r.template_name.as_str()) && is_l {
                        touch_latest_tag(ctx, r.id).await?;
                    }
                }
            }
        }
        let lp: Vec<WireWarmPoolPolicy> = ctx.admin_get(POL_P).await?;
        for (k, p) in st.rebuild.temp_policy_restores.clone() {
            if failed_tpls.contains(p.template_name.as_str()) {
                continue;
            }
            let hit = lp.iter().find(|x| x.runtime == "fc" && x.shape_key() == k);
            check_pol_rev(st, &k, hit.map(|l| l.updated_at.as_str()))?;
            if st.rebuild.policy_written_revisions.remove(&k).is_some() {
                ctx.save_state(st)?;
            }
            if !hit.is_some_and(|l| l.spec == p) {
                let _: WireWarmPoolPolicy = ctx.put(POL_P, &p.to_restore_request()).await?;
            }
            st.rebuild.temp_policy_restores.remove(&k);
            ctx.save_state(st)?;
        }
        if !ok && failed_tpls.is_empty() {
            st.rebuild.seed_barriers.clear();
            ctx.save_state(st)?;
        }
    }
    first_err.map_or(Ok(()), Err)
}
