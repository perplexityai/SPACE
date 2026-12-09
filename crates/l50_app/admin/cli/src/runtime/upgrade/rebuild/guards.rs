//! Admin API retry helpers, retention floors, and policy guards/restoration.
use super::*;
use {crate::admin_client::warm_pool_retire_url, serde::de::DeserializeOwned as De};
use {jiff::Timestamp, pplx_space_execution_spec::DiskIoLimits, reqwest::RequestBuilder};
pub(super) const TRANSIENT_RETRIES: usize = 3;
pub(super) const POL_P: &str = "/warm-pool-policies";
type HashPair = (Option<ContentHash>, Option<ContentHash>);
type CandMap<'a> = &'a BTreeMap<String, ContentHash>;
type CandFl<'a> = (CandMap<'a>, &'a mut BTreeMap<String, u32>);
type GuardIn<'a> = ((RelRows<'a>, &'a mut [WireWarmPoolPolicy]), CandFl<'a>);
pub(super) type GetDl<'a> = (Instant, &'a dyn Fn() -> String);
pub(super) type OptDl<'a> = Option<GetDl<'a>>;
pub(super) type PolPair = (SavedWarmPoolPolicy, SavedWarmPoolPolicy);
pub(super) type PolWrite<'a> = (String, PolPair, OptDl<'a>);
pub(super) type WPol = WireWarmPoolPolicy;
#[derive(Deserialize)]
struct RawWPol {
    #[serde(default)]
    runtime: String,
    updated_at: String,
    #[serde(flatten)]
    wire: crate::runtime::upgrade::records::WireWarmPoolPolicy,
}
#[derive(Clone, Debug, Deserialize)]
#[serde(try_from = "RawWPol")]
pub(super) struct WireWarmPoolPolicy {
    pub(super) runtime: String,
    pub(super) updated_at: String,
    pub(super) spec: SavedWarmPoolPolicy,
}
impl TryFrom<RawWPol> for WireWarmPoolPolicy {
    type Error = String;
    fn try_from(r: RawWPol) -> Result<Self, String> {
        let (runtime, updated_at) = (r.runtime, r.updated_at);
        let spec = r.wire.into_saved().map_err(|e| e.to_string())?;
        Ok(Self {
            runtime,
            updated_at,
            spec,
        })
    }
}
impl WireWarmPoolPolicy {
    pub(super) fn matches_fc(&self, tpl: &str, v: u32, m: u32) -> bool {
        let s = &self.spec;
        self.runtime == "fc" && (s.template_name.as_str(), s.vcpu, s.memory_mib) == (tpl, v, m)
    }
    pub(super) fn shape_key(&self) -> String {
        let s = &self.spec;
        format!("{}:{}:{}", s.template_name, s.vcpu, s.memory_mib)
    }
}
pub(super) fn pool_matches_unencrypted(p: &PoolCfg, k: (Uuid, u32, u32)) -> bool {
    !p.encryptable && (p.template_release_id, p.vcpu, p.memory_mib) == k
}
pub(super) fn default_disk_io() -> (u64, u64) {
    let d = DiskIoLimits::default();
    (d.max_operations_per_sec(), d.max_bandwidth_mib_per_sec())
}
pub(super) async fn fetch_disk_io_caps(ctx: Ctx<'_>, skip: bool) -> Res<(u64, u64)> {
    let (def_ops, def_bw) = default_disk_io();
    chk!(!skip, Ok((def_ops, def_bw)));
    let raw: Value = ctx.get_opt("/warm-pool-policy-capabilities", None).await?;
    let u = |k| raw.get("disk_io")?.get(k)?.as_u64();
    let ops = u("max_operations_per_sec").unwrap_or(def_ops);
    Ok((ops, u("max_bandwidth_mib_per_sec").unwrap_or(def_bw)))
}
pub(super) fn is_transient_error(err: &CliError) -> bool {
    let ok_b = |b: &str| {
        serde_json::from_str::<Value>(b)
            .ok()?
            .get("retryable")?
            .as_bool()
    };
    let is_api = matches!(err, CliError::Api { status: 408 | 429 | 500..=599, body } if ok_b(body) != Some(false));
    matches!(err, CliError::Transport(_)) || is_api
}
type ReqFn<'a> = &'a mut dyn FnMut() -> RequestBuilder;
type ValVec = Vec<Value>;
impl RebuildCtx<'_> {
    pub(super) async fn retry(&self, m: u8, dl: Option<GetDl<'_>>, mk: ReqFn<'_>) -> Res<String> {
        for attempt in 0..=TRANSIENT_RETRIES {
            self.check_interrupted()?;
            if m > 0 {
                Box::pin(self.reconfirm_dl(dl)).await?;
            }
            let res = match dl {
                Some(dt) => send_dl(self, mk(), dt).await,
                None => self.client.send(mk()).await,
            };
            match res {
                Ok(raw) => return Ok(raw),
                Err(CliError::Api { status: 404, .. }) if m == 2 => return Ok(String::new()),
                Err(e) if attempt < TRANSIENT_RETRIES && is_transient_error(&e) => {
                    let rem = dl.map_or(Ok(BUILD_POLL), |(d, t)| rem_dl(d, t))?;
                    self.sleep(BUILD_POLL.min(rem)).await?;
                }
                Err(e) => return Err(e),
            }
        }
        unreachable!()
    }
    pub(super) async fn get_opt<T: De>(&self, p: &str, dl: OptDl<'_>) -> Res<T> {
        let u = self.client.admin_url(p);
        let mut mk = || self.client.http.get(&u);
        decode(&self.retry(0, dl, &mut mk).await?, p)
    }
    pub(super) async fn put_1<B: Serialize, T: De>(&self, p: &str, b: &B) -> Res<T> {
        self.check_interrupted()?;
        self.reconfirm_dl(None).await?;
        let req = self.client.http.put(self.client.admin_url(p)).json(b);
        decode(&self.client.send(req).await?, p)
    }
    pub(super) async fn put_dl<B: Serialize, T: De>(&self, p: &str, b: &B, d: OptDl<'_>) -> Res<T> {
        let u = self.client.admin_url(p);
        let mut mk = || self.client.http.put(&u).json(b);
        decode(&self.retry(1, d, &mut mk).await?, p)
    }
    pub(super) async fn write_pol(&self, s: &mut UpgradeState, a: PolWrite<'_>) -> Res<WPol> {
        let (k, (r, w), d) = a;
        s.rebuild.temp_policy_restores.entry(k.clone()).or_insert(r);
        s.rebuild.pending_policy_specs.insert(k.clone(), w.clone());
        self.save_state(s)?;
        let up: WireWarmPoolPolicy = self.put_dl(POL_P, &w.to_upsert_body(), d).await?;
        s.rebuild.pending_policy_specs.remove(&k);
        let revs = &mut s.rebuild.policy_written_revisions;
        revs.insert(k, up.updated_at.clone());
        self.save_state(s)?;
        Ok(up)
    }
    pub(super) async fn retire_dl(&self, id: Uuid, dl: OptDl<'_>) -> Res<()> {
        let u = warm_pool_retire_url(&self.client.base_url, id);
        let mut mk = || self.client.http.post(&u);
        self.retry(2, dl, &mut mk).await.map(|_| ())
    }
}
pub(super) fn retention_floor(rels: RelRows<'_>, tpl: &str, (inc, cand): HashPair) -> u32 {
    let req: BTreeSet<_> = inc.into_iter().chain(cand).collect();
    chk!(!req.is_empty(), 1);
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
        let keep = !req.contains(&d) && anchor.is_none_or(|a| tag || ts >= a);
        slots = slots.saturating_add(usize::from(keep));
    }
    u32::try_from(slots).unwrap_or(u32::MAX)
}
pub(super) fn check_pol_rev(c: Ctx<'_>, st: &UpgradeState, k: &str, live: PolHit<'_>) -> Res<bool> {
    let rb = &st.rebuild;
    let Some(rest) = rb.temp_policy_restores.get(k) else {
        return Ok(false);
    };
    let wr = rb.policy_written_revisions.get(k);
    let p_sp = rb.pending_policy_specs.get(k);
    let u = live.map_or("none", |l| &l.updated_at);
    let ok_l = |l: &WPol| wr.map_or(l.spec == *rest, |e| *u == *e);
    let auto_ok = live.map_or(!rest.enabled && wr.is_none(), ok_l);
    let mp = p_sp.is_some_and(|p| live.is_some_and(|l| l.spec == *p));
    let h = if mp {
        "; pass --reconcile-policy-revisions"
    } else {
        ""
    };
    chk! { auto_ok || (c.args.reconcile_policy_revisions && mp), unsup!("policy {k} edited externally ({u}){h}") }
    Ok(p_sp.is_some())
}
type SyncPol<'a> = (&'a str, PolHit<'a>);
pub(super) async fn sync_pol_rev(c: Ctx<'_>, s: &mut UpgradeState, (k, l): SyncPol<'_>) -> Res<()> {
    if check_pol_rev(c, s, k, l)? && !c.args.dry_run {
        if let Some(w) = l.filter(|_| c.args.reconcile_policy_revisions) {
            let revs = &mut s.rebuild.policy_written_revisions;
            revs.insert(k.into(), w.updated_at.clone());
        }
        _ = (s.rebuild.pending_policy_specs.remove(k), c.save_state(s)?);
    }
    Ok(())
}
pub(super) async fn apply_guards(c: Ctx<'_>, s: &mut UpgradeState, a: GuardIn<'_>) -> Res<ValVec> {
    let (((rels, pols), (cands, floors)), mut applied) = (a, Vec::new());
    let in_t = |p: &WPol| c.scope.1.contains(p.spec.template_name.as_str());
    let want = |p: &&mut WPol| p.spec.enabled && p.runtime == "fc" && in_t(p);
    for pol in pols.iter_mut().filter(want) {
        let (sp, key) = (pol.spec.clone(), pol.shape_key());
        let name = sp.template_name.as_str();
        sync_pol_rev(c, s, (&key, Some(pol))).await?;
        let prev = floors.get(&key).copied().unwrap_or(0);
        let inc = prior_latest_for(s, name).map(|p| p.content_hash);
        let req = retention_floor(rels, name, (inc, cands.get(name).copied())).max(prev);
        floors.insert(key.clone(), req.max(sp.retain_releases));
        if sp.retain_releases < req {
            if !c.args.dry_run {
                c.check_interrupted()?;
                let mut g = sp.clone();
                g.retain_releases = req;
                *pol = c.write_pol(s, (key, (sp.clone(), g), None)).await?;
            }
            applied.push(json!({ "template_name": name, "vcpu": sp.vcpu, "memory_mib": sp.memory_mib, "previous_retain_releases": sp.retain_releases, "guarded_retain_releases": req }));
        }
    }
    Ok(applied)
}
pub(super) async fn restore_policies(ctx: Ctx<'_>, st: &mut UpgradeState, ok: bool) -> Res<()> {
    use crate::runtime::upgrade::StateFileError::ClusterMismatch;
    let is_cm = |e: &CliError| matches!(e, CliError::StateFile(ClusterMismatch { .. }));
    let (pj, keys) = (&st.pending_builds, &st.rebuild.pending_job_keys);
    let active = pj
        .iter()
        .any(|j| !j.drill && j.terminal_state.is_none() && keys.contains(&j.idempotency_key));
    let revert = !ok && !st.rebuild.pending_latest_rollbacks.is_empty();
    let restore = !st.rebuild.temp_policy_restores.is_empty() && !active;
    if !revert && !restore {
        if !ok && !active && !st.rebuild.seed_barriers.is_empty() {
            _ = (st.rebuild.seed_barriers.clear(), ctx.save_state(st)?);
        }
        return Ok(());
    }
    let (_, shutdown) = tokio::sync::watch::channel(None);
    let ctx = &RebuildCtx { shutdown, ..*ctx };
    ctx.reconfirm_dl(None).await?;
    let (mut reverted, mut failed_tpls, mut first_err) = (BTreeSet::new(), BTreeSet::new(), None);
    type FOpt<'a> = (Option<&'a mut BTreeSet<String>>, &'a mut Option<CliError>);
    let rec_err = |(f_opt, first): FOpt<'_>, t: String, e| {
        chk!(!is_cm(&e), Err(e));
        f_opt.map(|f| f.insert(t));
        first.get_or_insert(e);
        Ok(())
    };
    if revert {
        for (tpl, ent) in st.rebuild.pending_latest_rollbacks.clone() {
            match revert_latest_tag(ctx, st, (&tpl, ent)).await {
                Ok(()) => _ = reverted.insert(tpl),
                Err(e) => rec_err((Some(&mut failed_tpls), &mut first_err), tpl, e)?,
            }
        }
    }
    if restore {
        if !ok {
            let w = |p: &SavedWarmPoolPolicy| {
                let t = p.template_name.as_str();
                let ok_t = p.enabled && !reverted.contains(t) && !failed_tpls.contains(t);
                ok_t.then(|| t.to_string())
            };
            let tpr = &st.rebuild.temp_policy_restores;
            let need: BTreeSet<_> = tpr.values().filter_map(w).collect();
            if !need.is_empty() {
                let rels: Vec<RelRow> = ctx.get_opt("/template-releases", None).await?;
                for r in &rels {
                    let t = r.template_name.as_str();
                    let is_l = r.tags.iter().any(|x| x == "latest");
                    let ok_r = r.is_firecracker() && is_l && need.contains(t);
                    let req = json!({ "tag": "latest", "expected_current_release_id": r.id });
                    let tp = format!("/template-releases/{}/tag", r.id);
                    if ok_r
                        && let Err(e) = ctx.put_dl::<_, Value>(&tp, &req, None).await
                        && !matches!(e, CliError::Api { status: 412, .. })
                    {
                        rec_err((Some(&mut failed_tpls), &mut first_err), t.into(), e)?;
                    }
                }
            }
        }
        let lp: Vec<WireWarmPoolPolicy> = ctx.get_opt(POL_P, None).await?;
        ctx.reconfirm_dl(None).await?;
        for (k, p) in st.rebuild.temp_policy_restores.clone() {
            if !failed_tpls.contains(p.template_name.as_str()) {
                let hit = lp.iter().find(|x| x.runtime == "fc" && x.shape_key() == k);
                if let Err(e) = restore_one(ctx, st, (&k, &p, hit)).await {
                    rec_err((None, &mut first_err), String::new(), e)?;
                }
            }
        }
        if !ok && first_err.is_none() {
            _ = (st.rebuild.seed_barriers.clear(), ctx.save_state(st)?);
        }
    }
    first_err.map_or(Ok(()), Err)
}
type PolHit<'a> = Option<&'a WireWarmPoolPolicy>;
type RestOne<'a> = (&'a str, &'a SavedWarmPoolPolicy, PolHit<'a>);
async fn restore_one(ctx: Ctx<'_>, st: &mut UpgradeState, (k, p, hit): RestOne<'_>) -> Res<()> {
    if !(hit.is_none() && !p.enabled) && !hit.is_some_and(|l| l.spec == *p) {
        sync_pol_rev(ctx, st, (k, hit)).await?;
        let _: WireWarmPoolPolicy = ctx.put_dl(POL_P, &p.to_upsert_body(), None).await?;
    }
    st.rebuild.pending_policy_specs.remove(k);
    st.rebuild.policy_written_revisions.remove(k);
    st.rebuild.temp_policy_restores.remove(k);
    ctx.save_state(st)
}
