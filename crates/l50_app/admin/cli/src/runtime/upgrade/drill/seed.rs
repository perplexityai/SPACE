//! Ephemeral `seed` build lifecycle, incumbent warm-pool ordering guards, and release cleanup.

use std::{cmp::Reverse, collections::BTreeMap, collections::BTreeSet, time::Duration};

use super::super::build_runner::{
    BuildEnvelope, BuildRunnerContext, extract_conflict_job_id, probe_key_conflict,
};
use super::super::guards::{
    GUARD_TAG_PREFIX, TemplateReleaseRow, api_error as api_err, error_is_retryable_conflict,
    extract_twin_original_release_id,
};
use super::super::records::{SavedWarmPoolPolicy, WireWarmPoolPolicy as RawWirePol};
use super::super::{UpgradePolicy, decode, interpret_response};
use super::support::{
    drill_post, idem_is_fresh, is_definitive_reject, is_retryable, is_transient_error, rem_timeout,
    send_ignore_404, send_raw_dl, sleep_dl,
};
use super::{AdminClient, CliError, DrillCtx, Res, check_no_default_twin_shadow, fail};
use crate::admin_client::{WarmPoolConfigOwner as WarmPoolOwner, warm_pool_retire_url};
use jiff::Timestamp;
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_template_model::{BuildRunId, SystemTemplate, TemplateBuildJobState as BuildState};
use reqwest::{StatusCode, header::HeaderValue};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::time::Instant;
use uuid::Uuid;
#[derive(Deserialize)]
struct RawPol {
    runtime: String,
    #[serde(flatten)]
    wire: RawWirePol,
}
#[derive(Clone, Debug, Deserialize)]
#[serde(try_from = "RawPol")]
pub(super) struct WireWarmPoolPolicy {
    pub(super) runtime: String,
    pub(super) spec: SavedWarmPoolPolicy,
}
impl TryFrom<RawPol> for WireWarmPoolPolicy {
    type Error = CliError;
    fn try_from(r: RawPol) -> Res<Self> {
        let (runtime, spec) = (r.runtime, r.wire.into_saved()?);
        Ok(Self { runtime, spec })
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(in crate::runtime::upgrade) struct PendingDrillSeedBuild {
    pub(super) idempotency_key: String,
    pub(super) environment: EnvironmentReference,
    #[serde(default)]
    pub(super) job_id: Option<String>,
    #[serde(default)]
    pub(super) before_release_ids: Option<Vec<Uuid>>,
}
impl PendingDrillSeedBuild {
    pub(super) fn new(ik: String, env: EnvironmentReference, br: Option<Vec<Uuid>>) -> Self {
        Self {
            idempotency_key: ik,
            environment: env,
            job_id: None,
            before_release_ids: br,
        }
    }
    pub(super) fn can_resume(&self) -> bool {
        self.job_id.is_some() || idem_is_fresh(&self.idempotency_key)
    }
}
pub(super) fn normalize_digest(v: &str) -> String {
    let t = v.trim();
    t.strip_prefix("sha256:").unwrap_or(t).to_ascii_lowercase()
}
fn has_user_tags(row: &TemplateReleaseRow, owned: &[(Uuid, String)]) -> bool {
    let nhash = normalize_digest(&row.raw_hash);
    let usr = |t: &&String| !owned.iter().any(|(id, ot)| *id == row.id && ot == *t);
    row.tags.iter().filter(usr).any(|t| {
        let n = normalize_digest(t);
        !n.is_empty() && n != nhash
    })
}
type RelRow = TemplateReleaseRow;
type SavedPol = SavedWarmPoolPolicy;
type WirePol = WireWarmPoolPolicy;
type Ctx<'a> = DrillCtx<'a>;
type OwnedTags<'a> = &'a [(Uuid, String)];
type IncIn<'a> = (&'a [RelRow], &'a [Uuid], &'a [SavedPol], OwnedTags<'a>);
pub(super) fn incumbents((rs, ex, ps, owned): IncIn<'_>) -> Vec<(Uuid, u32)> {
    let mut groups: BTreeMap<String, Vec<&RelRow>> = BTreeMap::new();
    for r in rs {
        if r.template_name.as_str() == "seed" && r.is_firecracker() && !ex.contains(&r.id) {
            let h = normalize_digest(&r.raw_hash);
            groups.entry(h).or_default().push(r);
        }
    }
    let ts_of = |r: &RelRow| r.created_at.unwrap_or(Timestamp::MIN);
    let mut tiers: Vec<u32> = ps.iter().map(|p| p.retain_releases).collect();
    tiers.sort_unstable();
    tiers.dedup();
    let mut grps = Vec::new();
    for rows in groups.into_values() {
        let key = |r: &&&RelRow| (!has_user_tags(r, owned), ts_of(r), r.id);
        let Some(&orig) = rows.iter().min_by_key(key) else {
            continue;
        };
        let tagged = rows.iter().any(|r| has_user_tags(r, owned));
        let ord = (ts_of(orig), orig.id);
        let lb = rows.iter().map(|r| (ts_of(r), r.id)).min().unwrap_or(ord);
        let ub = (!tagged && rows.iter().all(|r| r.created_at.is_some()))
            .then(|| rows.iter().map(|r| (ts_of(r), r.id)).max().unwrap_or(lb));
        grps.push((orig.id, ord, lb, ub));
    }
    let mut out = Vec::new();
    for &(id, ord, _, ub) in &grps {
        let dom = ub.map_or(0, |u| grps.iter().filter(|g| g.0 != id && g.2 > u).count());
        let min_r = u32::try_from(dom).unwrap_or(u32::MAX).saturating_add(1);
        if let Some(t) = tiers.iter().copied().find(|&t| t >= min_r) {
            out.push((id, t, ord));
        }
    }
    // Tag wider-window incumbents first so rank-1 incumbents get the newest `NOW()`.
    out.sort_by_key(|&(id, rank, ord)| (Reverse(rank), ord, id));
    out.into_iter().map(|(id, rank, _)| (id, rank)).collect()
}
async fn put_guard_tag(c: &AdminClient, rid: Uuid, t: &str, dl: Option<Instant>) -> Res<Value> {
    let p = format!("/template-releases/{rid}/tag");
    decode(&c.put_raw(&p, &json!({ "tag": t }), dl).await?, &p)
}
async fn put_incumbent_guard_tags(ctx: &mut Ctx<'_>, ids: &[Uuid], dl: Option<Instant>) -> Res {
    let find_t = |ts: &[(Uuid, String)], rid: Uuid| {
        let ok = |(i, t): &&(Uuid, String)| *i == rid && t.starts_with(GUARD_TAG_PREFIX);
        ts.iter().find(ok).map(|(_, t)| t.clone())
    };
    for (idx, &id) in ids.iter().enumerate() {
        if idx > 0 {
            sleep_dl(Duration::from_millis(2), dl).await?;
        }
        let low = Uuid::now_v7().as_u128() & 0xffff_ffff_ffff;
        let tag = find_t(&ctx.state.drill.temp_retain_tags, id)
            .unwrap_or_else(|| format!("{GUARD_TAG_PREFIX}{low:012x}"));
        let pair = (id, tag.clone());
        let had = ctx.state.drill.temp_retain_tags.contains(&pair);
        if !had {
            ctx.state.drill.temp_retain_tags.push(pair.clone());
            ctx.save()?;
        }
        if let Err(e) = put_guard_tag(ctx.client, id, &tag, dl).await {
            let orig = match &e {
                CliError::Api { status: 409, body } => extract_twin_original_release_id(body),
                _ => None,
            };
            let Some(orig) = orig else { return Err(e) };
            let ot = find_t(&ctx.state.drill.temp_retain_tags, orig).unwrap_or(tag);
            let tags = &mut ctx.state.drill.temp_retain_tags;
            tags.retain(|x| had || orig == id || x != &pair);
            let op = (orig, ot.clone());
            tags.extend((!tags.contains(&op)).then_some(op));
            ctx.save()?;
            let _ = put_guard_tag(ctx.client, orig, &ot, dl).await?;
        }
    }
    Ok(())
}
type PolPair<'a> = (&'a SavedPol, &'a [SavedPol]);
type PolSt<'a> = (Option<&'a WirePol>, bool);
pub(super) fn seed_pol_state<'a>(live: &'a [WirePol], (b, wr): PolPair<'_>) -> PolSt<'a> {
    let cur = live.iter().find(|w| {
        let same_sh = (w.spec.vcpu, w.spec.memory_mib) == (b.vcpu, b.memory_mib);
        w.runtime == "fc" && w.spec.template_name.as_str() == "seed" && same_sh
    });
    let mine = cur.is_some_and(|w| w.spec == *b || wr.contains(&w.spec));
    (cur, !mine)
}
async fn put_pol(ctx: &mut Ctx<'_>, (b, pol): (&SavedPol, &SavedPol), dl: Option<Instant>) -> Res {
    let live: Vec<WirePol> = ctx.client.admin_get_dl("/warm-pool-policies", dl).await?;
    let (_, drifted) = seed_pol_state(&live, (b, &ctx.state.drill.seed_policy_written));
    let (v, sh) = (pol.vcpu, (pol.vcpu, pol.memory_mib));
    ensure_drill!(!drifted, "seed policy ({v} vcpu) changed externally");
    if !ctx.state.drill.seed_policy_written.contains(pol) {
        ctx.state.drill.seed_policy_written.push(pol.clone());
        ctx.save()?;
    }
    let (c, req) = (ctx.client, pol.to_upsert_body());
    c.put_pol("/warm-pool-policies", &req, dl).await?;
    let written = &mut ctx.state.drill.seed_policy_written;
    let n0 = written.len();
    written.retain(|w| (w.vcpu, w.memory_mib) != sh || w == pol);
    (written.len() != n0).then(|| ctx.save()).transpose()?;
    Ok(())
}
async fn clamp_pols(ctx: &mut Ctx<'_>, dl: Instant, f: impl Fn(&SavedPol) -> (bool, u32)) -> Res {
    for base in ctx.state.drill.seed_policy_restores.clone() {
        let mut pol = base.clone();
        (pol.enabled, pol.retain_releases) = f(&base);
        if pol.enabled && pol.max_ready_slots > 0 {
            pol.refill_per_tick = pol.refill_per_tick.min(1);
            pol.max_warming_slots = pol.max_warming_slots.min(1);
        }
        put_pol(ctx, (&base, &pol), Some(dl)).await?;
    }
    Ok(())
}
async fn exclude_ephemeral(ctx: &mut Ctx<'_>, rels: &[RelRow], dl: Instant) -> Res {
    if ctx.state.drill.seed_policy_restores.is_empty() {
        return Ok(());
    }
    let d = &ctx.state.drill;
    let (ex, ps) = (&d.ephemeral_release_ids, &d.seed_policy_restores);
    let guarded = incumbents((rels, ex, ps, &d.temp_retain_tags));
    let ids: Vec<Uuid> = guarded.iter().map(|&(id, _)| id).collect();
    put_incumbent_guard_tags(ctx, &ids, Some(dl)).await?;
    clamp_pols(ctx, dl, |b| {
        let keep = |&&(_, r): &&(Uuid, u32)| r <= b.retain_releases;
        let prot = u32::try_from(guarded.iter().filter(keep).count()).unwrap_or(u32::MAX);
        (prot > 0, prot.max(1))
    })
    .await
}
async fn widen_seed_policies_for_build(ctx: &mut Ctx<'_>, dl: Instant) -> Res {
    let c = ctx.client;
    let live: Vec<WirePol> = c.admin_get_dl("/warm-pool-policies", Some(dl)).await?;
    let prev = ctx.state.drill.seed_policy_restores.len();
    for w in live {
        let (p, sh) = (&w.spec, (w.spec.vcpu, w.spec.memory_mib));
        let restores = &mut ctx.state.drill.seed_policy_restores;
        let is_seed = w.runtime == "fc" && p.template_name.as_str() == "seed" && p.enabled;
        let dup = restores.iter().any(|s| (s.vcpu, s.memory_mib) == sh);
        if is_seed && p.retain_releases > 0 && !dup {
            restores.push(w.spec);
        }
    }
    if ctx.state.drill.seed_policy_restores.len() != prev {
        ctx.save()?;
    }
    let n_eph = u32::try_from(ctx.state.drill.ephemeral_release_ids.len()).unwrap_or(u32::MAX);
    let extra = n_eph.saturating_add(1);
    clamp_pols(ctx, dl, |b| (true, b.retain_releases.saturating_add(extra))).await
}
pub(super) enum EphDelErr {
    Blocked(String),
    UntaggedAdopted(String),
    TagAdopted(String),
}
impl EphDelErr {
    pub(super) fn into_parts(self) -> (bool, bool, String) {
        match self {
            Self::Blocked(m) => (false, false, m),
            Self::UntaggedAdopted(m) => (true, false, m),
            Self::TagAdopted(m) => (true, true, m),
        }
    }
}
pub(super) async fn delete_ephemeral_release(ctx: &mut Ctx<'_>, id: Uuid) -> Result<(), EphDelErr> {
    let (poll, dl) = (ctx.poll(), Instant::now() + ctx.op_timeout());
    let p_rels = "/template-releases";
    let (url, mut excluded) = (ctx.client.admin_url(format!("{p_rels}/{id}")), false);
    let step = |r: Res, msg: &mut String| match r {
        Ok(()) => Ok(true),
        Err(e) if is_definitive_reject(&e) || matches!(e, CliError::StateFile(_)) => {
            Err(EphDelErr::Blocked(e.to_string()))
        }
        Err(CliError::Unsupported(m)) if !m.contains("timed out") => Err(EphDelErr::Blocked(m)),
        Err(e) => {
            msg.push_str(&format!(" ({e})"));
            Ok(false)
        }
    };
    loop {
        let get: Res<Vec<RelRow>> = ctx.client.admin_get_dl(p_rels, Some(dl)).await;
        let last = match get {
            Ok(rs) => {
                let Some(rel) = rs.iter().find(|r| r.id == id) else {
                    return Ok(());
                };
                if has_user_tags(rel, &ctx.state.drill.temp_retain_tags) {
                    let m = format!("release {id} has non-drill tags {:?}", rel.tags);
                    return Err(EphDelErr::TagAdopted(m));
                }
                if rel
                    .warm_pools
                    .iter()
                    .any(|w| w.managed_by == WarmPoolOwner::Manual)
                {
                    let m = format!("release {id} has manual warm pool");
                    return Err(EphDelErr::UntaggedAdopted(m));
                }
                match send_raw_dl(ctx.client.http.delete(&url), Some(dl)).await {
                    Ok((st, _)) if st.is_success() || st == StatusCode::NOT_FOUND => return Ok(()),
                    Ok((StatusCode::CONFLICT, text)) => {
                        let m409 = format!("HTTP 409: {text}");
                        if text.contains("tagged") || text.contains("other spelling") {
                            return Err(EphDelErr::TagAdopted(m409));
                        }
                        if text.contains("twins") {
                            return Err(EphDelErr::UntaggedAdopted(m409));
                        }
                        let mut msg = m409;
                        for p in &rel.warm_pools {
                            if p.enabled || p.target_ready_slots > 0 {
                                let u = warm_pool_retire_url(&ctx.client.base_url, p.id);
                                let r = send_ignore_404(ctx.client.http.post(u), Some(dl)).await;
                                let _ = step(r, &mut msg)?;
                            }
                        }
                        if (!rel.warm_pools.is_empty() || text.contains("warm")) && !excluded {
                            excluded = step(exclude_ephemeral(ctx, &rs, dl).await, &mut msg)?;
                        }
                        msg
                    }
                    Ok((st, t)) if is_retryable(st) => format!("HTTP {}: {t}", st.as_u16()),
                    Ok((st, t)) => {
                        let m = format!("HTTP {}: {t}", st.as_u16());
                        return Err(EphDelErr::Blocked(m));
                    }
                    Err(e) => e.to_string(),
                }
            }
            Err(e) if is_definitive_reject(&e) => return Err(EphDelErr::Blocked(e.to_string())),
            Err(e) => e.to_string(),
        };
        sleep_dl(poll, Some(dl))
            .await
            .map_err(|_| EphDelErr::Blocked(last))?;
    }
}
fn is_active_build(j: &BuildEnvelope) -> bool {
    use BuildState::{Pending, Running, Unspecified};
    matches!(j.state, None | Some(Unspecified | Pending | Running))
}
async fn fetch_seed_builds(c: &AdminClient, dl: Option<Instant>) -> Res<Vec<BuildEnvelope>> {
    match c.admin_get_dl("/templates/seed/builds?limit=50", dl).await {
        Ok(v) => Ok(v),
        Err(CliError::Api { status: 404, .. }) => Ok(Vec::new()),
        Err(e) => Err(e),
    }
}
async fn clear_unsubmitted_seed_key(ctx: &mut Ctx<'_>, ik: &str, dl: Instant) -> Res<bool> {
    let bad = |_| CliError::Argument("invalid seed key".into());
    let hdr = HeaderValue::from_str(ik).map_err(bad)?;
    let sdl = std::time::Instant::now() + rem_timeout(Some(dl))?;
    let probe_ctx = BuildRunnerContext {
        client: ctx.client,
        store: ctx.store,
        deadline: sdl,
        poll_interval: ctx.poll(),
        dry_run: ctx.args.dry_run,
    };
    if !idem_is_fresh(ik) || probe_key_conflict(&probe_ctx, Some(ctx.poll()), &hdr).await? {
        return Ok(false);
    }
    ctx.state.drill.pending_seed_build = None;
    ctx.save().map(|()| true)
}
type SeedOut = (String, usize);
pub(super) async fn build_seed(ctx: &mut Ctx<'_>, pol: &UpgradePolicy) -> Res<SeedOut> {
    let env = ctx.args.environment;
    let dl = Instant::now() + ctx.args.build_timeout;
    let p0 = ctx.state.drill.pending_seed_build.as_ref();
    if let Some(other) = p0.filter(|p| p.environment != env) {
        return fail(format!(
            "pending seed build for {} must be settled or cleared before building for {env}",
            other.environment
        ));
    }
    if let Some(p) = p0.filter(|p| p.environment == env && p.job_id.is_none()) {
        let (ik, fresh) = (p.idempotency_key.clone(), idem_is_fresh(&p.idempotency_key));
        ensure_drill!(fresh, "pending seed key expired; pass --clear-pending");
        let _ = clear_unsubmitted_seed_key(ctx, &ik, dl).await?;
    }
    let c = ctx.client;
    let before: Vec<RelRow> = c.admin_get_dl("/template-releases", Some(dl)).await?;
    let live_ids: BTreeSet<Uuid> = before.iter().map(|r| r.id).collect();
    let p1 = ctx.state.drill.pending_seed_build.as_ref();
    let ps = p1.filter(|p| p.environment == env);
    let br = ps.and_then(|p| p.before_release_ids.as_ref());
    let base_ids = br.map_or_else(|| live_ids.clone(), |v| v.iter().copied().collect());
    let j_str = ps.and_then(|p| p.job_id.as_deref());
    let (resumed_id, reuse_pending) = (j_str.and_then(|s| s.parse().ok()), ps.is_some());
    if !reuse_pending {
        let jobs = fetch_seed_builds(ctx.client, Some(dl)).await?;
        let idle = !jobs.iter().any(is_active_build);
        ensure_drill!(idle, "another seed build is active; retry");
    }
    widen_seed_policies_for_build(ctx, dl).await?;
    let ms = if ctx.state.drill.seed_policy_restores.is_empty() {
        u64::MAX
    } else {
        500
    };
    let poll = ctx.poll().min(Duration::from_millis(ms));
    let id = match resumed_id {
        Some(id) => id,
        None => {
            if !reuse_pending {
                let ik = Uuid::now_v7().to_string();
                let pb = PendingDrillSeedBuild::new(ik, env, Some(live_ids.into_iter().collect()));
                ctx.state.drill.pending_seed_build = Some(pb);
                ctx.save()?;
            }
            let r = post_seed_key(ctx, (poll, dl, false, !reuse_pending)).await?;
            r.expect("job")
        }
    };
    let st = wait_seed_build((ctx.client, poll, dl), id).await?;
    let Some((hash, twins)) = finish_seed(ctx, (id, st, &base_ids, true, dl)).await? else {
        return fail("missing seed release");
    };
    let tpl = format!("seed@sha256:{}", normalize_digest(&hash));
    check_no_default_twin_shadow(&tpl, twins, pol, env)?;
    Ok((tpl, twins))
}
type WaitCfg<'a> = (&'a AdminClient, Duration, Instant);
async fn wait_seed_build((c, poll, dl): WaitCfg<'_>, id: BuildRunId) -> Res<BuildEnvelope> {
    let url = c.admin_url(format!("/templates/seed/builds/{id}"));
    loop {
        match send_raw_dl(c.http.get(&url), Some(dl)).await {
            Ok((st, _)) if is_retryable(st) => {}
            Ok((st, body)) => {
                let env: BuildEnvelope = decode(&interpret_response(st, &body)?, "seed build")?;
                if !matches!(env.state, Some(BuildState::Pending | BuildState::Running)) {
                    return Ok(env);
                }
            }
            Err(e) if is_transient_error(&e) && Instant::now() < dl => {}
            Err(_) if Instant::now() >= dl => return fail(format!("seed build {id} timed out")),
            Err(e) => return Err(e),
        }
        let to = |_| CliError::Unsupported(format!("seed build {id} timed out"));
        sleep_dl(poll, Some(dl)).await.map_err(to)?;
    }
}
type SeedKeyCfg = (Duration, Instant, bool, bool);
async fn post_seed_key(ctx: &mut Ctx<'_>, c: SeedKeyCfg) -> Res<Option<BuildRunId>> {
    let (poll, dl, replay, clr) = c;
    let p = ctx.state.drill.pending_seed_build.clone().expect("pending");
    let body =
        json!({ "environment": p.environment, "base": null, "force": true, "publish_tags": [] });
    let (mut amb, mut n, ik) = (false, 0usize, p.idempotency_key.as_str());
    let req = ("/system-templates/seed/builds", Some(ik), Some(&body));
    let r: Res<Option<BuildRunId>> = loop {
        let (st, raw) = match drill_post(ctx.client, req, Some(dl), &mut amb).await {
            Ok(v) => v,
            Err(e) => break Err(e),
        };
        if st.is_success() {
            amb = true;
            let job: BuildEnvelope = decode(&raw, "seed build")?;
            ensure_drill!(job.template_name == Some(SystemTemplate::Seed), "not seed");
            break Ok(Some(job.job_id));
        }
        if st == StatusCode::CONFLICT {
            amb = true;
            if error_is_retryable_conflict(&raw) && (replay || n < 4) {
                n += 1;
                sleep_dl(poll, Some(dl)).await?;
                continue;
            }
            // Non-retryable 409 (e.g. OutcomeUnknown) may carry details.job_id;
            // replay only uses it during cleanup to check terminal state and
            // reclaim ephemeral releases, never as proof of target environment.
            break if replay {
                Ok(extract_conflict_job_id(&raw))
            } else {
                Err(api_err(409, raw))
            };
        }
        if replay && st == StatusCode::NOT_FOUND {
            ctx.state.drill.pending_seed_build = None;
            return ctx.save().map(|()| None);
        }
        break interpret_response(st, &raw).map(|_| None);
    };
    if r.is_err() && !amb && clr {
        _ = (ctx.state.drill.pending_seed_build = None, ctx.save()?);
    }
    let id = r?;
    if let (Some(jid), Some(cur)) = (id, ctx.state.drill.pending_seed_build.as_mut()) {
        _ = (cur.job_id = Some(jid.to_string()), ctx.save()?);
    }
    Ok(id)
}
type RecArgs<'a> = (&'a str, &'a BTreeSet<Uuid>, bool, bool, Instant);
async fn record_seed(ctx: &mut Ctx<'_>, (h, base, req, ok_pub, dl): RecArgs<'_>) -> Res<usize> {
    let c = ctx.client;
    let after: Vec<RelRow> = c.admin_get_dl("/template-releases", Some(dl)).await?;
    let bare = normalize_digest(h);
    let eph = &ctx.state.drill.ephemeral_release_ids;
    let owned = &ctx.state.drill.temp_retain_tags;
    let hit = |r: &&RelRow| {
        let seed_fc = r.template_name.as_str() == "seed" && r.is_firecracker();
        seed_fc && normalize_digest(&r.raw_hash) == bare
    };
    let m: Vec<_> = after.iter().filter(hit).collect();
    if m.is_empty() && req {
        return Err(CliError::Decode(format!("seed sha256:{bare} missing")));
    }
    let new_r =
        |r: &&&RelRow| !has_user_tags(r, owned) && (!base.contains(&r.id) || eph.contains(&r.id));
    let cands: Vec<Uuid> = m.iter().filter(new_r).map(|r| r.id).collect();
    match cands.as_slice() {
        [] => {}
        [only] if ok_pub => {
            let ids = &mut ctx.state.drill.ephemeral_release_ids;
            ids.extend((!ids.contains(only)).then_some(*only));
        }
        _ if !req && ctx.allow_clear => ctx.cleared_pending = true,
        _ => {
            let msg = format!("ambiguous seed releases for sha256:{bare}: {cands:?}");
            return Err(CliError::Decode(msg));
        }
    }
    Ok(m.len())
}
type FinishArgs<'a> = (BuildRunId, BuildEnvelope, &'a BTreeSet<Uuid>, bool, Instant);
async fn finish_seed(ctx: &mut Ctx<'_>, a: FinishArgs<'_>) -> Res<Option<(String, usize)>> {
    let (job, st, base, req, dl) = a;
    let clear = |c: &mut Ctx<'_>| (c.state.drill.pending_seed_build = None, c.save()).1;
    let state = st.state.unwrap_or(BuildState::Unspecified);
    match state {
        BuildState::Succeeded => {
            let Some(h) = st.content_hash.map(|h| h.to_string()) else {
                return (
                    clear(ctx)?,
                    Err(CliError::Decode("seed build omitted content_hash".into())),
                )
                    .1;
            };
            let twins = record_seed(ctx, (&h, base, req, true, dl)).await?;
            clear(ctx).map(|()| Some((h, twins)))
        }
        BuildState::Failed | BuildState::PublishFailed => {
            let chk = match (&state, st.content_hash.as_ref()) {
                (BuildState::PublishFailed, Some(h)) => {
                    record_seed(ctx, (&h.to_string(), base, false, false, dl)).await
                }
                _ => Ok(0),
            };
            chk.is_ok().then(|| clear(ctx)).transpose()?;
            if !req {
                return chk.map(|_| None);
            }
            let (job_id, content_hash) = (job.to_string(), st.content_hash);
            let error = st.error.unwrap_or_else(|| "no error detail".into());
            Err(CliError::Build {
                job_id,
                state,
                content_hash,
                error,
            })
        }
        _ if req => Err(CliError::Decode("seed build non-terminal".into())),
        _ => fail(format!("prior untagged seed build {job} is still running")),
    }
}
pub(super) async fn settle_pending_seed_build(ctx: &mut Ctx<'_>) -> Res {
    let Some(p) = ctx.state.drill.pending_seed_build.clone() else {
        return Ok(());
    };
    let has_b = p.before_release_ids.is_some();
    let dl_t = Instant::now() + ctx.op_timeout();
    let base: BTreeSet<_> = p.before_release_ids.into_iter().flatten().collect();
    let mut j_opt = p.job_id.as_deref().and_then(|s| s.parse().ok());
    if j_opt.is_none() {
        if clear_unsubmitted_seed_key(ctx, &p.idempotency_key, dl_t).await? {
            return Ok(());
        }
        if idem_is_fresh(&p.idempotency_key) {
            j_opt = post_seed_key(ctx, (ctx.poll(), dl_t, true, false)).await?;
            if ctx.state.drill.pending_seed_build.is_none() {
                return Ok(());
            }
        }
    }
    if let Some(job_id) = j_opt.filter(|_| has_b) {
        let bp = format!("/templates/seed/builds/{job_id}");
        let st: BuildEnvelope = match ctx.client.admin_get_dl(&bp, Some(dl_t)).await {
            Ok(st) => st,
            Err(CliError::Api { status: 404, .. }) if ctx.allow_clear => {
                (ctx.state.drill.pending_seed_build, ctx.cleared_pending) = (None, true);
                return ctx.save();
            }
            Err(e) => return Err(e),
        };
        let out = finish_seed(ctx, (job_id, st, &base, false, dl_t)).await;
        return out.map(|_| ());
    }
    let jobs = fetch_seed_builds(ctx.client, Some(dl_t)).await?;
    if let Some(a) = jobs.iter().find(|j| is_active_build(j)) {
        let jid = a.job_id;
        return fail(format!("prior untagged seed build {jid} is still running"));
    }
    if ctx.allow_clear {
        (ctx.state.drill.pending_seed_build, ctx.cleared_pending) = (None, true);
        return ctx.save();
    }
    fail("pending seed build is unresolved; pass --clear-pending")
}
