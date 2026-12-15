//! HTTP helpers, data-plane SSE execution, snapshot verification, and state cleanup.

use std::time::Duration;

use super::super::guards::error_is_retryable_conflict;
use super::seed::{
    WireWarmPoolPolicy, delete_ephemeral_release, seed_pol_state, settle_pending_seed_build,
};
use super::{
    AdminClient, CliError, DrillCtx, Res, decode, fail, has_drain, interpret_response, jstr,
    parse_op_ids,
};
use crate::admin_client::{http_client, is_loopback};
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64_STANDARD};
use pplx_space_admin_protocol::AdminNodeResponse;
use pplx_space_execution_spec::{EnvironmentReference, RuntimeKind};
use pplx_space_public_api::{DataPlaneProcessExitStatus, DataPlaneServerFrame, OperationState};
use reqwest::{Method, RequestBuilder, StatusCode, Url};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use tokio::time::Instant;
use uuid::Uuid;
const MAX_COMMAND_SSE_TIMEOUT: Duration = Duration::from_secs(30);
const HTTP_TIMEOUT: Duration = Duration::from_secs(30);
const RETRY_STEP: Duration = Duration::from_millis(if cfg!(test) { 5 } else { 50 });
/// `(architecture, runtime, runtime_version, kernel_version)` from `/system-template-environments`.
pub(super) type EnvSpec = (String, String, String, String);
pub(super) fn is_transient_error(err: &CliError) -> bool {
    match err {
        CliError::Transport(_) => true,
        CliError::Api { status: 409, body } => error_is_retryable_conflict(body),
        CliError::Api { status, .. } => matches!(status, 408 | 429 | 500..=599),
        _ => false,
    }
}
pub(super) fn is_definitive_reject(err: &CliError) -> bool {
    matches!(err, CliError::Api { status, .. } if matches!(status, 400 | 401 | 403 | 404 | 422))
}
pub(super) fn is_retryable(s: StatusCode) -> bool {
    s.is_server_error() || matches!(s.as_u16(), 408 | 429)
}
fn is_retryable_post(st: StatusCode, body: &str) -> (bool, bool) {
    let r409 = st == StatusCode::CONFLICT && error_is_retryable_conflict(body);
    let amb = is_retryable(st) || (st == StatusCode::CONFLICT && body.contains("reserved_at"));
    (is_retryable(st) || r409, amb)
}
fn rem_raw(d: Instant) -> Res<Duration> {
    let rem = d
        .checked_duration_since(Instant::now())
        .filter(|r| !r.is_zero());
    rem.ok_or_else(|| CliError::Unsupported("operation timed out".into()))
}
pub(super) fn rem_timeout(dl: Option<Instant>) -> Res<Duration> {
    dl.map_or(Ok(HTTP_TIMEOUT), |d| Ok(rem_raw(d)?.min(HTTP_TIMEOUT)))
}
pub(super) async fn sleep_dl(d: Duration, dl: Option<Instant>) -> Res {
    let Some(lim) = dl else {
        return (tokio::time::sleep(d).await, Ok(())).1;
    };
    let r = rem_raw(lim)?;
    tokio::time::sleep(d.min(r)).await;
    ensure_drill!(d < r, "operation timed out");
    Ok(())
}
type Stamp = (jiff::Timestamp, Instant);
async fn recv_dl(req: RequestBuilder, dl: Option<Instant>) -> Res<(StatusCode, String, Stamp)> {
    let tx = |e: reqwest::Error| CliError::Transport(e.to_string());
    let resp = req.timeout(rem_timeout(dl)?).send().await.map_err(tx)?;
    let (t0, st) = (Instant::now(), resp.status());
    let now = super::super::parse_http_date(resp.headers()).unwrap_or_else(jiff::Timestamp::now);
    let b_fut = tokio::time::timeout(rem_timeout(dl)?, resp.text()).await;
    let b_err = |_| match dl {
        Some(_) => CliError::Unsupported("operation timed out".into()),
        None => CliError::Transport("response body timed out".into()),
    };
    Ok((st, b_fut.map_err(b_err)?.map_err(tx)?, (now, t0)))
}
pub(super) async fn send_raw_dl(req: RequestBuilder, dl: Option<Instant>) -> PostRes {
    recv_dl(req, dl).await.map(|(st, body, _)| (st, body))
}
type OptDl = Option<Instant>;
async fn retry_dl(mut mk: impl FnMut() -> RequestBuilder, dl: OptDl) -> Res<(String, Stamp)> {
    for attempt in 0..3u32 {
        let got = recv_dl(mk(), dl).await;
        match got.and_then(|(s, b, n)| interpret_response(s, &b).map(|x| (x, n))) {
            Ok(pair) => return Ok(pair),
            Err(e) if attempt < 2 && is_transient_error(&e) => {}
            Err(e) => return Err(e),
        }
        sleep_dl(RETRY_STEP * (attempt + 1), dl).await?;
    }
    unreachable!()
}
pub(super) type PostArgs<'a> = (&'a str, Option<&'a str>, Option<&'a Value>);
impl AdminClient {
    pub(crate) async fn admin_get<T: DeserializeOwned>(&self, path: &str) -> Res<T> {
        self.admin_get_dl(path, None).await
    }
    pub(super) async fn admin_get_dl<T: DeserializeOwned>(&self, p: &str, dl: OptDl) -> Res<T> {
        let u = self.admin_url(p);
        decode(&retry_dl(|| self.http.get(&u), dl).await?.0, p)
    }
    pub(super) async fn admin_get_dated<T: DeserializeOwned>(&self, p: &str) -> Res<(T, Stamp)> {
        let (raw, stamp) = retry_dl(|| self.http.get(self.admin_url(p)), None).await?;
        Ok((decode(&raw, p)?, stamp))
    }
    pub(super) async fn put_raw(&self, p: &str, b: &impl Serialize, dl: OptDl) -> Res<String> {
        let u = self.admin_url(p);
        Ok(retry_dl(|| self.http.put(&u).json(b), dl).await?.0)
    }
    pub(super) async fn put_pol(&self, p: &str, b: &impl Serialize, dl: OptDl) -> Res {
        decode::<WireWarmPoolPolicy>(&self.put_raw(p, b, dl).await?, p).map(|_| ())
    }
}
pub(super) type PostRes = Res<(StatusCode, String)>;
type Adm = AdminClient;
pub(super) async fn drill_post(c: &Adm, a: PostArgs<'_>, dl: OptDl, amb: &mut bool) -> PostRes {
    let (sfx, idem, b) = a;
    let url = c.admin_url(sfx);
    for attempt in 0..3u32 {
        let mut req = c.http.request(Method::POST, &url);
        if let Some(k) = idem {
            req = req.header("Idempotency-Key", k);
        }
        let req = b.iter().fold(req, |r, v| r.json(*v));
        let sent = rem_timeout(dl).is_ok();
        match send_raw_dl(req, dl).await {
            Ok((st, t)) => {
                let (ret, r_amb) = is_retryable_post(st, &t);
                *amb |= r_amb;
                if !(attempt < 2 && ret) {
                    return Ok((st, t));
                }
            }
            Err(_) if attempt < 2 && sent && rem_timeout(dl).is_ok() => *amb = true,
            Err(e) => {
                *amb |= sent;
                return Err(e);
            }
        }
        sleep_dl(RETRY_STEP * (attempt + 1), dl).await?;
    }
    unreachable!()
}
pub(super) async fn send_ignore_404(req: RequestBuilder, dl: Option<Instant>) -> Res {
    let (st, body) = send_raw_dl(req, dl).await?;
    let err = || super::super::guards::api_error(st.as_u16(), body);
    (st.is_success() || st == StatusCode::NOT_FOUND)
        .then_some(())
        .ok_or_else(err)
}
pub(super) async fn fetch_env_spec(c: &AdminClient, env: EnvironmentReference) -> Res<EnvSpec> {
    let v: Value = c.admin_get("/system-template-environments").await?;
    let es = env.to_string();
    let arr = v.get("environments").and_then(Value::as_array);
    let Some(row) = arr.and_then(|a| a.iter().find(|e| jstr(e, "environment") == Some(&es))) else {
        return fail(format!("environment {env} isn't registered"));
    };
    let s = |k| jstr(row, k).unwrap_or_default().to_string();
    let (a, r) = (s("architecture"), s("runtime"));
    let (rv, kv) = (s("runtime_version"), s("kernel_version"));
    let fc = RuntimeKind::parse(&r).ok() == Some(RuntimeKind::Firecracker) && !kv.is_empty();
    ensure_drill!(fc, "{env} lacks Firecracker kernel");
    Ok((a, r, rv, kv))
}
fn parse_http_url(raw: &str, label: &str) -> Res<(Url, String)> {
    let bad = |e| CliError::Unsupported(format!("invalid {label} {raw:?}: {e}"));
    let u = Url::parse(raw).map_err(bad)?;
    let http_ok = matches!(u.scheme(), "http" | "https");
    ensure_drill!(http_ok, "{label} must use http(s)");
    let Some(host) = u.host_str().map(str::to_string) else {
        return fail(format!("{label} {raw:?} has no host"));
    };
    let no_cred = u.username().is_empty() && u.password().is_none();
    ensure_drill!(no_cred, "{label} has credentials");
    Ok((u, host))
}
pub(super) fn validate_data_plane_origin(origin: &str) -> Res<Url> {
    let t = origin.trim();
    ensure_drill!(!t.is_empty(), "--data-plane-url is empty");
    let (u, host) = parse_http_url(t, "--data-plane-url")?;
    let clean = u.query().is_none() && u.fragment().is_none();
    ensure_drill!(clean, "origin has query or fragment");
    let p = u.path();
    ensure_drill!(p == "/" || p.is_empty(), "origin has path prefix {p:?}");
    let tls_ok = u.scheme() != "http" || is_loopback(&u);
    ensure_drill!(tls_ok, "cleartext http:// on {host:?}");
    Ok(u)
}
fn apply_dp_origin(ovr: &str, path: &str, query: Option<&str>) -> Res<Url> {
    let mut out = validate_data_plane_origin(ovr)?;
    let expected = out.origin();
    out.set_path(path);
    out.set_query(query);
    let ok = out.origin() == expected && out.fragment().is_none();
    ensure_drill!(ok, "origin escaped");
    Ok(out)
}
pub(super) fn resolve_events_url(raw: &str, dp_override: Option<&str>, cp_base: &str) -> Res<Url> {
    let dec = CliError::Decode;
    let t = raw.trim();
    if t.is_empty() {
        return Err(dec("omitted events_url".into()));
    }
    if t.starts_with('/') {
        let sr = t.starts_with("//") || t.starts_with("/\\");
        ensure_drill!(!sr, "scheme-relative events_url {t:?}");
        let Some(ovr) = dp_override else {
            return fail(format!("relative {t:?} requires --data-plane-url"));
        };
        let rel = Url::parse(&format!("https://dp.invalid{t}")).map_err(|e| dec(e.to_string()))?;
        let no_pf = rel.port().is_none() && rel.fragment().is_none();
        let ok = rel.host_str() == Some("dp.invalid") && no_pf;
        ensure_drill!(ok, "invalid events_url {t:?}");
        return apply_dp_origin(ovr, rel.path(), rel.query());
    }
    let (u, host) = parse_http_url(t, "events_url")?;
    if u.fragment().is_some() {
        return Err(dec(format!("fragment in {t:?}")));
    }
    if let Some(ovr) = dp_override {
        return apply_dp_origin(ovr, u.path(), u.query());
    }
    if u.scheme() == "http" && !is_loopback(&u) {
        let same = Url::parse(cp_base).ok().is_some_and(|c| {
            let hp = c.host_str().is_some_and(|h| h.eq_ignore_ascii_case(&host));
            c.scheme() == "http" && hp && c.port_or_known_default() == u.port_or_known_default()
        });
        ensure_drill!(same, "refusing cleartext http:// on {host:?}");
    }
    Ok(u)
}
pub(super) async fn run_attached_command(ctx: &DrillCtx<'_>, sbx: &str, cmd: &str) -> Res<String> {
    let (c, timeout) = (ctx.client, ctx.op_timeout());
    let dl = Instant::now() + timeout;
    let secs = timeout.min(MAX_COMMAND_SSE_TIMEOUT).as_secs().max(1);
    let body = json!({ "command": ["sh", "-c", cmd], "timeout": format!("{secs}s") });
    let p = format!("/sandboxes/{sbx}/commands");
    let k = Uuid::now_v7().to_string();
    let (st, text) = drill_post(c, (&p, Some(&k), Some(&body)), Some(dl), &mut false).await?;
    let v: Value = decode(&interpret_response(st, &text)?, "command")?;
    let str_at = |ptr| v.pointer(ptr).and_then(Value::as_str).unwrap_or("").trim();
    let (token, ev) = (str_at("/attach/token"), str_at("/attach/events_url"));
    if token.is_empty() {
        return Err(CliError::Decode("no attach token".into()));
    }
    let url = resolve_events_url(ev, ctx.args.data_plane_url.as_deref(), &c.base_url)?;
    // Isolated client with no default headers so `SPACE_API_TOKEN` never reaches data-plane.
    let tx = |e: reqwest::Error| CliError::Transport(e.to_string());
    let dp = http_client(url.as_str()).build().map_err(tx)?;
    let rem = dl.saturating_duration_since(Instant::now());
    let sse = tokio::time::timeout(rem, stream_command_sse(&dp, url, token)).await;
    sse.unwrap_or_else(|_| fail(format!("timed out waiting for command SSE on {sbx}")))
}
async fn stream_command_sse(dp_http: &reqwest::Client, url: Url, token: &str) -> Res<String> {
    let tx = |e: reqwest::Error| CliError::Transport(e.to_string());
    let req = dp_http.get(url).header("Accept", "text/event-stream");
    let mut resp = req.bearer_auth(token).send().await.map_err(tx)?;
    if !resp.status().is_success() {
        let (status, body) = (resp.status().as_u16(), resp.text().await.map_err(tx)?);
        return Err(CliError::Api { status, body });
    }
    let b64 = &BASE64_STANDARD;
    let dec = |s| b64.decode(s).map_err(|e| CliError::Decode(e.to_string()));
    let (mut buf, mut data, mut out, mut err) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    loop {
        let chunk = resp.chunk().await.map_err(tx)?;
        let eof = chunk.is_none();
        buf.extend_from_slice(chunk.as_deref().unwrap_or(b"\n\n"));
        while let Some(pos) = buf.iter().position(|&b| b == b'\n') {
            let s = String::from_utf8_lossy(buf.get(..pos).unwrap_or_default());
            let line = s.trim_end_matches('\r').to_string();
            buf.drain(..=pos);
            if !line.is_empty() {
                if let Some(rest) = line.strip_prefix("data:") {
                    data.push(rest.strip_prefix(' ').unwrap_or(rest).to_string());
                }
                continue;
            }
            if data.is_empty() {
                continue;
            }
            type F = DataPlaneServerFrame;
            match decode::<F>(&std::mem::take(&mut data).join("\n"), "SSE frame")? {
                F::Stdout { data_base64, .. } => out.extend(dec(data_base64)?),
                F::Stderr { data_base64, .. } => err.extend(dec(data_base64)?),
                F::ProcessExited {
                    exit_code: c,
                    status: s,
                    output_truncated: tr,
                    ..
                } => {
                    ensure_drill!(!tr, "SSE output truncated");
                    let (st_s, se) = (s.as_str(), String::from_utf8_lossy(&err));
                    let ok = s == DataPlaneProcessExitStatus::Exited && c == 0;
                    ensure_drill!(ok, "command exited ({st_s}, {c}, {se:?})");
                    return Ok(String::from_utf8_lossy(&out).into_owned());
                }
                F::Error { code, message, .. } => {
                    return fail(format!("SSE error ({}): {message}", code.as_str()));
                }
                F::Closed { reason } => return fail(format!("SSE closed ({})", reason.as_str())),
                _ => {}
            }
        }
        if eof {
            return Err(CliError::Decode(format!(
                "SSE closed early ({:?})",
                String::from_utf8_lossy(&err)
            )));
        }
    }
}
type OpRes = Option<(String, String, String)>;
async fn wait_op_res(c: &AdminClient, op: &str, (poll, dl): (Duration, Instant)) -> Res<OpRes> {
    let (url, mut last_err) = (c.admin_url(format!("/operations/{op}")), None);
    loop {
        match send_raw_dl(c.http.get(&url), Some(dl)).await {
            Ok((st, b)) if is_retryable(st) => last_err = Some(format!("HTTP {} {b}", st.as_u16())),
            Ok((st, body)) => {
                let v: Value = decode(&interpret_response(st, &body)?, "operation")?;
                let sv = v.get("state").cloned().unwrap_or_default();
                let dec_e = |e: serde_json::Error| CliError::Decode(e.to_string());
                match serde_json::from_value::<OperationState>(sv).map_err(dec_e)? {
                    OperationState::Queued | OperationState::Running => {}
                    OperationState::Succeeded => return Ok(None),
                    other => {
                        let code = jstr(&v, "terminal_error_code").unwrap_or("").to_string();
                        let te = v.get("terminal_error").filter(|x| !x.is_null());
                        let pm = jstr(&v, "progress_message").unwrap_or("");
                        let fb = if code.is_empty() { pm } else { &code };
                        let d = te.map_or_else(|| fb.into(), Value::to_string);
                        return Ok(Some((other.as_str().into(), code, d)));
                    }
                }
            }
            Err(e) if Instant::now() < dl => last_err = Some(e.to_string()),
            Err(e) => return fail(format!("timed out waiting on {op} ({e})")),
        }
        let sfx = last_err.as_deref().unwrap_or("still running");
        let to = |_| CliError::Unsupported(format!("timed out waiting on {op} ({sfx})"));
        sleep_dl(poll, Some(dl)).await.map_err(to)?;
    }
}
pub(super) async fn wait_op(c: &AdminClient, op_id: &str, poll: Duration, dl: Instant) -> Res {
    match wait_op_res(c, op_id, (poll, dl)).await? {
        None => Ok(()),
        Some((st, _, d)) => fail(format!("operation {op_id} {st}: {d}")),
    }
}
async fn force_delete_sandbox(ctx: &DrillCtx<'_>, sbx: &str) -> Result<(), String> {
    let (c, poll, dl) = (ctx.client, ctx.poll(), Instant::now() + ctx.op_timeout());
    let path = format!("/sandboxes/{sbx}:force-delete");
    loop {
        let idem = Uuid::now_v7().to_string();
        let req = (path.as_str(), Some(idem.as_str()), None);
        let post = drill_post(c, req, Some(dl), &mut false).await;
        let (st, body) = post.map_err(|e| e.to_string())?;
        if st == StatusCode::NOT_FOUND || st == StatusCode::NO_CONTENT {
            return Ok(());
        }
        if st == StatusCode::CONFLICT && Instant::now() < dl {
            sleep_dl(poll, Some(dl)).await.map_err(|e| e.to_string())?;
            continue;
        }
        if !st.is_success() {
            return Err(format!("HTTP {}: {body}", st.as_u16()));
        }
        let (_, op_id) = parse_op_ids(&body, "force-delete").map_err(|e| e.to_string())?;
        match wait_op_res(c, &op_id, (poll, dl)).await {
            Ok(None) => return Ok(()),
            Ok(Some((_, code, _))) if code == "not_found" => return Ok(()),
            Ok(Some((_, code, _))) if code == "conflict" && Instant::now() < dl => {
                sleep_dl(poll, Some(dl)).await.map_err(|e| e.to_string())?;
            }
            Ok(Some((st, _, d))) => return Err(format!("operation {op_id} {st}: {d}")),
            Err(e) => return Err(e.to_string()),
        }
    }
}
pub(super) async fn suspend_and_verify_s3(ctx: &DrillCtx<'_>, sbx: &str) -> Res<(String, String)> {
    let dl = Instant::now() + ctx.op_timeout();
    let lp = format!("/sandboxes/{sbx}/snapshots?limit=20");
    let page0: Value = ctx.client.admin_get_dl(&lp, Some(dl)).await?;
    let p0 = page0.pointer("/data/0/id").and_then(Value::as_str);
    let prev = p0.map(str::to_string);
    super::sbx_act(ctx, sbx, "force-suspend", Some(dl)).await?;
    let snap_id = loop {
        let page: Value = ctx.client.admin_get_dl(&lp, Some(dl)).await?;
        let s0 = page.pointer("/data/0");
        let cur = s0.and_then(|s| Some((s, jstr(s, "id")?)));
        if let Some((s, id)) = cur.filter(|(_, id)| Some(*id) != prev.as_deref()) {
            match jstr(s, "state") {
                Some("ready") => break id.to_string(),
                Some("failed") => {
                    let why = jstr(s, "failure_reason").unwrap_or("unknown");
                    return fail(format!("snapshot {id} failed: {why}"));
                }
                Some(_) => {}
                None => return Err(CliError::Decode(format!("snapshot {id} missing state"))),
            }
        }
        let to = |_| CliError::Unsupported(format!("snapshot wait timed out on {sbx}"));
        sleep_dl(ctx.poll(), Some(dl)).await.map_err(to)?;
    };
    let raw_s = snap_id.strip_prefix("snap_").unwrap_or(&snap_id);
    let bad_s = |e| CliError::Decode(format!("invalid snapshot {snap_id:?}: {e}"));
    let parsed = Uuid::parse_str(raw_s).map_err(bad_s)?;
    let (raw_id, dbg_path) = (parsed.to_string(), format!("/debug/sandbox/{sbx}"));
    let mut saw_node_local = false;
    loop {
        let v: Value = match ctx.client.admin_get_dl(&dbg_path, Some(dl)).await {
            Ok(v) => v,
            Err(CliError::Unsupported(m)) if saw_node_local && m == "operation timed out" => {
                return Err(CliError::Unsupported(format!(
                    "snapshot {snap_id} stayed node_local"
                )));
            }
            Err(e) => return Err(e),
        };
        let sec = v.get("snapshots").unwrap_or(&Value::Null);
        if let Some(err) = jstr(sec, "error") {
            let to = |_| CliError::Unsupported(format!("debug snapshot error: {err}"));
            sleep_dl(ctx.poll(), Some(dl)).await.map_err(to)?;
            continue;
        }
        if let Some(err) = jstr(sec, "storage_error") {
            return fail(format!("debug snapshot storage error: {err}"));
        }
        let arr = sec.get("snapshots").and_then(Value::as_array);
        let miss = || CliError::Decode(format!("snapshot {snap_id} missing from debug"));
        let found = arr.and_then(|a| a.iter().find(|s| jstr(s, "id") == Some(&raw_id)));
        let rec = found.ok_or_else(miss)?;
        let Some(loc) = rec.pointer("/storage/location").and_then(Value::as_str) else {
            return fail(format!("snapshot {snap_id} has no storage"));
        };
        if loc == "node_local" {
            saw_node_local = true;
            let to = |_| CliError::Unsupported(format!("snapshot {snap_id} stayed node_local"));
            sleep_dl(ctx.poll(), Some(dl)).await.map_err(to)?;
            continue;
        }
        let s3_ok = matches!(loc, "object_store" | "both");
        ensure_drill!(s3_ok, "snapshot {snap_id} not in object storage ({loc})");
        return Ok((snap_id, loc.to_string()));
    }
}
pub(super) fn idem_is_fresh(idem: &str) -> bool {
    let raw = idem.strip_prefix("runtime-drill-sbx-").unwrap_or(idem);
    let Some(ts) = Uuid::parse_str(raw).ok().and_then(|u| u.get_timestamp()) else {
        return false;
    };
    let (s, now) = (ts.to_unix().0, jiff::Timestamp::now().as_second());
    let now_u = u64::try_from(now).unwrap_or(0);
    now >= 0 && s <= now_u.saturating_add(300) && now_u.saturating_sub(s) < 23 * 3600
}
async fn wait_active_create_ops(ctx: &DrillCtx<'_>, q: &str, dl: Instant) -> Res<bool> {
    let ops: Vec<Value> = ctx.client.admin_get_dl(q, Some(dl)).await?;
    let mut waited = false;
    for op in ops {
        if matches!(jstr(&op, "state"), Some("queued" | "running"))
            && let Some(op_id) = jstr(&op, "id")
        {
            let _ = wait_op_res(ctx.client, op_id, (ctx.poll(), dl)).await?;
            waited = true;
        }
    }
    Ok(waited)
}
async fn settle_pending_sandbox(ctx: &mut DrillCtx<'_>, (org, idem): (Uuid, &str)) -> Res {
    let ch_ok = |b: u8| b.is_ascii_alphanumeric() || b == b'-' || b == b'_';
    let tok = |s: &str| !s.is_empty() && s.bytes().all(ch_ok);
    ensure_drill!(tok(idem), "invalid pending sandbox key {idem:?}");
    let dl = Instant::now() + ctx.op_timeout();
    let mut ids = Vec::new();
    for pass in 0..2usize {
        let mut cur = String::new();
        loop {
            let q = format!("/sandboxes?org_id={org}&prefix={idem}&cursor={cur}");
            let pg: Value = ctx.client.admin_get_dl(&q, Some(dl)).await?;
            let arr = pg.get("sandboxes").and_then(Value::as_array);
            let rows = arr.ok_or_else(|| CliError::Decode("no sandboxes".into()))?;
            for r in rows.iter().filter(|r| jstr(r, "name") == Some(idem)) {
                let opt = jstr(r, "id").filter(|s| !s.is_empty());
                ids.push(opt.ok_or_else(|| CliError::Decode("no id".into()))?.into());
            }
            let Some(next) = jstr(&pg, "next_cursor").filter(|s| !s.is_empty()) else {
                break;
            };
            ensure_drill!(tok(next), "invalid /sandboxes next_cursor");
            cur = next.into();
        }
        let op_q = format!("/operations?org_id={org}&kind=create_sandbox&limit=50");
        let skip = !ids.is_empty() || ctx.allow_clear || pass == 1;
        if skip || !wait_active_create_ops(ctx, &op_q, dl).await? {
            break;
        }
    }
    for id in &ids {
        let q = format!("/operations?org_id={org}&kind=create_sandbox&target_id={id}&limit=10");
        let _ = wait_active_create_ops(ctx, &q, dl).await?;
        if !ctx.state.drill.sandbox_ids.contains(id) {
            ctx.state.drill.sandbox_ids.push(id.clone());
        }
    }
    if !ids.is_empty() || ctx.allow_clear {
        ctx.cleared_pending |= ids.is_empty();
        ctx.state.drill.pending_sandbox = None;
        return ctx.save();
    }
    if !idem_is_fresh(idem) {
        return fail("pending sandbox expired (>=23h); pass --clear-pending");
    }
    fail("pending sandbox create is unresolved; retry once settled or pass --clear-pending")
}
pub(super) async fn cleanup_nodes_and_sandboxes(
    ctx: &mut DrillCtx<'_>,
    unsettled_cordon: Option<Uuid>,
) -> Vec<String> {
    let mut errs = Vec::new();
    for id in ctx.state.drill.cordoned_node_ids.clone() {
        if unsettled_cordon == Some(id) {
            errs.push(format!(
                "cordon {id} did not settle; re-run with --cleanup-only --uncordon-nodes"
            ));
            continue;
        }
        let dl = Some(Instant::now() + ctx.op_timeout());
        let p = format!("/nodes/{id}");
        let auto_ok = ctx.live_cordoned == Some(id) || ctx.args.uncordon_nodes;
        let r = match ctx.client.admin_get_dl::<AdminNodeResponse>(&p, dl).await {
            Ok(n) if has_drain(&n) || n.cordoned == Some(false) => Ok(()),
            Err(CliError::Api { status: 404, .. }) => Ok(()),
            Err(e) => Err(e.to_string()),
            Ok(_) if auto_ok => {
                let uc = format!("{p}:uncordon");
                match drill_post(ctx.client, (&uc, None, None), dl, &mut false).await {
                    Ok((st, _)) if st.is_success() || st == StatusCode::NOT_FOUND => Ok(()),
                    Ok((StatusCode::CONFLICT, t)) => {
                        let r2 = ctx.client.admin_get_dl::<AdminNodeResponse>(&p, dl).await;
                        let ok = matches!(&r2, Ok(n) if has_drain(n))
                            || matches!(r2, Err(CliError::Api { status: 404, .. }));
                        ok.then_some(()).ok_or_else(|| format!("HTTP 409 {t}"))
                    }
                    Ok((st, t)) => Err(format!("HTTP {} {t}", st.as_u16())),
                    Err(e) => Err(e.to_string()),
                }
            }
            Ok(_) if ctx.allow_clear => {
                ctx.cleared_pending = true;
                Ok(())
            }
            Ok(_) => Err("remains cordoned; pass --uncordon-nodes or --clear-pending".into()),
        };
        let lbl = format!("uncordon {id}");
        let rm = |d: &mut super::DrillState| d.cordoned_node_ids.retain(|x| *x != id);
        ctx.clean((&mut errs, &lbl), r, rm);
    }
    if let Some((k, o, _)) = ctx.state.drill.pending_sandbox.clone()
        && let Err(e) = settle_pending_sandbox(ctx, (o, &k)).await
    {
        errs.push(format!("settle pending sandbox: {e}"));
    }
    if let Some(op) = ctx.state.drill.pending_create_op.clone() {
        let dl = Instant::now() + ctx.op_timeout();
        let r = match wait_op_res(ctx.client, &op, (ctx.poll(), dl)).await {
            Ok(_) | Err(CliError::Api { status: 404, .. }) => Ok(()),
            Err(e) => Err(e),
        };
        let lbl = format!("settle create {op}");
        ctx.clean((&mut errs, &lbl), r, |d| d.pending_create_op = None);
    }
    if ctx.state.drill.pending_create_op.is_none() {
        for sbx in ctx.state.drill.sandbox_ids.clone() {
            let (r, lbl) = (
                force_delete_sandbox(ctx, &sbx).await,
                format!("delete sandbox {sbx}"),
            );
            let rm = |d: &mut super::DrillState| d.sandbox_ids.retain(|x| x != &sbx);
            ctx.clean((&mut errs, &lbl), r, rm);
        }
    }
    errs
}
pub(super) async fn cleanup_remaining(ctx: &mut DrillCtx<'_>, errs: &mut Vec<String>) {
    if ctx.state.drill.pending_seed_build.is_some()
        && let Err(e) = settle_pending_seed_build(ctx).await
    {
        errs.push(e.to_string());
    }
    let d0 = &ctx.state.drill;
    let sbx_done =
        d0.pending_sandbox.is_none() && d0.pending_create_op.is_none() && d0.sandbox_ids.is_empty();
    let mut only_tag_adopted = sbx_done;
    if sbx_done {
        for id in ctx.state.drill.ephemeral_release_ids.clone() {
            let r = delete_ephemeral_release(ctx, id).await.or_else(|e| {
                let (can_clr, tag_ad, m) = e.into_parts();
                if can_clr && ctx.allow_clear {
                    return (ctx.cleared_pending = true, Ok(())).1;
                }
                (only_tag_adopted &= tag_ad, Err(m)).1
            });
            let lbl = format!("delete release {id}");
            let rm = |s: &mut super::DrillState| s.ephemeral_release_ids.retain(|x| *x != id);
            ctx.clean((errs, &lbl), r, rm);
        }
    }
    let d1 = &ctx.state.drill;
    let eph_ok = d1.ephemeral_release_ids.is_empty() || only_tag_adopted;
    let can_pol = sbx_done && d1.pending_seed_build.is_none() && eph_ok;
    if can_pol && !ctx.state.drill.seed_policy_restores.is_empty() {
        let (c, dl) = (ctx.client, Some(Instant::now() + ctx.op_timeout()));
        let get: Res<Vec<WireWarmPoolPolicy>> = c.admin_get_dl("/warm-pool-policies", dl).await;
        let Ok(live) = get.map_err(|e| errs.push(format!("fetch warm-pool policies: {e}"))) else {
            return;
        };
        for pol in ctx.state.drill.seed_policy_restores.clone() {
            let sh = (pol.vcpu, pol.memory_mib);
            let drop_pol = |s: &mut super::DrillState| {
                s.seed_policy_restores.retain(|p| p != &pol);
                s.seed_policy_written
                    .retain(|w| (w.vcpu, w.memory_mib) != sh);
            };
            let written = &ctx.state.drill.seed_policy_written;
            let (cur, drifted) = seed_pol_state(&live, (&pol, written));
            let lbl = format!("restore seed policy ({} vcpu)", pol.vcpu);
            if drifted && cur.is_none_or(|w| w.spec != pol) {
                if ctx.allow_clear {
                    ctx.cleared_pending = true;
                    ctx.clean((errs, "clear drifted policy"), Ok::<_, &str>(()), drop_pol);
                } else {
                    errs.push(format!(
                        "{lbl}: policy changed externally; pass --clear-pending"
                    ));
                }
                continue;
            }
            let body = pol.to_upsert_body();
            let r = match cur.is_some_and(|w| w.spec == pol) {
                true => Ok(()),
                false => c.put_pol("/warm-pool-policies", &body, dl).await,
            };
            ctx.clean((errs, &lbl), r, drop_pol);
        }
    }
    if can_pol && ctx.state.drill.seed_policy_restores.is_empty() {
        for pair in ctx.state.drill.temp_retain_tags.clone() {
            let dl = Some(Instant::now() + ctx.op_timeout());
            let tp = format!("/template-releases/{}/tags/{}", pair.0, pair.1);
            let r = send_ignore_404(ctx.client.http.delete(ctx.client.admin_url(tp)), dl).await;
            let lbl = format!("delete tag {}", pair.1);
            let rm = |s: &mut super::DrillState| s.temp_retain_tags.retain(|x| x != &pair);
            ctx.clean((errs, &lbl), r, rm);
        }
        let d2 = &ctx.state.drill;
        if d2.temp_retain_tags.is_empty() && !d2.seed_policy_written.is_empty() {
            let ok: Result<(), String> = Ok(());
            let clr_w = |s: &mut super::DrillState| s.seed_policy_written.clear();
            ctx.clean((errs, "clear written policy"), ok, clr_w);
        }
    } else if ctx.state.drill.pending_seed_build.is_some() {
        errs.push("pending seed build is still unresolved; policies remain held".into());
    }
}
