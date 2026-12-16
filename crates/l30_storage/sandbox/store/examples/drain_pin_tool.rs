//! One-time drain pin tool: a committed operator example, not part of any
//! service. An operator runs it once per drained v2 node, under the
//! deployment's change approval, after the drain reaches `drained` and before
//! the node is terminated. See "Pin captures after a v2 drain" in
//! `docs/troubleshooting.md`.
//!
//! Pins a `suspended`, unpinned sandbox whose restore refuses as unordered
//! to the full suspend capture its own drained v2 node took during the drain,
//! through the store's guarded write (`restore_pin::pin_restore_source`),
//! after a positive proof per row. Modes:
//!
//! - `dry-run` (default): read-only, one `REPEATABLE READ READ ONLY`
//!   transaction per candidate. One line per candidate with the verdict and
//!   every refusal reason; records the node's `drain_started_at`, and with
//!   `--allowlist-out` writes the eligible rows and their proof evidence.
//! - `pin --apply --node-id N --allowlist FILE --journal FILE`: per row, takes
//!   share locks on the node and the sandbox's executions, snapshots and
//!   locations, re-proves under them, refuses any drift from the allowlist's
//!   evidence, pins through the store while the locks are held, then verifies
//!   the restore selector picks the pinned capture.
//!
//! The connection string comes from `DRAIN_PIN_DATABASE_URL` and is never
//! printed.

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::LazyLock;

use pplx_space_accounts::NodeId;
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_portability::capture_registered_at;
use pplx_space_sandbox_store::drain_terminate::pin_repair::MAX_REPAIR_BATCH;
use pplx_space_sandbox_store::restore_pin;
use pplx_space_sandbox_store::restore_source::{
    RestoreSourceMode, RestoreSourcePlacement, RestoreSourceSelection, select_restore_source,
};
use pplx_space_snapshot_model::LocalArtifactId;
use pplx_space_sql_locator::sql;
use serde_json::{Value, json};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{PgConnection, PgPool};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use uuid::Uuid;

type R<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

const URL_ENV: &str = "DRAIN_PIN_DATABASE_URL";
const DEFAULT_BATCH: usize = 64;
const DEFAULT_MAX_CANDIDATES: usize = 256;
const STATEMENT_TIMEOUT_MS: u32 = 5_000;
const LOCK_TIMEOUT_MS: u32 = 2_000;
const IDLE_IN_TX_TIMEOUT_MS: u32 = 30_000;
const HEADER: &str = "# drain_pin_tool allowlist v2";

fn err(msg: impl Into<String>) -> Box<dyn std::error::Error + Send + Sync> {
    let msg: String = msg.into();
    msg.into()
}

fn ts(t: OffsetDateTime) -> String {
    t.format(&Rfc3339).unwrap_or_else(|_| t.to_string())
}

fn max_batch() -> usize {
    usize::try_from(MAX_REPAIR_BATCH).unwrap_or(256)
}

// ---------------------------------------------------------------- facts

#[derive(Clone, Debug, sqlx::FromRow)]
struct NodeFacts {
    drain_engine: Option<String>,
    drain_phase: Option<String>,
    drain_started_at: Option<OffsetDateTime>,
    has_report: bool,
    report_open: i32,
    k8s_node_name: Option<String>,
}

impl NodeFacts {
    fn refusals(&self) -> Vec<String> {
        let mut r = Vec::new();
        if self.drain_engine.as_deref() != Some("v2") {
            r.push("node_not_v2_drain".to_owned());
        }
        if self.drain_phase.as_deref() != Some("drained") {
            r.push(format!(
                "node_not_drained({})",
                self.drain_phase.as_deref().unwrap_or("none")
            ));
        }
        if self.drain_started_at.is_none() {
            r.push("node_drain_started_at_missing".to_owned());
        }
        if !self.has_report {
            r.push("node_report_missing".to_owned());
        } else if self.report_open != 0 {
            r.push("node_report_not_finished".to_owned());
        }
        if self.k8s_node_name.is_none() {
            r.push("node_k8s_name_missing".to_owned());
        }
        r
    }
}

/// A present report is an object with the two stamps `StoredV2Report`
/// requires; finished means `pending`, `blocked` and `unrecorded` are empty
/// (`StoredV2Report::finished`).
async fn node_facts(conn: &mut PgConnection, node: NodeId) -> R<Option<NodeFacts>> {
    Ok(sqlx::query_as::<_, NodeFacts>(sql!(
        "SELECT n.drain_engine, n.drain_phase, n.drain_started_at,
                COALESCE(jsonb_typeof(n.drain_status -> 'report') = 'object'
                         AND (n.drain_status -> 'report') ? 'reported_at'
                         AND (n.drain_status -> 'report') ? 'evacuated_grew_at', FALSE) AS has_report,
                jsonb_array_length(COALESCE(n.drain_status -> 'report' -> 'pending', '[]'::jsonb))
                  + jsonb_array_length(COALESCE(n.drain_status -> 'report' -> 'blocked', '[]'::jsonb))
                  + jsonb_array_length(COALESCE(n.drain_status -> 'report' -> 'unrecorded', '[]'::jsonb))
                  AS report_open,
                nk.k8s_node_name
           FROM nodes n
           LEFT JOIN node_k8s nk ON nk.node_id = n.id
          WHERE n.id = $1"
    ))
    .bind(node)
    .fetch_optional(conn)
    .await?)
}

/// The sandbox columns the store's pin state doesn't carry, and the journal's
/// pre- and post-image.
#[derive(Clone, Debug, sqlx::FromRow)]
struct RowFacts {
    lifecycle: String,
    lifecycle_changed_at: OffsetDateTime,
    current_local_artifact_id: Option<Uuid>,
    current_local_artifact_kind: Option<String>,
    current_local_artifact_origin: Option<String>,
    active_node_id: Option<Uuid>,
    target_node_id: Option<Uuid>,
    evacuation_restore_target: Option<String>,
}

impl RowFacts {
    fn image(&self) -> Value {
        json!({
            "lifecycle": self.lifecycle,
            "lifecycle_changed_at": ts(self.lifecycle_changed_at),
            "current_local_artifact_id": self.current_local_artifact_id,
            "current_local_artifact_kind": self.current_local_artifact_kind,
            "current_local_artifact_origin": self.current_local_artifact_origin,
            "active_node_id": self.active_node_id,
            "target_node_id": self.target_node_id,
            "evacuation_restore_target": self.evacuation_restore_target,
        })
    }
}

async fn row_facts(conn: &mut PgConnection, sb: SandboxId) -> R<Option<RowFacts>> {
    Ok(sqlx::query_as::<_, RowFacts>(sql!(
        "SELECT lifecycle, lifecycle_changed_at,
                current_local_artifact_id, current_local_artifact_kind, current_local_artifact_origin,
                active_node_id, target_node_id, evacuation_restore_target
           FROM sandboxes
          WHERE id = $1"
    ))
    .bind(sb)
    .fetch_optional(conn)
    .await?)
}

#[derive(Clone, Debug, sqlx::FromRow)]
struct ExecFacts {
    generation: i64,
    k8s_node_name: Option<String>,
    active: bool,
}

#[derive(Clone, Debug, sqlx::FromRow)]
struct SnapFacts {
    id: Uuid,
    state: String,
    timestamp: OffsetDateTime,
    registered_at: OffsetDateTime,
    source_node_id: Option<Uuid>,
    local_artifact_id: Option<Uuid>,
    artifact_kind: Option<String>,
    artifact_origin: Option<String>,
    generation: Option<i64>,
    live_locations: i64,
}

static SNAPS: LazyLock<String> = LazyLock::new(|| {
    sql!(format!(
        "SELECT sn.id, sn.state, sn.timestamp, {registered} AS registered_at,
                sn.source_node_id, sn.local_artifact_id, sn.artifact_kind, sn.artifact_origin,
                sn.generation,
                (SELECT COUNT(*) FROM snapshot_storage_locations l
                  WHERE l.snapshot_id = sn.id AND l.orphaned_at IS NULL) AS live_locations
           FROM snapshots sn
          WHERE sn.sandbox_id = $1
            AND sn.type = 'full'",
        registered = capture_registered_at("sn")
    ))
});

// ---------------------------------------------------------------- proof

#[derive(Clone, Debug)]
struct Verdict {
    sandbox_id: SandboxId,
    refusals: Vec<String>,
    /// The non-secret proof tuple the allowlist binds: capture artifact,
    /// snapshot row, generation, first registration, capture time,
    /// lifecycle token, live location count.
    evidence: Option<String>,
    capture: Option<Uuid>,
    token: Option<OffsetDateTime>,
    row: Option<RowFacts>,
}

impl Verdict {
    fn eligible(&self) -> bool {
        self.refusals.is_empty() && self.evidence.is_some()
    }

    fn line(&self, node: NodeId, d: Option<OffsetDateTime>) -> String {
        format!(
            "sandbox={} verdict={} node={node} drain_started_at={} evidence={} reasons={}",
            self.sandbox_id,
            if self.eligible() {
                "eligible"
            } else {
                "refused"
            },
            d.map(ts).unwrap_or_else(|| "-".to_owned()),
            self.evidence.as_deref().unwrap_or("-"),
            if self.refusals.is_empty() {
                "-".to_owned()
            } else {
                self.refusals.join(",")
            }
        )
    }
}

/// The proof rule, read on `conn`. Every missing fact refuses.
async fn prove(
    conn: &mut PgConnection,
    node: NodeId,
    nf: Option<&NodeFacts>,
    sb: SandboxId,
) -> R<Verdict> {
    let mut v = Verdict {
        sandbox_id: sb,
        refusals: Vec::new(),
        evidence: None,
        capture: None,
        token: None,
        row: None,
    };
    let refuse = |v: &mut Verdict, r: &str| v.refusals.push(r.to_owned());
    let Some(nf) = nf else {
        refuse(&mut v, "node_missing");
        return Ok(v);
    };
    v.refusals.extend(nf.refusals());
    let d = nf.drain_started_at;

    // Row columns the store's pin state doesn't carry.
    let Some(row) = row_facts(conn, sb).await? else {
        refuse(&mut v, "sandbox_missing");
        return Ok(v);
    };
    if row.current_local_artifact_id.is_some() {
        refuse(&mut v, "already_pinned");
        if row.current_local_artifact_kind.as_deref() == Some("disk") {
            refuse(&mut v, "memory_dropped_disk_pin");
        }
    }
    if row.active_node_id.is_some() {
        refuse(&mut v, "active_node_set");
    }
    if row.target_node_id != Some(node.as_uuid()) {
        refuse(&mut v, "target_not_this_node");
    }
    if row.evacuation_restore_target.is_some() {
        refuse(&mut v, "evacuation_restore_target_set");
    }
    v.row = Some(row);

    // Executions: none active; the newest ran on this node.
    let execs = sqlx::query_as::<_, ExecFacts>(sql!(
        "SELECT generation, k8s_node_name, active
           FROM sandbox_k8s_executions
          WHERE sandbox_id = $1"
    ))
    .bind(sb)
    .fetch_all(&mut *conn)
    .await?;
    if execs.iter().any(|e| e.active) {
        refuse(&mut v, "active_execution");
    }
    let newest = execs.iter().max_by_key(|e| e.generation);
    let g = newest.map(|e| e.generation);
    match newest {
        None => refuse(&mut v, "no_execution_history"),
        Some(e) if e.k8s_node_name.is_none() || e.k8s_node_name != nf.k8s_node_name => {
            refuse(&mut v, "newest_execution_not_on_this_node");
        }
        Some(_) => {}
    }

    // The drain capture: exactly one qualifying row.
    let snaps = sqlx::query_as::<_, SnapFacts>(sqlx::AssertSqlSafe(SNAPS.as_str()))
        .bind(sb)
        .fetch_all(&mut *conn)
        .await?;
    let qualifying: Vec<&SnapFacts> = snaps
        .iter()
        .filter(|s| {
            s.artifact_kind.as_deref() == Some("full")
                && s.artifact_origin.as_deref() == Some("suspend")
                && s.state == "ready"
                && g.is_some()
                && s.generation == g
                && s.source_node_id == Some(node.as_uuid())
                && s.live_locations > 0
                && s.local_artifact_id.is_some()
        })
        .collect();
    let s = match qualifying.as_slice() {
        [] => {
            refuse(&mut v, "no_drain_capture");
            None
        }
        [s] => Some(*s),
        _ => {
            refuse(&mut v, "multiple_drain_captures");
            None
        }
    };
    if snaps.iter().any(|s| s.state == "creating") {
        refuse(&mut v, "creating_snapshot");
    }
    if let Some(gv) = g
        && snaps
            .iter()
            .any(|s| s.state != "failed" && s.generation.is_some_and(|sg| sg > gv))
    {
        refuse(&mut v, "generation_above_max");
    }
    if let Some(s) = s {
        let a = s.local_artifact_id;
        v.capture = a;
        match d {
            Some(d) => {
                if s.registered_at < d {
                    refuse(&mut v, "capture_registered_before_drain");
                }
                if s.timestamp < d {
                    refuse(&mut v, "capture_timestamp_before_drain");
                }
            }
            None => refuse(&mut v, "capture_times_unprovable"),
        }
        // Nothing newer: any other non-failed full snapshot, of another
        // artifact or another kind.
        for o in snaps.iter().filter(|o| {
            o.state != "failed"
                && !(o.local_artifact_id == a && o.artifact_kind.as_deref() == Some("full"))
        }) {
            if o.timestamp > s.timestamp || o.registered_at > s.registered_at {
                v.refusals.push(format!("newer_snapshot({})", o.id));
            }
        }
    }

    // The store agrees, and the selector a wake uses refuses as unordered.
    match restore_pin::restore_pin_state(&mut *conn, sb).await? {
        None => refuse(&mut v, "store_state_missing"),
        Some(st) => {
            if st.lifecycle != "suspended" {
                v.refusals
                    .push(format!("lifecycle_not_suspended({})", st.lifecycle));
            }
            if st.restore_node_id != Some(node) {
                refuse(&mut v, "store_restore_node_mismatch");
            }
            v.token = st.lifecycle_changed_at;
            if v.token.is_none() {
                refuse(&mut v, "token_missing");
            }
            if let Some(s) = s {
                match st
                    .captures
                    .iter()
                    .find(|c| Some(c.local_artifact_id.as_uuid()) == s.local_artifact_id)
                {
                    None => refuse(&mut v, "store_does_not_list_capture"),
                    Some(c) => {
                        if c.generation != g
                            || c.source_node_id != Some(node)
                            || c.first_registered_at != s.registered_at
                        {
                            refuse(&mut v, "store_capture_disagrees");
                        }
                    }
                }
            }
        }
    }
    let sel = select_restore_source(
        &mut *conn,
        sb,
        RestoreSourceMode::PlacementFresh,
        RestoreSourcePlacement::Any,
    )
    .await?;
    if sel != RestoreSourceSelection::Unordered {
        refuse(&mut v, "selector_not_unordered");
    }

    if let (Some(s), Some(a), Some(g), Some(t)) =
        (s, s.and_then(|s| s.local_artifact_id), g, v.token)
    {
        v.evidence = Some(format!(
            "{a},{},{g},{},{},{},{}",
            s.id,
            ts(s.registered_at),
            ts(s.timestamp),
            ts(t),
            s.live_locations
        ));
    }
    Ok(v)
}

async fn begin_snapshot(pool: &PgPool) -> R<sqlx::Transaction<'static, sqlx::Postgres>> {
    Ok(pool
        .begin_with(sql!("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY"))
        .await?)
}

// ---------------------------------------------------------------- dry-run

struct DryRun {
    drain_started_at: Option<OffsetDateTime>,
    node_refusals: Vec<String>,
    verdicts: Vec<Verdict>,
}

/// One read-only snapshot per candidate, so no transaction pins the
/// primary's xmin across the batch. A `drain_started_at` that moves
/// mid-run stops it.
async fn dry_run(
    pool: &PgPool,
    node: NodeId,
    ids: Option<Vec<SandboxId>>,
    max_candidates: usize,
) -> R<DryRun> {
    let nf = node_facts(&mut *pool.acquire().await?, node).await?;
    let d = nf.as_ref().and_then(|n| n.drain_started_at);
    let ids = match ids {
        Some(ids) => ids,
        None => {
            sqlx::query_scalar::<_, SandboxId>(sql!(
                "SELECT s.id
                   FROM sandboxes s
                  WHERE s.target_node_id = $1
                    AND s.lifecycle = 'suspended'
                    AND s.current_local_artifact_id IS NULL
                    AND EXISTS (
                        SELECT 1 FROM snapshots sn
                         WHERE sn.sandbox_id = s.id
                           AND sn.source_node_id = $1
                           AND sn.type = 'full'
                           AND sn.artifact_origin = 'suspend'
                           AND sn.state = 'ready'
                           AND sn.timestamp >= $2)
                  ORDER BY s.id
                  LIMIT $3"
            ))
            .bind(node)
            .bind(d.unwrap_or(OffsetDateTime::UNIX_EPOCH))
            .bind(i64::try_from(max_candidates)?.saturating_add(1))
            .fetch_all(pool)
            .await?
        }
    };
    if ids.len() > max_candidates {
        return Err(err(format!(
            "more than {max_candidates} candidates; refusing (pass reviewed --ids or raise --max-candidates)"
        )));
    }
    let mut verdicts = Vec::with_capacity(ids.len());
    for sb in ids {
        let mut tx = begin_snapshot(pool).await?;
        let row_nf = node_facts(&mut tx, node).await?;
        if row_nf.as_ref().and_then(|n| n.drain_started_at) != d {
            return Err(err("drain_started_at changed during the dry run; stopping"));
        }
        verdicts.push(prove(&mut tx, node, row_nf.as_ref(), sb).await?);
        tx.rollback().await?;
    }
    Ok(DryRun {
        drain_started_at: d,
        node_refusals: nf.map_or_else(|| vec!["node_missing".to_owned()], |n| n.refusals()),
        verdicts,
    })
}

fn allow_text(node: NodeId, run: &DryRun) -> String {
    let mut out = format!(
        "{HEADER} node={node} drain_started_at={}\n",
        run.drain_started_at
            .map(ts)
            .unwrap_or_else(|| "-".to_owned())
    );
    for v in run.verdicts.iter().filter(|v| v.eligible()) {
        if let Some(e) = &v.evidence {
            out.push_str(&format!("{},{e}\n", v.sandbox_id));
        }
    }
    out
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct AllowRow {
    sandbox_id: SandboxId,
    evidence: String,
}

#[derive(Debug)]
struct Allowlist {
    drain_started_at: OffsetDateTime,
    rows: Vec<AllowRow>,
}

/// The header must name `node`; every row is `sandbox,evidence` as the dry
/// run wrote it.
fn parse_allowlist(text: &str, node: NodeId) -> R<Allowlist> {
    let mut lines = text.lines();
    let header = lines.next().unwrap_or_default();
    let want = format!("{HEADER} node={node} drain_started_at=");
    let d = header
        .strip_prefix(want.as_str())
        .ok_or_else(|| err("allowlist header does not name this --node-id"))?;
    let drain_started_at = OffsetDateTime::parse(d, &Rfc3339)?;
    let mut rows: Vec<AllowRow> = Vec::new();
    for line in lines.map(str::trim).filter(|l| !l.is_empty()) {
        let (sb, evidence) = line
            .split_once(',')
            .ok_or_else(|| err(format!("bad allowlist line: {line}")))?;
        let sandbox_id = SandboxId::from_uuid(Uuid::parse_str(sb)?);
        if rows.iter().any(|r| r.sandbox_id == sandbox_id) {
            return Err(err(format!("duplicate sandbox in allowlist: {sb}")));
        }
        rows.push(AllowRow {
            sandbox_id,
            evidence: evidence.to_owned(),
        });
    }
    if rows.is_empty() {
        return Err(err("allowlist has no rows"));
    }
    Ok(Allowlist {
        drain_started_at,
        rows,
    })
}

// ---------------------------------------------------------------- outputs

/// A fresh private output file: its parent must canonicalize outside any
/// git checkout, the file must not exist (no truncation, no following a
/// link: `O_EXCL`), and it's created `0600`.
fn create_private(path: &Path) -> R<File> {
    let name = path
        .file_name()
        .ok_or_else(|| err("output path has no file name"))?;
    let parent = match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p.to_path_buf(),
        _ => std::env::current_dir()?,
    };
    let parent = parent.canonicalize()?;
    for dir in parent.ancestors() {
        if dir.join(".git").symlink_metadata().is_ok() {
            return Err(err("output path is inside a git checkout; refusing"));
        }
    }
    Ok(OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(parent.join(name))?)
}

struct Journal {
    file: File,
}

impl Journal {
    fn create(path: &Path) -> R<Self> {
        Ok(Self {
            file: create_private(path)?,
        })
    }

    fn append(&mut self, mut rec: Value) -> R {
        if let Value::Object(m) = &mut rec {
            m.insert("at".to_owned(), json!(ts(OffsetDateTime::now_utc())));
        }
        writeln!(self.file, "{}", serde_json::to_string(&rec)?)?;
        self.file.sync_data()?;
        Ok(())
    }
}

// ---------------------------------------------------------------- pin

#[derive(Debug, Default, PartialEq, Eq)]
struct Summary {
    pinned: usize,
    pinned_then_woke: usize,
    refused: usize,
}

/// Share-locks the node row and the sandbox's executions, full snapshots
/// and their locations, so none of them can change until the caller's
/// transaction ends. The sandbox row stays unlocked: the store's write locks
/// it `FOR UPDATE` itself, on another connection. Inserts aren't fenced; the
/// post-write check catches them.
async fn fence(conn: &mut PgConnection, node: NodeId, sb: SandboxId) -> R {
    sqlx::query(sql!("SELECT 1 FROM nodes WHERE id = $1 FOR SHARE"))
        .bind(node)
        .fetch_all(&mut *conn)
        .await?;
    sqlx::query(sql!(
        "SELECT 1 FROM snapshots WHERE sandbox_id = $1 FOR SHARE"
    ))
    .bind(sb)
    .fetch_all(&mut *conn)
    .await?;
    sqlx::query(sql!(
        "SELECT 1 FROM snapshot_storage_locations
          WHERE snapshot_id IN (SELECT id FROM snapshots WHERE sandbox_id = $1)
            FOR SHARE"
    ))
    .bind(sb)
    .fetch_all(&mut *conn)
    .await?;
    sqlx::query(sql!(
        "SELECT 1 FROM sandbox_k8s_executions WHERE sandbox_id = $1 FOR SHARE"
    ))
    .bind(sb)
    .fetch_all(&mut *conn)
    .await?;
    Ok(())
}

async fn pin(
    pool: &PgPool,
    node: NodeId,
    al: &Allowlist,
    journal: &mut Journal,
    batch: usize,
) -> R<Summary> {
    if al.rows.len() > batch || batch > max_batch() {
        return Err(err(format!(
            "allowlist has {} rows; batch limit is {batch} (max {})",
            al.rows.len(),
            max_batch()
        )));
    }
    let db = Db::from(pool.clone());
    let mut sum = Summary::default();
    for a in &al.rows {
        let base = json!({
            "op": "pin", "node_id": node, "sandbox_id": a.sandbox_id,
            "evidence": a.evidence, "drain_started_at": ts(al.drain_started_at),
        });
        let mut rec = base.clone();
        set(&mut rec, "phase", json!("intent"));
        journal.append(rec)?;

        let mut t1 = pool.begin().await?;
        sqlx::query(sql!("SET TRANSACTION ISOLATION LEVEL READ COMMITTED"))
            .execute(&mut *t1)
            .await?;
        fence(&mut t1, node, a.sandbox_id).await?;
        let nf = node_facts(&mut t1, node).await?;
        let mut v = prove(&mut t1, node, nf.as_ref(), a.sandbox_id).await?;
        let node_ok = nf.as_ref().is_some_and(|n| {
            n.refusals().is_empty() && n.drain_started_at == Some(al.drain_started_at)
        });
        if v.evidence.as_deref() != Some(a.evidence.as_str()) {
            v.refusals.push("allowlist_evidence_changed".to_owned());
        }
        let before = v.row.as_ref().map(RowFacts::image);
        let (Some(capture), Some(token), true) = (v.capture, v.token, v.eligible() && node_ok)
        else {
            t1.rollback().await?;
            let mut rec = base;
            set(&mut rec, "phase", json!("refused"));
            set(&mut rec, "reasons", json!(v.refusals));
            set(&mut rec, "before", json!(before));
            journal.append(rec)?;
            println!("{}", v.line(node, Some(al.drain_started_at)));
            if !node_ok {
                return Err(err("node no longer drained as recorded; stopping"));
            }
            sum.refused += 1;
            continue;
        };

        // The write, while the fence holds.
        let res = restore_pin::pin_restore_source(
            &db,
            a.sandbox_id,
            LocalArtifactId::from_uuid(capture),
            token,
            Some(node),
        )
        .await;
        let pinned = match res {
            Ok(p) => p,
            Err(e) => {
                t1.rollback().await?;
                let mut rec = base;
                set(&mut rec, "phase", json!("error"));
                set(&mut rec, "error", json!(e.to_string()));
                journal.append(rec)?;
                return Err(err(format!(
                    "pin of {} failed; stopping: {e}",
                    a.sandbox_id
                )));
            }
        };

        // Verify under the same fence: the row holds the pin and the
        // selector a wake uses picks the pinned capture.
        let after = row_facts(&mut t1, a.sandbox_id).await?;
        let woke = after
            .as_ref()
            .is_some_and(|r| r.lifecycle_changed_at != token);
        let selected = match select_restore_source(
            &mut *t1,
            a.sandbox_id,
            RestoreSourceMode::PlacementFresh,
            RestoreSourcePlacement::Any,
        )
        .await?
        {
            RestoreSourceSelection::Selected(s) => sqlx::query_scalar::<_, Option<Uuid>>(sql!(
                "SELECT local_artifact_id FROM snapshots WHERE id = $1"
            ))
            .bind(s.snapshot_id.as_uuid())
            .fetch_optional(&mut *t1)
            .await?
            .flatten(),
            _ => None,
        };
        t1.commit().await?;
        let verified = after.as_ref().is_some_and(|r| {
            r.current_local_artifact_id == Some(capture)
                && r.current_local_artifact_kind.as_deref() == Some("full")
                && r.current_local_artifact_origin.as_deref() == Some("suspend")
        }) && selected == Some(capture);
        let mut rec = base;
        set(&mut rec, "phase", json!("after"));
        set(&mut rec, "pinned", json!(pinned));
        set(&mut rec, "woke_after_pin", json!(pinned && woke));
        set(&mut rec, "verified", json!(verified));
        set(&mut rec, "before", json!(before));
        set(
            &mut rec,
            "after",
            json!(after.as_ref().map(RowFacts::image)),
        );
        journal.append(rec)?;
        if pinned && woke {
            // A wake took the row right after the pin committed: not an
            // error; the wake restores the pinned capture.
            println!("sandbox={} pinned, then woke", a.sandbox_id);
            sum.pinned_then_woke += 1;
            continue;
        }
        if !pinned || !verified {
            return Err(err(format!(
                "pin of {} returned {pinned}, verified {verified}; stopping for manual review",
                a.sandbox_id
            )));
        }
        println!("sandbox={} pinned capture={capture}", a.sandbox_id);
        sum.pinned += 1;
    }
    Ok(sum)
}

// ---------------------------------------------------------------- cli

#[derive(Debug)]
struct Args {
    mode: String,
    node: NodeId,
    ids: Option<PathBuf>,
    allowlist: Option<PathBuf>,
    allowlist_out: Option<PathBuf>,
    journal: Option<PathBuf>,
    batch: usize,
    max_candidates: usize,
}

const USAGE: &str = "usage:
  drain_pin_tool [dry-run] --node-id N [--ids FILE] [--allowlist-out FILE] [--max-candidates K]
  drain_pin_tool pin --apply --node-id N --allowlist FILE --journal FILE [--batch-size B]
  the DB URL is read from DRAIN_PIN_DATABASE_URL";

fn parse_args(argv: &[String]) -> R<Args> {
    let mut it = argv.iter().peekable();
    let named = it.peek().is_some_and(|m| !m.starts_with("--"));
    let mode = if named {
        it.next().cloned().unwrap_or_default()
    } else {
        "dry-run".to_owned()
    };
    let allowed: &[&str] = match mode.as_str() {
        "dry-run" => &["--node-id", "--ids", "--allowlist-out", "--max-candidates"],
        "pin" => &[
            "--apply",
            "--node-id",
            "--allowlist",
            "--journal",
            "--batch-size",
        ],
        other => return Err(err(format!("unknown mode {other}\n{USAGE}"))),
    };
    let (mut node, mut apply) = (None, false);
    let mut a = Args {
        mode,
        node: NodeId::from_uuid(Uuid::nil()),
        ids: None,
        allowlist: None,
        allowlist_out: None,
        journal: None,
        batch: DEFAULT_BATCH,
        max_candidates: DEFAULT_MAX_CANDIDATES,
    };
    while let Some(flag) = it.next() {
        if !allowed.contains(&flag.as_str()) {
            return Err(err(format!("{flag} is not a {} flag\n{USAGE}", a.mode)));
        }
        if flag == "--apply" {
            apply = true;
            continue;
        }
        let val = it
            .next()
            .ok_or_else(|| err(format!("{flag} needs a value")))?;
        match flag.as_str() {
            "--node-id" => node = Some(NodeId::from_uuid(Uuid::parse_str(val)?)),
            "--ids" => a.ids = Some(PathBuf::from(val)),
            "--allowlist" => a.allowlist = Some(PathBuf::from(val)),
            "--allowlist-out" => a.allowlist_out = Some(PathBuf::from(val)),
            "--journal" => a.journal = Some(PathBuf::from(val)),
            "--batch-size" => a.batch = val.parse()?,
            _ => a.max_candidates = val.parse()?,
        }
    }
    a.node = node.ok_or_else(|| err(format!("--node-id is required\n{USAGE}")))?;
    if a.mode == "pin" && (!apply || a.allowlist.is_none() || a.journal.is_none()) {
        return Err(err("pin writes: pass --apply, --allowlist and --journal"));
    }
    if a.batch == 0 || a.batch > max_batch() {
        return Err(err(format!("--batch-size must be 1..={}", max_batch())));
    }
    if a.max_candidates == 0 || a.max_candidates > 4 * max_batch() {
        return Err(err(format!(
            "--max-candidates must be 1..={}",
            4 * max_batch()
        )));
    }
    Ok(a)
}

fn read_ids(path: &Path) -> R<Vec<SandboxId>> {
    let mut out = Vec::new();
    for line in std::fs::read_to_string(path)?.lines().map(str::trim) {
        if !line.is_empty() && !line.starts_with('#') {
            let first = line.split(',').next().unwrap_or(line);
            out.push(SandboxId::from_uuid(Uuid::parse_str(first)?));
        }
    }
    Ok(out)
}

async fn connect(read_only: bool) -> R<PgPool> {
    let url = std::env::var(URL_ENV).map_err(|_| err(format!("{URL_ENV} is not set")))?;
    let opts = PgConnectOptions::from_str(&url)
        .map_err(|_| err(format!("{URL_ENV} does not parse as a Postgres URL")))?
        .application_name("drain-pin-tool")
        .options([
            ("statement_timeout", STATEMENT_TIMEOUT_MS.to_string()),
            ("lock_timeout", LOCK_TIMEOUT_MS.to_string()),
            (
                "idle_in_transaction_session_timeout",
                IDLE_IN_TX_TIMEOUT_MS.to_string(),
            ),
            (
                "default_transaction_read_only",
                if read_only { "on" } else { "off" }.to_owned(),
            ),
        ]);
    drop(url);
    PgPoolOptions::new()
        .max_connections(2)
        .connect_with(opts)
        .await
        .map_err(|e| err(format!("database connect failed ({})", connect_kind(&e))))
}

/// The error's class only: never a string that could carry the URL.
fn connect_kind(e: &sqlx::Error) -> &'static str {
    match e {
        sqlx::Error::Io(_) => "io",
        sqlx::Error::Tls(_) => "tls",
        sqlx::Error::Database(_) => "database",
        sqlx::Error::PoolTimedOut => "pool timeout",
        sqlx::Error::Protocol(_) => "protocol",
        _ => "other",
    }
}

async fn run(argv: &[String]) -> R {
    let a = parse_args(argv)?;
    let node = a.node;
    if a.mode == "pin" {
        let (Some(al), Some(jp)) = (a.allowlist.as_deref(), a.journal.as_deref()) else {
            return Err(err(USAGE));
        };
        let al = parse_allowlist(&std::fs::read_to_string(al)?, node)?;
        let mut journal = Journal::create(jp)?;
        let pool = connect(false).await?;
        let s = pin(&pool, node, &al, &mut journal, a.batch).await?;
        println!(
            "# pinned={} pinned_then_woke={} refused={} of {}",
            s.pinned,
            s.pinned_then_woke,
            s.refused,
            al.rows.len()
        );
        return Ok(());
    }
    let mut out_file = a.allowlist_out.as_deref().map(create_private).transpose()?;
    let pool = connect(true).await?;
    let ids = a.ids.as_deref().map(read_ids).transpose()?;
    let out = dry_run(&pool, node, ids, a.max_candidates).await?;
    let d = out.drain_started_at;
    println!(
        "# node={node} drain_started_at={} node_refusals={}",
        d.map(ts).unwrap_or_else(|| "-".to_owned()),
        out.node_refusals.join(",")
    );
    for v in &out.verdicts {
        println!("{}", v.line(node, d));
    }
    let eligible = out.verdicts.iter().filter(|v| v.eligible()).count();
    println!(
        "# candidates={} eligible={eligible} refused={}",
        out.verdicts.len(),
        out.verdicts.len() - eligible
    );
    if let Some(f) = &mut out_file {
        f.write_all(allow_text(node, &out).as_bytes())?;
        f.sync_data()?;
    }
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    if let Err(e) = run(&argv).await {
        eprintln!("drain_pin_tool: {e}");
        std::process::exit(1);
    }
}

// ---------------------------------------------------------------- tests

/// Sets a field on a journal record (always a JSON object).
fn set(rec: &mut Value, key: &str, value: Value) {
    if let Some(obj) = rec.as_object_mut() {
        obj.insert(key.to_owned(), value);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, pg_test_db};
    use pplx_space_node_model::SubstrateKind;
    use pplx_space_test_env::TestResult;

    struct Scene {
        node: NodeId,
        other: NodeId,
        sb: SandboxId,
        capture: Uuid,
    }

    fn host() -> String {
        format!("w-{}", Uuid::now_v7())
    }

    async fn node(pool: &PgPool, host: &str) -> TestResult<NodeId> {
        let id = NodeId::new();
        sqlx::query(sql!("WITH n AS (INSERT INTO nodes (id, address, role, state, managed_by) VALUES ($1, '192.0.2.1'::INET, 'worker', 'ready', $2) RETURNING id) INSERT INTO node_k8s (node_id, k8s_node_name) SELECT id, $3 FROM n"))
            .bind(id)
            .bind(SubstrateKind::Kubernetes)
            .bind(host)
            .execute(pool)
            .await?;
        Ok(id)
    }

    async fn drain(pool: &PgPool, n: NodeId) -> TestResult {
        sqlx::query(sql!("UPDATE nodes SET drain_engine = 'v2', drain_phase = 'drained', drain_started_at = NOW() - INTERVAL '20 minutes', drain_status = '{\"report\": {\"reported_at\": 1, \"evacuated_grew_at\": 1, \"evacuated\": [], \"pending\": [], \"blocked\": [], \"unrecorded\": []}}'::jsonb WHERE id = $1"))
            .bind(n)
            .execute(pool)
            .await?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn snap(
        pool: &PgPool,
        sb: SandboxId,
        art: Uuid,
        state: &str,
        generation: Option<i64>,
        source: Option<NodeId>,
        mins_ago: i32,
    ) -> TestResult {
        sqlx::query(sql!("WITH s AS (INSERT INTO snapshots (id, sandbox_id, type, state, timestamp, local_artifact_id, artifact_kind, artifact_origin, generation, source_node_id, org_id) VALUES ($1, $2, 'full', $3, NOW() - make_interval(mins => $4::INT), $5, 'full', 'suspend', $6, $7, $8) RETURNING id) INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string, org_id) SELECT id, 's3://test/pin?region=us-east-1', $8 FROM s"))
            .bind(Uuid::now_v7())
            .bind(sb)
            .bind(state)
            .bind(mins_ago)
            .bind(art)
            .bind(generation)
            .bind(source)
            .bind(SEED_ORG_ID)
            .execute(pool)
            .await?;
        Ok(())
    }

    async fn exec(pool: &PgPool, sb: SandboxId, g: i64, host: &str) -> TestResult {
        sqlx::query(sql!("INSERT INTO sandbox_k8s_executions (sandbox_id, generation, pod_name, pod_namespace, k8s_node_name, state, active, created_at, terminated_at) VALUES ($1, $2, $3, 'ns', $4, 'terminated', FALSE, NOW() - INTERVAL '120 minutes', NOW())"))
            .bind(sb)
            .bind(g)
            .bind(format!("p-{sb}-{g}"))
            .bind(host)
            .execute(pool)
            .await?;
        Ok(())
    }

    async fn sandbox(pool: &PgPool, n: NodeId) -> TestResult<SandboxId> {
        let id = SandboxId::new();
        sqlx::query(sql!("INSERT INTO sandboxes (id, user_id, org_id, managed_by, lifecycle, network_policy_generation, target_node_id) VALUES ($1, $2::UUID, $3::UUID, $4, 'suspended', 1, $5)"))
            .bind(id)
            .bind(SEED_USER_ID)
            .bind(SEED_ORG_ID)
            .bind(SubstrateKind::Kubernetes)
            .bind(n)
            .execute(pool)
            .await?;
        Ok(id)
    }

    /// A paused sandbox on `n` captured during the drain: one execution on
    /// the node started before everything, an old unstamped capture (so the
    /// history is unordered when `unstamped`), and the drain capture at the
    /// execution's generation from the node after `drain_started_at`.
    async fn paused(
        pool: &PgPool,
        n: NodeId,
        host: &str,
        unstamped: bool,
    ) -> TestResult<(SandboxId, Uuid)> {
        let sb = sandbox(pool, n).await?;
        exec(pool, sb, 1, host).await?;
        if unstamped {
            snap(pool, sb, Uuid::now_v7(), "ready", None, None, 90).await?;
        }
        let capture = Uuid::now_v7();
        snap(pool, sb, capture, "ready", Some(1), Some(n), 10).await?;
        Ok((sb, capture))
    }

    async fn scene_with(pool: &PgPool, unstamped: bool) -> TestResult<Scene> {
        let host = host();
        let n = node(pool, &host).await?;
        let other = node(pool, &self::host()).await?;
        drain(pool, n).await?;
        let (sb, capture) = paused(pool, n, &host, unstamped).await?;
        Ok(Scene {
            node: n,
            other,
            sb,
            capture,
        })
    }

    async fn scene(pool: &PgPool) -> TestResult<Scene> {
        scene_with(pool, true).await
    }

    async fn verdict(pool: &PgPool, s: &Scene) -> TestResult<Verdict> {
        let run = dry_run(pool, s.node, Some(vec![s.sb]), 16).await?;
        Ok(run.verdicts.into_iter().next().ok_or("no verdict")?)
    }

    async fn allow(pool: &PgPool, s: &Scene) -> TestResult<Allowlist> {
        let run = dry_run(pool, s.node, None, 16).await?;
        parse_allowlist(&allow_text(s.node, &run), s.node)
    }

    async fn current(pool: &PgPool, sb: SandboxId) -> TestResult<Option<Uuid>> {
        let row = row_facts(&mut *pool.acquire().await?, sb).await?;
        Ok(row.ok_or("row")?.current_local_artifact_id)
    }

    async fn selection(pool: &PgPool, sb: SandboxId) -> TestResult<RestoreSourceSelection> {
        Ok(select_restore_source(
            pool,
            sb,
            RestoreSourceMode::PlacementFresh,
            RestoreSourcePlacement::Any,
        )
        .await?)
    }

    fn private_dir() -> TestResult<PathBuf> {
        let d = std::env::temp_dir().join(format!("drain-pin-tool-test-{}", Uuid::now_v7()));
        std::fs::create_dir(&d)?;
        Ok(d)
    }

    #[tokio::test(flavor = "current_thread")]
    async fn eligible_row_pins_through_the_store_and_the_selector_takes_it() -> TestResult {
        let db = pg_test_db().await?;
        let p = &db.pool;
        let s = scene(p).await?;
        let v = verdict(p, &s).await?;
        assert_eq!(v.refusals, Vec::<String>::new(), "{}", v.line(s.node, None));
        assert_eq!(v.capture, Some(s.capture));
        assert_eq!(selection(p, s.sb).await?, RestoreSourceSelection::Unordered);
        let al = allow(p, &s).await?;
        assert_eq!(al.rows.len(), 1);
        let dir = private_dir()?;
        let mut j = Journal::create(&dir.join("j.jsonl"))?;
        let sum = pin(p, s.node, &al, &mut j, 8).await?;
        assert_eq!(
            sum,
            Summary {
                pinned: 1,
                ..Summary::default()
            }
        );
        assert_eq!(current(p, s.sb).await?, Some(s.capture));
        let RestoreSourceSelection::Selected(sel) = selection(p, s.sb).await? else {
            return Err("selector did not select after the pin".into());
        };
        let art: Option<Uuid> = sqlx::query_scalar(sql!(
            "SELECT local_artifact_id FROM snapshots WHERE id = $1"
        ))
        .bind(sel.snapshot_id.as_uuid())
        .fetch_one(p)
        .await?;
        assert_eq!(art, Some(s.capture));
        let text = std::fs::read_to_string(dir.join("j.jsonl"))?;
        let phases: Vec<String> = text
            .lines()
            .map(|l| {
                serde_json::from_str::<Value>(l)
                    .map(|v| v["phase"].as_str().unwrap_or("").to_owned())
            })
            .collect::<Result<_, _>>()?;
        assert_eq!(phases, ["intent", "after"]);
        // A second run refuses: already pinned (and the evidence moved).
        let mut j2 = Journal::create(&dir.join("j2.jsonl"))?;
        let again = pin(p, s.node, &al, &mut j2, 8).await?;
        assert_eq!(
            again,
            Summary {
                refused: 1,
                ..Summary::default()
            }
        );
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn each_refusal_reason() -> TestResult {
        let db = pg_test_db().await?;
        let p = &db.pool;
        // (mutation, the reason it must produce). $1 sandbox, $2 node, $3
        // other node, $4 capture artifact; every statement names all four.
        let cases: &[(&'static str, &str)] = &[
            (
                sql!(
                    "UPDATE sandboxes SET lifecycle = 'stopped' WHERE id = $1 AND $2::UUID IS NOT NULL AND $3::UUID IS NOT NULL AND $4::UUID IS NOT NULL"
                ),
                "lifecycle_not_suspended(stopped)",
            ),
            (
                sql!(
                    "UPDATE sandboxes SET current_local_artifact_id = $4, current_local_artifact_kind = 'full', current_local_artifact_origin = 'suspend' WHERE id = $1 AND $2::UUID IS NOT NULL AND $3::UUID IS NOT NULL"
                ),
                "already_pinned",
            ),
            (
                sql!(
                    "UPDATE sandboxes SET current_local_artifact_id = $4, current_local_artifact_kind = 'disk', current_local_artifact_origin = 'stop' WHERE id = $1 AND $2::UUID IS NOT NULL AND $3::UUID IS NOT NULL"
                ),
                "memory_dropped_disk_pin",
            ),
            (
                sql!(
                    "UPDATE sandboxes SET active_node_id = $2 WHERE id = $1 AND $3::UUID IS NOT NULL AND $4::UUID IS NOT NULL"
                ),
                "active_node_set",
            ),
            (
                sql!(
                    "UPDATE sandboxes SET target_node_id = $3 WHERE id = $1 AND $2::UUID IS NOT NULL AND $4::UUID IS NOT NULL"
                ),
                "target_not_this_node",
            ),
            (
                sql!(
                    "UPDATE sandboxes SET evacuation_restore_target = 'paused' WHERE id = $1 AND $2::UUID IS NOT NULL AND $3::UUID IS NOT NULL AND $4::UUID IS NOT NULL"
                ),
                "evacuation_restore_target_set",
            ),
            (
                sql!(
                    "UPDATE sandbox_k8s_executions SET active = TRUE, terminated_at = NULL WHERE sandbox_id = $1 AND $2::UUID IS NOT NULL AND $3::UUID IS NOT NULL AND $4::UUID IS NOT NULL"
                ),
                "active_execution",
            ),
            (
                sql!(
                    "UPDATE sandbox_k8s_executions SET k8s_node_name = 'elsewhere' WHERE sandbox_id = $1 AND $2::UUID IS NOT NULL AND $3::UUID IS NOT NULL AND $4::UUID IS NOT NULL"
                ),
                "newest_execution_not_on_this_node",
            ),
            (
                sql!(
                    "DELETE FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND $2::UUID IS NOT NULL AND $3::UUID IS NOT NULL AND $4::UUID IS NOT NULL"
                ),
                "no_execution_history",
            ),
            (
                sql!(
                    "INSERT INTO sandbox_k8s_executions (sandbox_id, generation, pod_name, pod_namespace, k8s_node_name, state, active, terminated_at) SELECT $1, 2, 'p2-' || $1::TEXT, 'ns', 'elsewhere', 'terminated', FALSE, NOW() WHERE $2::UUID IS NOT NULL AND $3::UUID IS NOT NULL AND $4::UUID IS NOT NULL"
                ),
                "no_drain_capture",
            ),
            (
                sql!(
                    "UPDATE snapshots SET source_node_id = $3 WHERE sandbox_id = $1 AND local_artifact_id = $4 AND $2::UUID IS NOT NULL"
                ),
                "no_drain_capture",
            ),
            (
                sql!(
                    "UPDATE snapshots SET state = 'deleting' WHERE sandbox_id = $1 AND local_artifact_id = $4 AND $2::UUID IS NOT NULL AND $3::UUID IS NOT NULL"
                ),
                "no_drain_capture",
            ),
            (
                sql!(
                    "UPDATE snapshot_storage_locations SET orphaned_at = NOW() WHERE snapshot_id IN (SELECT id FROM snapshots WHERE sandbox_id = $1 AND local_artifact_id = $4) AND $2::UUID IS NOT NULL AND $3::UUID IS NOT NULL"
                ),
                "no_drain_capture",
            ),
            (
                sql!(
                    "UPDATE nodes SET drain_started_at = NOW() WHERE id = $2 AND $1::UUID IS NOT NULL AND $3::UUID IS NOT NULL AND $4::UUID IS NOT NULL"
                ),
                "capture_registered_before_drain",
            ),
            // A second drain-capture row, of another artifact, with a live location.
            (
                sql!(
                    "WITH s AS (INSERT INTO snapshots (sandbox_id, type, state, timestamp, local_artifact_id, artifact_kind, artifact_origin, generation, source_node_id, org_id) SELECT $1, 'full', 'ready', NOW() - INTERVAL '5 minutes', gen_random_uuid(), 'full', 'suspend', 1, $2, org_id FROM sandboxes WHERE id = $1 AND $3::UUID IS NOT NULL AND $4::UUID IS NOT NULL RETURNING id, org_id) INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string, org_id) SELECT id, 's3://test/pin2?region=us-east-1', org_id FROM s"
                ),
                "multiple_drain_captures",
            ),
            // A second ready backup row of the same artifact, with a live location.
            (
                sql!(
                    "WITH s AS (INSERT INTO snapshots (sandbox_id, type, state, timestamp, local_artifact_id, artifact_kind, artifact_origin, generation, source_node_id, org_id) SELECT $1, 'full', 'ready', NOW() - INTERVAL '5 minutes', $4, 'full', 'suspend', 1, $2, org_id FROM sandboxes WHERE id = $1 AND $3::UUID IS NOT NULL RETURNING id, org_id) INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string, org_id) SELECT id, 's3://test/pin3?region=us-east-1', org_id FROM s"
                ),
                "multiple_drain_captures",
            ),
            (
                sql!(
                    "INSERT INTO snapshots (sandbox_id, type, state, timestamp, local_artifact_id, artifact_kind, artifact_origin, source_node_id, org_id) SELECT $1, 'full', 'ready', NOW() - INTERVAL '1 minute', gen_random_uuid(), 'full', 'suspend', $3, org_id FROM sandboxes WHERE id = $1 AND $2::UUID IS NOT NULL AND $4::UUID IS NOT NULL"
                ),
                "newer_snapshot",
            ),
            (
                sql!(
                    "INSERT INTO snapshots (sandbox_id, type, state, timestamp, local_artifact_id, artifact_kind, artifact_origin, generation, source_node_id, org_id) SELECT $1, 'full', 'creating', NOW() - INTERVAL '60 minutes', gen_random_uuid(), 'full', 'suspend', 1, $3, org_id FROM sandboxes WHERE id = $1 AND $2::UUID IS NOT NULL AND $4::UUID IS NOT NULL"
                ),
                "creating_snapshot",
            ),
            (
                sql!(
                    "INSERT INTO snapshots (sandbox_id, type, state, timestamp, local_artifact_id, artifact_kind, artifact_origin, generation, source_node_id, org_id) SELECT $1, 'full', 'ready', NOW() - INTERVAL '60 minutes', gen_random_uuid(), 'full', 'suspend', 7, $3, org_id FROM sandboxes WHERE id = $1 AND $2::UUID IS NOT NULL AND $4::UUID IS NOT NULL"
                ),
                "generation_above_max",
            ),
            (
                sql!(
                    "UPDATE nodes SET drain_phase = 'draining' WHERE id = $2 AND $1::UUID IS NOT NULL AND $3::UUID IS NOT NULL AND $4::UUID IS NOT NULL"
                ),
                "node_not_drained(draining)",
            ),
            (
                sql!(
                    "UPDATE nodes SET drain_engine = NULL WHERE id = $2 AND $1::UUID IS NOT NULL AND $3::UUID IS NOT NULL AND $4::UUID IS NOT NULL"
                ),
                "node_not_v2_drain",
            ),
            (
                sql!(
                    "UPDATE nodes SET drain_status = '{\"report\": {}}'::jsonb WHERE id = $2 AND $1::UUID IS NOT NULL AND $3::UUID IS NOT NULL AND $4::UUID IS NOT NULL"
                ),
                "node_report_missing",
            ),
            (
                sql!(
                    "UPDATE nodes SET drain_status = NULL WHERE id = $2 AND $1::UUID IS NOT NULL AND $3::UUID IS NOT NULL AND $4::UUID IS NOT NULL"
                ),
                "node_report_missing",
            ),
            (
                sql!(
                    "UPDATE nodes SET drain_status = jsonb_set(drain_status, '{report,blocked}', '[{\"sandbox_id\": \"x\"}]'::jsonb) WHERE id = $2 AND $1::UUID IS NOT NULL AND $3::UUID IS NOT NULL AND $4::UUID IS NOT NULL"
                ),
                "node_report_not_finished",
            ),
            (
                sql!(
                    "UPDATE nodes SET drain_status = jsonb_set(drain_status, '{report,unrecorded}', '[{\"sandbox_id\": \"x\"}]'::jsonb) WHERE id = $2 AND $1::UUID IS NOT NULL AND $3::UUID IS NOT NULL AND $4::UUID IS NOT NULL"
                ),
                "node_report_not_finished",
            ),
        ];
        let mut failures = Vec::new();
        for (q, reason) in cases {
            let s = scene(p).await?;
            let base = verdict(p, &s).await?;
            if !base.refusals.is_empty() {
                failures.push(format!("{reason}: baseline refused {:?}", base.refusals));
                continue;
            }
            let n = sqlx::query(*q)
                .bind(s.sb)
                .bind(s.node)
                .bind(s.other)
                .bind(s.capture)
                .execute(p)
                .await?
                .rows_affected();
            if n == 0 {
                failures.push(format!("{reason}: mutation changed nothing"));
                continue;
            }
            let v = verdict(p, &s).await?;
            if !v.refusals.iter().any(|r| r.starts_with(reason)) || v.eligible() {
                failures.push(format!("{reason}: got {:?}", v.refusals));
            }
        }
        // An ordered history: the selector restores it unpinned.
        let s = scene_with(p, false).await?;
        let v = verdict(p, &s).await?;
        if !v.refusals.iter().any(|r| r == "selector_not_unordered") {
            failures.push(format!("selector_not_unordered: got {:?}", v.refusals));
        }
        let s = scene(p).await?;
        let run = dry_run(p, s.node, Some(vec![SandboxId::new()]), 4).await?;
        let missing = run
            .verdicts
            .first()
            .map(|v| v.refusals.clone())
            .unwrap_or_default();
        if !missing.iter().any(|r| r == "sandbox_missing") {
            failures.push(format!("sandbox_missing: got {missing:?}"));
        }
        let run = dry_run(p, NodeId::new(), Some(vec![s.sb]), 4).await?;
        let nomiss = run
            .verdicts
            .first()
            .map(|v| v.refusals.clone())
            .unwrap_or_default();
        if nomiss != ["node_missing"] {
            failures.push(format!("node_missing: got {nomiss:?}"));
        }
        assert!(failures.is_empty(), "{failures:#?}");
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn pin_stops_when_node_not_drained_and_refuses_drift() -> TestResult {
        let db = pg_test_db().await?;
        let p = &db.pool;
        let dir = private_dir()?;
        let s = scene(p).await?;
        let al = allow(p, &s).await?;
        sqlx::query(sql!(
            "UPDATE nodes SET drain_phase = 'terminating' WHERE id = $1"
        ))
        .bind(s.node)
        .execute(p)
        .await?;
        let mut j = Journal::create(&dir.join("a.jsonl"))?;
        let e = pin(p, s.node, &al, &mut j, 8)
            .await
            .expect_err("node not drained");
        assert!(e.to_string().contains("no longer drained"), "{e}");
        assert_eq!(current(p, s.sb).await?, None);

        // The lifecycle token moved in the database since the dry run.
        let s2 = scene(p).await?;
        let al2 = allow(p, &s2).await?;
        for lc in ["restoring", "suspended"] {
            sqlx::query(sql!("UPDATE sandboxes SET lifecycle = $2 WHERE id = $1"))
                .bind(s2.sb)
                .bind(lc)
                .execute(p)
                .await?;
        }
        let mut j2 = Journal::create(&dir.join("b.jsonl"))?;
        let sum = pin(p, s2.node, &al2, &mut j2, 8).await?;
        assert_eq!(
            sum,
            Summary {
                refused: 1,
                ..Summary::default()
            }
        );
        assert_eq!(current(p, s2.sb).await?, None);
        let text = std::fs::read_to_string(dir.join("b.jsonl"))?;
        assert!(text.contains("allowlist_evidence_changed"), "{text}");

        // Bounds and inputs.
        let e = pin(p, s2.node, &al2, &mut j2, 0).await.expect_err("batch");
        assert!(e.to_string().contains("batch limit"), "{e}");
        let e = parse_allowlist(
            &allow_text(s2.node, &dry_run(p, s2.node, None, 4).await?),
            NodeId::new(),
        )
        .expect_err("header");
        assert!(e.to_string().contains("header"), "{e}");
        let e = parse_allowlist(
            &format!(
                "{HEADER} node={} drain_started_at={}\n",
                s2.node,
                ts(OffsetDateTime::now_utc())
            ),
            s2.node,
        )
        .expect_err("empty");
        assert!(e.to_string().contains("no rows"), "{e}");
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    /// The proof-to-write window: while `pin` holds its fence, a drain
    /// phase flip on another connection can't commit.
    #[tokio::test(flavor = "current_thread")]
    async fn fence_blocks_an_intervening_drain_phase_flip() -> TestResult {
        let db = pg_test_db().await?;
        let p = &db.pool;
        let s = scene(p).await?;
        let mut t1 = p.begin().await?;
        fence(&mut t1, s.node, s.sb).await?;
        let mut other = p.acquire().await?;
        sqlx::query(sql!("SET lock_timeout = '200ms'"))
            .execute(&mut *other)
            .await?;
        let e = sqlx::query(sql!(
            "UPDATE nodes SET drain_phase = 'terminating' WHERE id = $1"
        ))
        .bind(s.node)
        .execute(&mut *other)
        .await
        .expect_err("the fence must block the flip");
        let code = e
            .as_database_error()
            .and_then(|d| d.code())
            .map(|c| c.into_owned());
        assert_eq!(code.as_deref(), Some("55P03"), "{e}");
        let e = sqlx::query(sql!("UPDATE snapshot_storage_locations SET orphaned_at = NOW() WHERE snapshot_id IN (SELECT id FROM snapshots WHERE sandbox_id = $1)"))
            .bind(s.sb)
            .execute(&mut *other)
            .await
            .expect_err("the fence must block orphaning the capture");
        assert!(e.as_database_error().is_some(), "{e}");
        t1.rollback().await?;
        sqlx::query(sql!(
            "UPDATE nodes SET drain_phase = 'terminating' WHERE id = $1"
        ))
        .bind(s.node)
        .execute(&mut *other)
        .await?;
        Ok(())
    }

    #[test]
    fn outputs_are_fresh_private_and_outside_git() -> TestResult {
        let dir = private_dir()?;
        let f = dir.join("out.csv");
        drop(create_private(&f)?);
        let mode = std::os::unix::fs::PermissionsExt::mode(&std::fs::metadata(&f)?.permissions());
        assert_eq!(mode & 0o777, 0o600);
        let e = create_private(&f).expect_err("existing file");
        assert!(e.to_string().to_lowercase().contains("exist"), "{e}");
        std::os::unix::fs::symlink(&f, dir.join("link.csv"))?;
        create_private(&dir.join("link.csv")).expect_err("symlink");
        let repo = dir.join("repo");
        std::fs::create_dir_all(repo.join(".git"))?;
        std::fs::create_dir_all(repo.join("sub"))?;
        let e = create_private(&repo.join("sub/j.jsonl")).expect_err("inside git");
        assert!(e.to_string().contains("git checkout"), "{e}");
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    #[test]
    fn cli_rejects_missing_apply_and_foreign_flags() {
        let a = |v: &[&str]| parse_args(&v.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>());
        let n = "00000000-0000-0000-0000-000000000001";
        assert!(a(&["--node-id", n]).is_ok_and(|a| a.mode == "dry-run"));
        let e = a(&["pin", "--node-id", n, "--allowlist", "x", "--journal", "y"])
            .expect_err("no apply");
        assert!(e.to_string().contains("--apply"), "{e}");
        let e = a(&["pin", "--apply", "--node-id", n, "--ids", "x"]).expect_err("ids on pin");
        assert!(e.to_string().contains("not a pin flag"), "{e}");
        let e = a(&["--node-id", n, "--apply"]).expect_err("apply on dry-run");
        assert!(e.to_string().contains("not a dry-run flag"), "{e}");
        let e = a(&[
            "pin",
            "--apply",
            "--node-id",
            n,
            "--allowlist",
            "x",
            "--journal",
            "y",
            "--batch-size",
            "257",
        ])
        .expect_err("ceiling");
        assert!(e.to_string().contains("batch-size"), "{e}");
    }
}
