//! One-time drain pin tool: a committed operator example, not part of any
//! service. An operator runs it once per v2 node, under the deployment's
//! change approval, while the node is `draining` and its stored report
//! holds a sandbox unrecorded because "a wake refuses unordered captures":
//! the controller never records such a sandbox, so the node never reaches
//! `drained` without the pin, and the pin is what lets the drain finish.
//! On a `draining` node the report is open by definition; each candidate
//! must be listed in `evacuated` with the capture the tool pins and in
//! `unrecorded` with exactly the store's unordered hold for that capture
//! (`evacuation_verdict::unordered_held`), and in neither `pending` nor
//! `blocked`. Another unrecorded reason is no candidate: it is listed and
//! left alone. The report must be this drain's and at most
//! [`REPORT_FRESH_SECS`] old. Undraining the node without pinning leaves
//! these sandboxes refusing wakes.
//!
//! A node already `drained` or `terminating` (its report finished) is
//! accepted too, as before. Its window is guaranteed only while nothing has
//! requested `:terminate` for the node; a node already `terminating` can
//! still be pinned, promptly, while the tool accepts it. Once the controller
//! lets the node go, the tool refuses it, and its rows that are still
//! unordered and unpinned keep refusing wakes. See "Pin captures after a v2
//! drain" in `docs/troubleshooting.md`.
//!
//! Pins a `suspended`, unpinned sandbox whose restore refuses as unordered
//! to the full suspend capture its own v2 node took during the drain,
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
//!   that nothing the proof rests on moved and the restore selector picks the
//!   pinned capture. On a `draining` node it then asks the evacuation
//!   verdict the controller records by, for the reported capture, and
//!   journals the answer on every end after the pin, a woken row's too; a
//!   pin it still holds for, woken or not, is kept and reported.
//!   Every row's end is journaled; a stop doesn't undo a pin that committed.
//!   A node that moved from `draining` to `drained` to `terminating` since
//!   the dry run is no drift; one that left the drain stops the run. A row
//!   that no longer names the node is refused, and the run goes on.
//!
//! Exit status: 0 when the run left nothing refused, unpinned or still held,
//! 2 when it finished with a candidate refused or left unpinned, or a pin
//! the evacuation verdict still holds for (or, for a dry run, the node
//! failing its own checks), 1 on an error or a stop. A `draining` node's
//! open entries for other sandboxes, and its rows that are no candidate,
//! don't count. A `pin` run's 0 covers only its allowlist; only a dry run's
//! 0 says the node has no candidate left.
//!
//! The connection string comes from `DRAIN_PIN_DATABASE_URL` and is never
//! printed.

use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::LazyLock;

use pplx_space_accounts::NodeId;
use pplx_space_postgres_pool::{Db, DbError, DbErrorKind};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_portability::capture_registered_at;
use pplx_space_sandbox_store::drain_terminate::evacuation_verdict::{
    EvacuationVerdict, ReportedEvacuation, evacuation_verdicts, unordered_held,
};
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
/// How old, by the database clock, a `draining` node's stored report may be.
/// The v2 loop calls a draining node and stores its whole report on every
/// tick: every 5 s (`node_drain::DEFAULT_TICK`), each tick bounded by its
/// endpoint lookup (30 s) and `DrainNode` call (60 s), so a report the loop
/// still stores is at most about 95 s old. A tick whose call is aborted,
/// fails or whose cordon finds another Node stores nothing; 300 s leaves room
/// for a few of those before a report reads stale. A stale one may predate
/// what the controller now holds the sandbox for, so the node is refused.
const REPORT_FRESH_SECS: i64 = 300;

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
    /// `drain_status.report.evacuated` as stored: SQL NULL when the key is
    /// absent, JSON `null` when it is null.
    evacuated: Option<Value>,
    /// `drain_status.report.pending`, `.blocked` and `.unrecorded`, as
    /// stored, read like `evacuated`.
    pending: Option<Value>,
    blocked: Option<Value>,
    unrecorded: Option<Value>,
    /// `drain_status.generation` as stored, and the generation the drain
    /// that started at `drain_started_at` wrote (`start_v2_drain`).
    generation: Option<Value>,
    drain_generation: Option<i64>,
    /// The report's `reported_at`, when it has one ([`node_facts`]); the
    /// drain's start in Unix seconds; the database clock's now.
    reported_at: Option<i64>,
    drain_started_secs: Option<i64>,
    db_now: i64,
}

/// One `drain_status.report.unrecorded` entry (`StoredV2Unrecorded`).
#[derive(Clone, Debug, PartialEq, Eq)]
struct Unrecorded {
    sandbox_id: String,
    reason: String,
}

/// The entries of a stored report list: an absent list is empty, as
/// `StoredV2Report` defaults it; one that isn't an array is malformed.
fn list(v: &Option<Value>) -> Result<&[Value], ()> {
    match v {
        None => Ok(&[]),
        Some(Value::Array(entries)) => Ok(entries),
        Some(_) => Err(()),
    }
}

/// One `drain_status.report.evacuated` entry (`StoredV2Evacuated`).
#[derive(Clone, Debug, PartialEq, Eq)]
struct Evacuated {
    sandbox_id: Uuid,
    artifact_kind: String,
    artifact_id: Uuid,
}

impl NodeFacts {
    /// The report's evacuated entries. An absent list is empty, as
    /// `StoredV2Report` defaults it; a list that isn't an array, or an entry
    /// missing a field the report requires (or holding a null or a non-UUID
    /// id), is malformed.
    fn evacuated(&self) -> Result<Vec<Evacuated>, ()> {
        let entries = match &self.evacuated {
            None => return Ok(Vec::new()),
            Some(Value::Array(entries)) => entries,
            Some(_) => return Err(()),
        };
        entries
            .iter()
            .map(|e| {
                let field = |k: &str| e.get(k).and_then(Value::as_str).ok_or(());
                Ok(Evacuated {
                    sandbox_id: Uuid::parse_str(field("sandbox_id")?).map_err(|_| ())?,
                    artifact_kind: field("artifact_kind")?.to_owned(),
                    artifact_id: Uuid::parse_str(field("artifact_id")?).map_err(|_| ())?,
                })
            })
            .collect()
    }

    /// The node is still `draining`: its report is by definition not
    /// finished, and each candidate must be the one the controller holds
    /// for the unordered refusal ([`Self::draining_hold`]).
    fn draining(&self) -> bool {
        self.drain_phase.as_deref() == Some("draining")
    }

    /// The report's unrecorded entries; malformed as for `evacuated`.
    fn unrecorded(&self) -> Result<Vec<Unrecorded>, ()> {
        list(&self.unrecorded)?
            .iter()
            .map(|e| {
                let field = |k: &str| e.get(k).and_then(Value::as_str).ok_or(());
                Ok(Unrecorded {
                    sandbox_id: field("sandbox_id")?.to_owned(),
                    reason: field("reason")?.to_owned(),
                })
            })
            .collect()
    }

    /// The sandboxes whose every unrecorded entry is the unordered hold of
    /// the one full capture `evacuated` names for them: the only ones a
    /// `draining` node's dry run takes as candidates, so a hold for another
    /// reason never counts toward `--max-candidates`.
    fn unordered_held_ids(&self) -> Vec<Uuid> {
        let unrecorded = self.unrecorded().unwrap_or_default();
        let evacuated = self.evacuated().unwrap_or_default();
        let mut ids: Vec<Uuid> = unrecorded
            .iter()
            .filter_map(|u| Uuid::parse_str(&u.sandbox_id).ok())
            .collect();
        ids.sort_unstable();
        ids.dedup();
        ids.retain(|id| {
            let held = match evacuated
                .iter()
                .filter(|e| e.sandbox_id == *id)
                .collect::<Vec<_>>()
                .as_slice()
            {
                [e] if e.artifact_kind == "full" => unordered_held(e.artifact_id),
                _ => return false,
            };
            unrecorded
                .iter()
                .filter(|u| Uuid::parse_str(&u.sandbox_id).ok() == Some(*id))
                .all(|u| u.reason == held)
        });
        ids
    }

    /// The open lists' lengths: pending, blocked, unrecorded.
    fn open_counts(&self) -> (usize, usize, usize) {
        let n = |v: &Option<Value>| list(v).map_or(0, <[Value]>::len);
        (n(&self.pending), n(&self.blocked), n(&self.unrecorded))
    }

    /// The stored report's age by the database clock, when it has a stamp.
    fn report_age_secs(&self) -> Option<i64> {
        self.has_report
            .then_some(self.reported_at)
            .flatten()
            .map(|at| self.db_now.saturating_sub(at))
    }

    /// The stored report is this drain's: `start_v2_drain` rewrote
    /// `drain_status` whole with the generation of the drain that started
    /// at `drain_started_at`, and the loop stores a report only under the
    /// row's current generation, stamped by the same clock after the start.
    fn report_is_this_drains(&self) -> bool {
        let generation = self.generation.as_ref().and_then(Value::as_i64);
        generation.is_some()
            && generation == self.drain_generation
            && matches!(
                (self.reported_at, self.drain_started_secs),
                (Some(at), Some(start)) if at >= start
            )
    }

    /// Why `sb`, on a `draining` node, isn't the candidate the tool pins:
    /// the stored report must hold it unrecorded for exactly the unordered
    /// refusal of the capture its `evacuated` entry names, and list it
    /// neither pending nor blocked. The second value is whether the row is
    /// no candidate at all: unrecorded for another reason, or not
    /// unrecorded; the tool leaves those alone and they don't fail a dry
    /// run. A report with no single full `evacuated` entry for the row, or
    /// whose hold names `capture` while `evacuated` names another, refuses
    /// it as a candidate.
    fn draining_hold(&self, sb: SandboxId, capture: Option<Uuid>) -> (Vec<String>, bool) {
        let mut r = Vec::new();
        let id = sb.to_string();
        let sbu = sb.as_uuid();
        let names = |e: &Value| {
            e.get("sandbox_id")
                .and_then(Value::as_str)
                .and_then(|s| Uuid::parse_str(s).ok())
                == Some(sbu)
        };
        if list(&self.pending).is_ok_and(|l| l.iter().any(names)) {
            r.push("report_lists_pending".to_owned());
        }
        // A blocked entry is node-wide and carries only a reason; one that
        // names the sandbox, by a field or in its text, is about it.
        if list(&self.blocked).is_ok_and(|l| {
            l.iter().any(|e| {
                names(e)
                    || e.get("reason")
                        .and_then(Value::as_str)
                        .is_some_and(|t| t.contains(&id))
            })
        }) {
            r.push("report_lists_blocked".to_owned());
        }
        let Ok(unrecorded) = self.unrecorded() else {
            r.push("node_report_malformed".to_owned());
            return (r, false);
        };
        let mine: Vec<&Unrecorded> = unrecorded
            .iter()
            .filter(|u| Uuid::parse_str(&u.sandbox_id).ok() == Some(sbu))
            .collect();
        let evacuated: Vec<Evacuated> = self
            .evacuated()
            .unwrap_or_default()
            .into_iter()
            .filter(|e| e.sandbox_id == sbu)
            .collect();
        if mine.is_empty() {
            r.push("report_not_unrecorded".to_owned());
            return (r, true);
        }
        let held = match evacuated.as_slice() {
            [e] if e.artifact_kind == "full" => unordered_held(e.artifact_id),
            _ => {
                r.push("report_evacuated_entry_not_one_full".to_owned());
                return (r, false);
            }
        };
        let held_for_capture = capture.map(unordered_held);
        let other: Vec<&&Unrecorded> = mine.iter().filter(|u| u.reason != held).collect();
        if other
            .iter()
            .any(|u| held_for_capture.as_deref() == Some(u.reason.as_str()))
        {
            // The hold is this capture's, the evacuated entry another's.
            r.push("report_hold_names_another_capture".to_owned());
            return (r, false);
        }
        if !other.is_empty() {
            for u in &other {
                r.push(format!("unrecorded_other_hold({:?})", u.reason));
            }
            return (r, true);
        }
        (r, false)
    }

    fn refusals(&self) -> Vec<String> {
        let mut r = Vec::new();
        if self.drain_engine.as_deref() != Some("v2") {
            r.push("node_not_v2_drain".to_owned());
        }
        // `terminating` too: a rollout may request `:terminate` as soon as
        // the node shows `drained`, and the row keeps the drain's columns
        // and stored report until the controller lets the node go. And
        // `draining`: a node whose report holds a sandbox for the unordered
        // refusal never finishes without the pin.
        if !matches!(
            self.drain_phase.as_deref(),
            Some("draining" | "drained" | "terminating")
        ) {
            r.push(format!(
                "node_not_drained_or_terminating({})",
                self.drain_phase.as_deref().unwrap_or("none")
            ));
        }
        if self.drain_started_at.is_none() {
            r.push("node_drain_started_at_missing".to_owned());
        }
        if !self.has_report {
            r.push("node_report_missing".to_owned());
        } else if self.draining() {
            if !self.report_is_this_drains() {
                r.push("node_report_not_this_drain".to_owned());
            } else if let Some(age) = self.report_age_secs()
                && !(0..=REPORT_FRESH_SECS).contains(&age)
            {
                r.push(format!("node_report_stale({age}s)"));
            }
            if [&self.pending, &self.blocked, &self.unrecorded]
                .iter()
                .any(|l| list(l).is_err())
                || self.unrecorded().is_err()
            {
                r.push("node_report_malformed".to_owned());
            }
        } else if self.report_open != 0 {
            r.push("node_report_not_finished".to_owned());
        }
        if self.has_report && self.evacuated().is_err() {
            r.push("node_report_malformed".to_owned());
        }
        r.dedup();
        if self.k8s_node_name.is_none() {
            r.push("node_k8s_name_missing".to_owned());
        }
        r
    }
}

/// A present report is an object with the two stamps `StoredV2Report`
/// requires, `reported_at` and `evacuated_grew_at`, each an `i64` the
/// controller always writes: a JSON integer in range, never null. A null, a
/// string or a fraction is no report the controller wrote. Finished means
/// `pending`, `blocked` and `unrecorded` are empty
/// (`StoredV2Report::finished`); a `draining` node's isn't, and is read
/// list by list. The drain's generation and start mirror `start_v2_drain`'s
/// expressions, and the clock is the database's, which stamps the report.
/// The pin run reads it under its share lock on the node row.
async fn node_facts(conn: &mut PgConnection, node: NodeId) -> R<Option<NodeFacts>> {
    Ok(sqlx::query_as::<_, NodeFacts>(sql!(
        "SELECT n.drain_engine, n.drain_phase, n.drain_started_at,
                COALESCE(CASE
                    WHEN jsonb_typeof(n.drain_status -> 'report') = 'object'
                     AND jsonb_typeof(n.drain_status -> 'report' -> 'reported_at') = 'number'
                     AND jsonb_typeof(n.drain_status -> 'report' -> 'evacuated_grew_at') = 'number'
                    THEN (n.drain_status -> 'report' ->> 'reported_at')::NUMERIC % 1 = 0
                     AND (n.drain_status -> 'report' ->> 'reported_at')::NUMERIC
                         BETWEEN -9223372036854775808 AND 9223372036854775807
                     AND (n.drain_status -> 'report' ->> 'evacuated_grew_at')::NUMERIC % 1 = 0
                     AND (n.drain_status -> 'report' ->> 'evacuated_grew_at')::NUMERIC
                         BETWEEN -9223372036854775808 AND 9223372036854775807
                    ELSE FALSE
                END, FALSE) AS has_report,
                jsonb_array_length(COALESCE(n.drain_status -> 'report' -> 'pending', '[]'::jsonb))
                  + jsonb_array_length(COALESCE(n.drain_status -> 'report' -> 'blocked', '[]'::jsonb))
                  + jsonb_array_length(COALESCE(n.drain_status -> 'report' -> 'unrecorded', '[]'::jsonb))
                  AS report_open,
                nk.k8s_node_name,
                n.drain_status -> 'report' -> 'evacuated' AS evacuated,
                n.drain_status -> 'report' -> 'pending' AS pending,
                n.drain_status -> 'report' -> 'blocked' AS blocked,
                n.drain_status -> 'report' -> 'unrecorded' AS unrecorded,
                n.drain_status -> 'generation' AS generation,
                (EXTRACT(EPOCH FROM n.drain_started_at) * 1000000)::BIGINT AS drain_generation,
                CASE WHEN jsonb_typeof(n.drain_status -> 'report' -> 'reported_at') = 'number'
                     THEN CASE WHEN (n.drain_status -> 'report' ->> 'reported_at')::NUMERIC % 1 = 0
                                AND (n.drain_status -> 'report' ->> 'reported_at')::NUMERIC
                                    BETWEEN -9223372036854775808 AND 9223372036854775807
                               THEN (n.drain_status -> 'report' ->> 'reported_at')::BIGINT
                          END
                END AS reported_at,
                FLOOR(EXTRACT(EPOCH FROM n.drain_started_at))::BIGINT AS drain_started_secs,
                FLOOR(EXTRACT(EPOCH FROM NOW()))::BIGINT AS db_now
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
    /// The drain capture's snapshot row and the newest execution's
    /// generation, which the post-write check measures against.
    snapshot: Option<SnapFacts>,
    generation: Option<i64>,
    /// On a `draining` node: the report doesn't hold the row for the
    /// unordered refusal, so it is no candidate ([`NodeFacts::draining_hold`]).
    not_candidate: bool,
}

impl Verdict {
    fn eligible(&self) -> bool {
        self.refusals.is_empty() && self.evidence.is_some()
    }

    fn status(&self) -> &'static str {
        if self.eligible() {
            "eligible"
        } else if self.not_candidate {
            "not_candidate"
        } else {
            "refused"
        }
    }

    fn line(&self, node: NodeId, d: Option<OffsetDateTime>) -> String {
        format!(
            "sandbox={} verdict={} node={node} drain_started_at={} evidence={} reasons={}",
            self.sandbox_id,
            self.status(),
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
        snapshot: None,
        generation: None,
        not_candidate: false,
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
    v.refusals.extend(snapshots_in_flight(&snaps, g));
    v.generation = g;
    if let Some(s) = s {
        let a = s.local_artifact_id;
        v.capture = a;
        v.snapshot = Some(s.clone());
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
        v.refusals.extend(newer_snapshots(&snaps, s));
        // The node's own report: a node that still holds the sandbox restores
        // its own copy whatever the pin names, so the pin must name that
        // copy. The stored report is the node's latest, rebuilt from its
        // rows on every call and stored whole, so an entry can leave it:
        // absence proves nothing and isn't checked.
        if let (Some(a), Ok(entries)) = (a, nf.evacuated()) {
            let sbu = sb.as_uuid();
            if entries
                .iter()
                .any(|e| e.sandbox_id == sbu && (e.artifact_kind != "full" || e.artifact_id != a))
            {
                refuse(&mut v, "report_names_another_capture");
            }
        }
    }

    // A `draining` node's report must hold the row for the unordered
    // refusal of this capture.
    if nf.draining() {
        let (r, not_candidate) = nf.draining_hold(sb, v.capture);
        v.refusals.extend(r);
        v.not_candidate = not_candidate;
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

/// Snapshot work that must not exist from the proof through the write: a
/// snapshot being created, or one at a generation above the newest
/// execution's (`g`).
fn snapshots_in_flight(snaps: &[SnapFacts], g: Option<i64>) -> Vec<String> {
    let mut r = Vec::new();
    if snaps.iter().any(|s| s.state == "creating") {
        r.push("creating_snapshot".to_owned());
    }
    if let Some(gv) = g
        && snaps
            .iter()
            .any(|s| s.state != "failed" && s.generation.is_some_and(|sg| sg > gv))
    {
        r.push("generation_above_max".to_owned());
    }
    r
}

/// Nothing newer than the drain capture `s`: any other non-failed full
/// snapshot, of another artifact or another kind, captured or first
/// registered later.
fn newer_snapshots(snaps: &[SnapFacts], s: &SnapFacts) -> Vec<String> {
    let a = s.local_artifact_id;
    snaps
        .iter()
        .filter(|o| {
            o.state != "failed"
                && !(o.local_artifact_id == a && o.artifact_kind.as_deref() == Some("full"))
                && (o.timestamp > s.timestamp || o.registered_at > s.registered_at)
        })
        .map(|o| format!("newer_snapshot({})", o.id))
        .collect()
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
    /// The node's facts as the run began, for its summary lines.
    node: Option<NodeFacts>,
    /// A `draining` node's unrecorded entries no verdict covers: held for
    /// another reason, or otherwise no candidate. Listed, left alone.
    not_candidates: Vec<Unrecorded>,
}

/// How many [`DryRun::not_candidates`] the dry run prints; it counts all.
const NOT_CANDIDATES_SHOWN: usize = 64;

/// One read-only snapshot per candidate, so no transaction pins the
/// primary's xmin across the batch. A `drain_started_at` that moves
/// mid-run stops it. The candidates are the node's suspended, unpinned rows
/// naming it as target or active node with a ready full suspend capture
/// from it since the drain started, and on a `draining` node only those its
/// report holds unrecorded for the unordered refusal
/// ([`NodeFacts::unordered_held_ids`]); `ids` replaces them (tests only).
/// `max_candidates` bounds the candidates only: a draining node's other
/// unrecorded entries are listed apart and never count toward it.
async fn dry_run(
    pool: &PgPool,
    node: NodeId,
    ids: Option<Vec<SandboxId>>,
    max_candidates: usize,
) -> R<DryRun> {
    let nf = node_facts(&mut *pool.acquire().await?, node).await?;
    let d = nf.as_ref().and_then(|n| n.drain_started_at);
    let unrecorded: Option<Vec<Uuid>> = nf
        .as_ref()
        .filter(|n| n.draining())
        .map(NodeFacts::unordered_held_ids);
    let ids = match ids {
        Some(ids) => ids,
        None => {
            sqlx::query_scalar::<_, SandboxId>(sql!(
                "SELECT s.id
                   FROM sandboxes s
                  WHERE (s.target_node_id = $1 OR s.active_node_id = $1)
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
                    AND ($4::UUID[] IS NULL OR s.id = ANY($4::UUID[]))
                  ORDER BY s.id
                  LIMIT $3"
            ))
            .bind(node)
            .bind(d.unwrap_or(OffsetDateTime::UNIX_EPOCH))
            .bind(i64::try_from(max_candidates)?.saturating_add(1))
            .bind(unrecorded)
            .fetch_all(pool)
            .await?
        }
    };
    if ids.len() > max_candidates {
        return Err(err(format!(
            "more than {max_candidates} candidates; refusing (--max-candidates goes up to {}; a node with more needs a maintainer)",
            4 * max_batch()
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
    let not_candidates = nf
        .as_ref()
        .filter(|n| n.draining())
        .map(|n| {
            n.unrecorded()
                .unwrap_or_default()
                .into_iter()
                .filter(|u| {
                    !verdicts.iter().any(|v| {
                        Uuid::parse_str(&u.sandbox_id).ok() == Some(v.sandbox_id.as_uuid())
                    })
                })
                .collect()
        })
        .unwrap_or_default();
    Ok(DryRun {
        drain_started_at: d,
        node_refusals: nf
            .as_ref()
            .map_or_else(|| vec!["node_missing".to_owned()], NodeFacts::refusals),
        verdicts,
        node: nf,
        not_candidates,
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
    // A dry run writes no allowlist without an eligible row, so neither
    // case below comes from one; both are refused by name.
    if d == "-" {
        return Err(err(
            "allowlist header records no drain_started_at: its dry run found no drain, and it has no rows to apply",
        ));
    }
    let drain_started_at = OffsetDateTime::parse(d, &Rfc3339).map_err(|e| {
        err(format!(
            "allowlist header's drain_started_at does not parse: {e}"
        ))
    })?;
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

/// Where a fresh private output file goes: its parent must canonicalize
/// outside any git checkout, and the file must not exist yet. A run checks
/// this before any database work and creates the file only once it is about
/// to write it, so a refused run leaves no file behind to block a retry.
fn private_path(path: &Path) -> R<PathBuf> {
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
    let target = parent.join(name);
    if target.symlink_metadata().is_ok() {
        return Err(err("output file already exists; refusing"));
    }
    Ok(target)
}

/// A fresh private output file at a [`private_path`]: no truncation, no
/// following a link (`O_EXCL`), created `0600`.
fn create_private(path: &Path) -> R<File> {
    Ok(OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(private_path(path)?)?)
}

/// Sets a field on a journal record (always a JSON object).
fn set(rec: &mut Value, key: &str, value: Value) {
    if let Some(obj) = rec.as_object_mut() {
        obj.insert(key.to_owned(), value);
    }
}

struct Journal {
    file: File,
    /// Tests: appends after this many fail, as a full disk would.
    #[cfg(test)]
    fail_after: Option<usize>,
    #[cfg(test)]
    appended: usize,
}

impl Journal {
    fn create(path: &Path) -> R<Self> {
        Ok(Self {
            file: create_private(path)?,
            #[cfg(test)]
            fail_after: None,
            #[cfg(test)]
            appended: 0,
        })
    }

    fn append(&mut self, mut rec: Value) -> R {
        #[cfg(test)]
        {
            if self.fail_after.is_some_and(|n| self.appended >= n) {
                return Err(err("synthetic journal failure"));
            }
            self.appended += 1;
        }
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
    /// Pinned on a `draining` node, and the controller's evacuation verdict
    /// still holds the node for the row: counted in `pinned` too.
    pinned_still_held: usize,
    pinned_then_woke: usize,
    refused: usize,
    /// Refused rows the re-proof found already pinned.
    already_pinned: usize,
    /// Refused rows by reason, without a reason's parenthesized detail.
    refused_by_reason: BTreeMap<String, usize>,
}

impl Summary {
    fn refuse(&mut self, reasons: &[String]) {
        self.refused += 1;
        if reasons.iter().any(|r| r == "already_pinned") {
            self.already_pinned += 1;
        }
        count_reasons(&mut self.refused_by_reason, reasons);
    }

    fn line(&self, done: usize, of: usize) -> String {
        format!(
            "# rows={done} of {of} pinned={} pinned_still_held={} pinned_then_woke={} already_pinned={} refused={} refused_by_reason={}",
            self.pinned,
            self.pinned_still_held,
            self.pinned_then_woke,
            self.already_pinned,
            self.refused,
            reasons_text(&self.refused_by_reason)
        )
    }
}

fn count_reasons(counts: &mut BTreeMap<String, usize>, reasons: &[String]) {
    for r in reasons {
        let key = r.split('(').next().unwrap_or(r).to_owned();
        *counts.entry(key).or_default() += 1;
    }
}

fn reasons_text(counts: &BTreeMap<String, usize>) -> String {
    if counts.is_empty() {
        return "-".to_owned();
    }
    counts
        .iter()
        .map(|(r, n)| format!("{r}={n}"))
        .collect::<Vec<_>>()
        .join(",")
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

type BoxFuture<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + 'a>>;

/// The guarded write `pin` makes. It is always the store's
/// `pin_restore_source` ([`store_write`]); tests substitute it to drive
/// outcomes the store can't be made to return on demand.
type PinWrite = for<'a> fn(
    &'a Db,
    SandboxId,
    LocalArtifactId,
    OffsetDateTime,
    Option<NodeId>,
) -> BoxFuture<'a, R<bool>>;

fn store_write(
    db: &Db,
    sb: SandboxId,
    artifact: LocalArtifactId,
    token: OffsetDateTime,
    node: Option<NodeId>,
) -> BoxFuture<'_, R<bool>> {
    Box::pin(
        async move { Ok(restore_pin::pin_restore_source(db, sb, artifact, token, node).await?) },
    )
}

/// Whether the store's write failed with `55P03` (`lock_not_available`):
/// the server reports it for a lock wait past the connection's
/// `lock_timeout`, and a statement or commit that fails with it ends its
/// transaction rolled back, so the pin did not commit. Any other error,
/// one the server never answered included, leaves that unknown.
fn lock_not_available(e: &(dyn std::error::Error + 'static)) -> bool {
    e.downcast_ref::<DbError>()
        .is_some_and(|d| d.kind() == DbErrorKind::LockNotAvailable)
}

fn check_batch(al: &Allowlist, batch: usize) -> R {
    if al.rows.len() > batch || batch > max_batch() {
        return Err(err(format!(
            "allowlist has {} rows; batch limit is {batch} (max {})",
            al.rows.len(),
            max_batch()
        )));
    }
    Ok(())
}

/// How one allowlist row ended.
enum RowEnd {
    Pinned,
    /// Pinned on a `draining` node, but the evacuation verdict still holds.
    PinnedStillHeld,
    /// Pinned, then a wake took the row; `true` when the evacuation verdict
    /// still holds for it.
    Woke(bool),
    Refused(Vec<String>),
    /// The run must stop: the error it ends with and the reasons.
    Stop(String, Vec<String>),
}

/// How far one row's write got, for the journal record of a stop. `pinned`
/// is `None` while unknown: while the write runs, or when it failed and may
/// or may not have committed.
#[derive(Default)]
struct Progress {
    pinned: Option<bool>,
    verified: Option<bool>,
    /// The evacuation verdict read after a committed pin on a `draining`
    /// node, as journaled.
    evacuation_verdict: Option<String>,
    before: Option<Value>,
    after: Option<Value>,
}

fn tri(v: Option<bool>) -> &'static str {
    v.map_or("unknown", |b| if b { "true" } else { "false" })
}

#[cfg(test)]
thread_local! {
    static STOP_LINES: std::cell::RefCell<Vec<String>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// A stop's line, to stderr.
fn emit_stop(line: &str) {
    eprintln!("drain_pin_tool: {line}");
    #[cfg(test)]
    STOP_LINES.with(|l| l.borrow_mut().push(line.to_owned()));
}

const STOP_NOTE: &str = "the run stopped here; stopping does not undo a pin that committed";

async fn pin(
    pool: &PgPool,
    node: NodeId,
    al: &Allowlist,
    journal: &mut Journal,
    batch: usize,
) -> R<Summary> {
    pin_with(pool, node, al, journal, batch, store_write).await
}

/// Every exit from a row after its `intent` record is journaled: `after`,
/// `refused`, or `stopped` with whether the pin committed. A stop prints the
/// progress so far and ends the run.
async fn pin_with(
    pool: &PgPool,
    node: NodeId,
    al: &Allowlist,
    journal: &mut Journal,
    batch: usize,
    write: PinWrite,
) -> R<Summary> {
    check_batch(al, batch)?;
    let db = Db::from(pool.clone());
    let mut sum = Summary::default();
    for (done, a) in al.rows.iter().enumerate() {
        let base = json!({
            "op": "pin", "node_id": node, "sandbox_id": a.sandbox_id,
            "evidence": a.evidence, "drain_started_at": ts(al.drain_started_at),
        });
        let mut rec = base.clone();
        set(&mut rec, "phase", json!("intent"));
        journal.append(rec)?;

        let mut progress = Progress::default();
        let ended = pin_row(pool, &db, write, node, al, a, &base, journal, &mut progress).await;
        let (stop, reasons, error) = match ended {
            Ok(RowEnd::Pinned) => {
                sum.pinned += 1;
                continue;
            }
            Ok(RowEnd::PinnedStillHeld) => {
                sum.pinned += 1;
                sum.pinned_still_held += 1;
                continue;
            }
            Ok(RowEnd::Woke(held)) => {
                sum.pinned_then_woke += 1;
                if held {
                    sum.pinned_still_held += 1;
                }
                continue;
            }
            Ok(RowEnd::Refused(reasons)) => {
                sum.refuse(&reasons);
                continue;
            }
            Ok(RowEnd::Stop(stop, reasons)) => (stop, reasons, None),
            Err(e) => (
                format!("row {} failed; stopping: {e}", a.sandbox_id),
                Vec::new(),
                Some(e.to_string()),
            ),
        };
        let mut rec = base;
        set(&mut rec, "phase", json!("stopped"));
        set(&mut rec, "pinned", json!(progress.pinned));
        set(&mut rec, "verified", json!(progress.verified));
        set(&mut rec, "reasons", json!(reasons));
        set(&mut rec, "error", json!(error));
        set(&mut rec, "before", json!(progress.before));
        set(&mut rec, "after", json!(progress.after));
        if let Some(text) = &progress.evacuation_verdict {
            set(&mut rec, "evacuation_verdict", json!(text));
        }
        set(&mut rec, "note", json!(STOP_NOTE));
        // Said before the append: a journal that failed after a committed
        // pin likely fails this append too, and the operator must still
        // learn the row and its pin state.
        let line = format!(
            "sandbox={} stopped pinned={} verified={} reasons={}",
            a.sandbox_id,
            tri(progress.pinned),
            tri(progress.verified),
            if reasons.is_empty() {
                "-".to_owned()
            } else {
                reasons.join(",")
            }
        );
        emit_stop(&line);
        journal
            .append(rec)
            .map_err(|e| err(format!("{line}; the journal append failed: {e}")))?;
        println!("{}", sum.line(done, al.rows.len()));
        return Err(err(format!("{stop}; {STOP_NOTE}")));
    }
    Ok(sum)
}

/// One row: fence, re-prove, write, verify. Returns how it ended; an error
/// leaves `progress` at how far it got.
#[allow(clippy::too_many_arguments)]
async fn pin_row(
    pool: &PgPool,
    db: &Db,
    write: PinWrite,
    node: NodeId,
    al: &Allowlist,
    a: &AllowRow,
    base: &Value,
    journal: &mut Journal,
    progress: &mut Progress,
) -> R<RowEnd> {
    let sb = a.sandbox_id;
    progress.pinned = Some(false);
    let mut t1 = pool.begin().await?;
    sqlx::query(sql!("SET TRANSACTION ISOLATION LEVEL READ COMMITTED"))
        .execute(&mut *t1)
        .await?;
    fence(&mut t1, node, sb).await?;
    let nf = node_facts(&mut t1, node).await?;
    let mut v = prove(&mut t1, node, nf.as_ref(), sb).await?;
    let drifted = nf
        .as_ref()
        .is_some_and(|n| n.drain_started_at != Some(al.drain_started_at));
    if drifted {
        v.refusals.push("drain_started_at_changed".to_owned());
    }
    // What the node itself fails, for the stop's message.
    let mut node_refusals = nf
        .as_ref()
        .map_or_else(|| vec!["node_missing".to_owned()], NodeFacts::refusals);
    if drifted {
        node_refusals.push("drain_started_at_changed".to_owned());
    }
    let node_ok = node_refusals.is_empty();
    if v.evidence.as_deref() != Some(a.evidence.as_str()) {
        v.refusals.push("allowlist_evidence_changed".to_owned());
    }
    progress.before = v.row.as_ref().map(RowFacts::image);
    if !node_ok {
        t1.rollback().await?;
        return Ok(RowEnd::Stop(
            format!(
                "node no longer passes its checks ({}); stopping",
                node_refusals.join(",")
            ),
            v.refusals,
        ));
    }
    let (Some(capture), Some(token), Some(row), Some(snap), true) = (
        v.capture,
        v.token,
        v.row.clone(),
        v.snapshot.clone(),
        v.eligible(),
    ) else {
        t1.rollback().await?;
        let mut rec = base.clone();
        set(&mut rec, "phase", json!("refused"));
        set(&mut rec, "reasons", json!(v.refusals));
        set(&mut rec, "before", json!(progress.before));
        journal.append(rec)?;
        println!("{}", v.line(node, Some(al.drain_started_at)));
        return Ok(RowEnd::Refused(v.refusals));
    };

    // The write, while the fence holds. An error here may or may not have
    // committed: `pinned` is unknown until it returns, except after a lock
    // the write could not get.
    progress.pinned = None;
    let pinned = match write(
        db,
        sb,
        LocalArtifactId::from_uuid(capture),
        token,
        Some(node),
    )
    .await
    {
        Ok(pinned) => pinned,
        Err(e) if lock_not_available(&*e) => {
            progress.pinned = Some(false);
            t1.rollback().await?;
            return Ok(RowEnd::Stop(
                format!("pin of {sb} could not lock the row, nothing committed; stopping: {e}"),
                vec!["write_lock_not_available".to_owned()],
            ));
        }
        Err(e) => return Err(err(format!("pin of {sb} failed: {e}"))),
    };
    progress.pinned = Some(pinned);
    if !pinned {
        t1.rollback().await?;
        return Ok(RowEnd::Stop(
            format!("pin of {sb} returned false; stopping for manual review"),
            vec!["pin_returned_false".to_owned()],
        ));
    }

    // Verify under the same fence: nothing the proof rests on moved, the row
    // holds the pin, and the selector a wake uses picks the pinned capture.
    let after = row_facts(&mut t1, sb).await?;
    progress.after = after.as_ref().map(RowFacts::image);
    let active_execution: bool = sqlx::query_scalar(sql!(
        "SELECT EXISTS (SELECT 1 FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active)"
    ))
    .bind(sb)
    .fetch_one(&mut *t1)
    .await?;
    let snaps = sqlx::query_as::<_, SnapFacts>(sqlx::AssertSqlSafe(SNAPS.as_str()))
        .bind(sb)
        .fetch_all(&mut *t1)
        .await?;
    let selected = match select_restore_source(
        &mut *t1,
        sb,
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
    // On a `draining` node, the answer the controller's next tick records
    // the evacuation by, for the capture the report names, which the proof
    // tied to the pinned one.
    let evacuation = if nf.as_ref().is_some_and(NodeFacts::draining) {
        let reported = ReportedEvacuation {
            sandbox_id: sb,
            artifact_id: capture,
        };
        evacuation_verdicts(&mut *t1, node, &[reported])
            .await?
            .into_iter()
            .next()
    } else {
        None
    };
    t1.commit().await?;
    // Every end after the committed pin carries the verdict.
    let held = matches!(evacuation, Some(EvacuationVerdict::Holds(_)));
    let verdict_text = evacuation.as_ref().map(|e| match e {
        EvacuationVerdict::Released(reason) => format!("released({reason:?})"),
        EvacuationVerdict::Holds(why) => format!("holds({why})"),
    });
    progress.evacuation_verdict.clone_from(&verdict_text);
    let shown = verdict_text
        .as_deref()
        .map(|t| {
            format!(
                " evacuation_verdict={t}{}",
                if held { " still_held" } else { "" }
            )
        })
        .unwrap_or_default();

    let Some(after) = after else {
        progress.verified = Some(false);
        return Ok(RowEnd::Stop(
            format!("{sb} is gone after its pin; stopping for manual review"),
            vec!["row_gone".to_owned()],
        ));
    };
    if after.lifecycle_changed_at != token {
        // A wake took the row right after the pin committed: not an error;
        // the wake restores the pinned capture. Any other move stops.
        if matches!(after.lifecycle.as_str(), "restoring" | "started") {
            let mut rec = base.clone();
            set(&mut rec, "phase", json!("after"));
            set(&mut rec, "pinned", json!(true));
            set(&mut rec, "woke_after_pin", json!(true));
            set(&mut rec, "verified", json!(null));
            set(&mut rec, "before", json!(progress.before));
            set(&mut rec, "after", json!(progress.after));
            if let Some(text) = &verdict_text {
                set(&mut rec, "evacuation_verdict", json!(text));
            }
            journal.append(rec)?;
            println!("sandbox={sb} pinned, then woke{shown}");
            return Ok(RowEnd::Woke(held));
        }
        progress.verified = Some(false);
        return Ok(RowEnd::Stop(
            format!(
                "{sb} moved to {} after its pin; stopping for manual review",
                after.lifecycle
            ),
            vec![format!("lifecycle_moved({})", after.lifecycle)],
        ));
    }
    let mut differs = Vec::new();
    if after.lifecycle != row.lifecycle {
        differs.push(format!("lifecycle({})", after.lifecycle));
    }
    if after.active_node_id != row.active_node_id {
        differs.push("active_node_id".to_owned());
    }
    if after.target_node_id != row.target_node_id {
        differs.push("target_node_id".to_owned());
    }
    if after.evacuation_restore_target != row.evacuation_restore_target {
        differs.push("evacuation_restore_target".to_owned());
    }
    if active_execution {
        differs.push("active_execution".to_owned());
    }
    differs.extend(snapshots_in_flight(&snaps, v.generation));
    differs.extend(newer_snapshots(&snaps, &snap));
    if !(after.current_local_artifact_id == Some(capture)
        && after.current_local_artifact_kind.as_deref() == Some("full")
        && after.current_local_artifact_origin.as_deref() == Some("suspend"))
    {
        differs.push("pin_not_recorded".to_owned());
    }
    if selected != Some(capture) {
        differs.push("selector_not_pinned_capture".to_owned());
    }
    progress.verified = Some(differs.is_empty());
    if !differs.is_empty() {
        return Ok(RowEnd::Stop(
            format!("pin of {sb} committed but did not verify; stopping for manual review"),
            differs,
        ));
    }
    let mut rec = base.clone();
    set(&mut rec, "phase", json!("after"));
    set(&mut rec, "pinned", json!(true));
    set(&mut rec, "woke_after_pin", json!(false));
    set(&mut rec, "verified", json!(true));
    set(&mut rec, "before", json!(progress.before));
    set(&mut rec, "after", json!(progress.after));
    if let Some(text) = &verdict_text {
        set(&mut rec, "evacuation_verdict", json!(text));
    }
    journal.append(rec)?;
    println!("sandbox={sb} pinned capture={capture}{shown}");
    // Not undone when held: the pin is right; what still holds the node is
    // for the operator to read.
    Ok(if held {
        RowEnd::PinnedStillHeld
    } else {
        RowEnd::Pinned
    })
}

// ---------------------------------------------------------------- cli

#[derive(Debug)]
struct Args {
    mode: String,
    node: NodeId,
    allowlist: Option<PathBuf>,
    allowlist_out: Option<PathBuf>,
    journal: Option<PathBuf>,
    batch: usize,
    max_candidates: usize,
}

const USAGE: &str = "usage:
  drain_pin_tool [dry-run] --node-id N [--allowlist-out FILE] [--max-candidates K]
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
        "dry-run" => &["--node-id", "--allowlist-out", "--max-candidates"],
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

/// Exit status of a run that finished but left a candidate refused or
/// unpinned: a dry run that lists any candidate or whose node fails its own
/// checks, or a pin run that refused a row of its allowlist or pinned one
/// the evacuation verdict still holds for, woken or not. A pin run's 0
/// covers only that allowlist; a dry run's 0 means the node has no candidate
/// left. 1 is an error or a stop.
const EXIT_INCOMPLETE: i32 = 2;

/// Returns whether the run left nothing refused or unpinned.
async fn run(argv: &[String]) -> R<bool> {
    let a = parse_args(argv)?;
    let node = a.node;
    if a.mode == "pin" {
        let (Some(al), Some(jp)) = (a.allowlist.as_deref(), a.journal.as_deref()) else {
            return Err(err(USAGE));
        };
        let al = parse_allowlist(&std::fs::read_to_string(al)?, node)?;
        check_batch(&al, a.batch)?;
        let jp = private_path(jp)?;
        let pool = connect(false).await?;
        let mut journal = Journal::create(&jp)?;
        let s = pin(&pool, node, &al, &mut journal, a.batch).await?;
        println!("{}", s.line(al.rows.len(), al.rows.len()));
        return Ok(pin_complete(&s));
    }
    let out_path = a.allowlist_out.as_deref().map(private_path).transpose()?;
    let pool = connect(true).await?;
    let out = dry_run(&pool, node, None, a.max_candidates).await?;
    let d = out.drain_started_at;
    println!(
        "# node={node} drain_started_at={} node_refusals={}",
        d.map(ts).unwrap_or_else(|| "-".to_owned()),
        out.node_refusals.join(",")
    );
    if let Some(nf) = out.node.as_ref() {
        // A draining node's report is open by definition: what it still
        // lists, for the operator, never a refusal by itself.
        let (pending, blocked, unrecorded) = nf.open_counts();
        println!(
            "# drain_phase={} report_pending={pending} report_blocked={blocked} report_unrecorded={unrecorded} report_age_secs={}",
            nf.drain_phase.as_deref().unwrap_or("none"),
            nf.report_age_secs()
                .map_or_else(|| "-".to_owned(), |a| a.to_string())
        );
    }
    // Unrecorded entries no verdict covers: not candidates, left alone.
    if !out.not_candidates.is_empty() {
        println!(
            "# not_candidates={} shown={}",
            out.not_candidates.len(),
            out.not_candidates.len().min(NOT_CANDIDATES_SHOWN)
        );
    }
    for u in out.not_candidates.iter().take(NOT_CANDIDATES_SHOWN) {
        println!(
            "# not_candidate sandbox={} unrecorded_reason={:?}",
            u.sandbox_id, u.reason
        );
    }
    for v in &out.verdicts {
        println!("{}", v.line(node, d));
    }
    let eligible = out.verdicts.iter().filter(|v| v.eligible()).count();
    let not_candidate = out
        .verdicts
        .iter()
        .filter(|v| !v.eligible() && v.not_candidate)
        .count();
    let mut by_reason = BTreeMap::new();
    for v in out
        .verdicts
        .iter()
        .filter(|v| !v.eligible() && !v.not_candidate)
    {
        count_reasons(&mut by_reason, &v.refusals);
    }
    println!(
        "# candidates={} eligible={eligible} refused={} not_candidate={not_candidate} refused_by_reason={}",
        out.verdicts.len() - not_candidate,
        out.verdicts.len() - eligible - not_candidate,
        reasons_text(&by_reason)
    );
    if let Some(p) = &out_path {
        match allowlist_to_write(node, &out) {
            Ok(text) => {
                let mut f = create_private(p)?;
                f.write_all(text.as_bytes())?;
                f.sync_data()?;
            }
            Err(why) => println!("# allowlist not written: {why}"),
        }
    }
    Ok(dry_run_complete(&out))
}

/// The allowlist a dry run writes, or why it writes none: a run that left
/// no row eligible writes no file, so it gives no sha256 to approve for a
/// list `pin` could never apply.
fn allowlist_to_write(node: NodeId, run: &DryRun) -> Result<String, String> {
    if run.verdicts.iter().any(Verdict::eligible) {
        return Ok(allow_text(node, run));
    }
    Err(if run.node_refusals.is_empty() {
        "no row is eligible".to_owned()
    } else {
        format!(
            "no row is eligible; the node fails its checks ({})",
            run.node_refusals.join(",")
        )
    })
}

/// A dry run is complete, exit 0, only when the node lists no candidate and
/// passes its own checks: a missing, undrained or unreported node with no
/// candidate is not done. A `draining` node's open report and the rows it
/// lists that are no candidate ([`Verdict::not_candidate`]) don't count.
fn dry_run_complete(out: &DryRun) -> bool {
    out.verdicts.iter().all(|v| v.not_candidate) && out.node_refusals.is_empty()
}

/// A pin run is complete, exit 0, only when it refused no row of its
/// allowlist and the evacuation verdict holds for none it pinned, woken or
/// not.
fn pin_complete(s: &Summary) -> bool {
    s.refused == 0 && s.pinned_still_held == 0
}

/// The process exit status of a run's result: 0 complete,
/// [`EXIT_INCOMPLETE`] finished with something left, 1 an error or a stop.
fn exit_status(result: &R<bool>) -> i32 {
    match result {
        Ok(true) => 0,
        Ok(false) => EXIT_INCOMPLETE,
        Err(_) => 1,
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    let result = run(&argv).await;
    if let Err(e) = &result {
        eprintln!("drain_pin_tool: {e}");
    }
    let status = exit_status(&result);
    if status != 0 {
        std::process::exit(status);
    }
}

// ---------------------------------------------------------------- tests

#[cfg(test)]
mod tests {
    use super::*;
    use pplx_space_db_test_fixtures::{
        SEED_ORG_ID, SEED_USER_ID, pg_test_db, pg_test_db_with_max_connections,
    };
    use pplx_space_node_model::SubstrateKind;
    use pplx_space_postgres_pool::Executor as _;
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

    /// The let-go: the controller clears the phase and every v2 column.
    const LET_GO: &str = sql!(
        "UPDATE nodes SET drain_phase = NULL, drain_mode = NULL, drain_started_at = NULL, drain_engine = NULL, drain_status = NULL WHERE id = $1"
    );

    /// Moves a `drained` node to `terminating` as an accepted `:terminate`
    /// does, then refreshes its stored report under a new stamp, as each
    /// terminating tick does until the fence; `fenced` also records the
    /// instance to terminate.
    async fn terminating(pool: &PgPool, n: NodeId, fenced: bool) -> TestResult {
        let done = sqlx::query(sql!("UPDATE nodes SET drain_phase = 'terminating', drain_status = drain_status || jsonb_build_object('terminate_requested_at', 2, 'terminate_attempt', 1) || jsonb_build_object('report', jsonb_set(jsonb_set(drain_status -> 'report', '{reported_at}', '2'::jsonb), '{terminate_attempt}', '1'::jsonb)) || CASE WHEN $2 THEN jsonb_build_object('terminate_instance', 'i-00000000000000001') ELSE '{}'::jsonb END WHERE id = $1 AND drain_phase = 'drained'"))
            .bind(n)
            .bind(fenced)
            .execute(pool)
            .await?;
        assert_eq!(done.rows_affected(), 1);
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

    /// Makes the node's report list `sb` evacuated with `kind` `art`, as
    /// the node reports a suspended sandbox whose pinned full snapshot is
    /// durable.
    async fn report_evacuated(
        pool: &PgPool,
        n: NodeId,
        sb: SandboxId,
        kind: &str,
        art: Uuid,
    ) -> TestResult {
        sqlx::query(sql!("UPDATE nodes SET drain_status = jsonb_set(drain_status, '{report,evacuated}', jsonb_build_array(jsonb_build_object('sandbox_id', $2::TEXT, 'artifact_kind', $3::TEXT, 'artifact_id', $4::TEXT))) WHERE id = $1"))
            .bind(n)
            .bind(sb)
            .bind(kind)
            .bind(art)
            .execute(pool)
            .await?;
        Ok(())
    }

    async fn scene_with(pool: &PgPool, unstamped: bool) -> TestResult<Scene> {
        let host = host();
        let n = node(pool, &host).await?;
        let other = node(pool, &self::host()).await?;
        drain(pool, n).await?;
        let (sb, capture) = paused(pool, n, &host, unstamped).await?;
        report_evacuated(pool, n, sb, "full", capture).await?;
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

    /// (pinned, pinned then woke, refused).
    fn counts(s: &Summary) -> (usize, usize, usize) {
        (s.pinned, s.pinned_then_woke, s.refused)
    }

    /// The journal's records.
    fn journal(path: &Path) -> TestResult<Vec<Value>> {
        Ok(std::fs::read_to_string(path)?
            .lines()
            .map(serde_json::from_str)
            .collect::<Result<_, _>>()?)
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
        assert_eq!(counts(&sum), (1, 0, 0));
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
        assert_eq!(counts(&again), (0, 0, 1));
        assert_eq!(again.already_pinned, 1);
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    /// A rollout may request `:terminate` as soon as the node shows
    /// `drained`: the node keeps its drain columns and a refreshed report
    /// until it is let go, and the pin still applies there, unfenced or
    /// fenced, from an allowlist written at either phase.
    #[tokio::test(flavor = "current_thread")]
    async fn pin_applies_on_a_terminating_node() -> TestResult {
        let db = pg_test_db().await?;
        let p = &db.pool;
        let dir = private_dir()?;
        for (i, (fenced, allow_at_drained)) in [(false, false), (true, false), (false, true)]
            .into_iter()
            .enumerate()
        {
            let s = scene(p).await?;
            let al = if allow_at_drained {
                let al = allow(p, &s).await?;
                terminating(p, s.node, fenced).await?;
                al
            } else {
                terminating(p, s.node, fenced).await?;
                let v = verdict(p, &s).await?;
                assert_eq!(v.refusals, Vec::<String>::new(), "{}", v.line(s.node, None));
                allow(p, &s).await?
            };
            assert_eq!(al.rows.len(), 1);
            let mut j = Journal::create(&dir.join(format!("{i}.jsonl")))?;
            let sum = pin(p, s.node, &al, &mut j, 8).await?;
            assert_eq!(counts(&sum), (1, 0, 0), "case {i}");
            assert_eq!(current(p, s.sb).await?, Some(s.capture), "case {i}");
            assert!(
                matches!(
                    selection(p, s.sb).await?,
                    RestoreSourceSelection::Selected(_)
                ),
                "case {i}"
            );
        }
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    /// A candidate released off the node between the dry run (its target
    /// and active node cleared, its execution retired) is refused without a
    /// write, and the run goes on to pin the next row.
    #[tokio::test(flavor = "current_thread")]
    async fn pin_refuses_a_row_released_since_the_dry_run_and_goes_on() -> TestResult {
        let db = pg_test_db().await?;
        let p = &db.pool;
        let dir = private_dir()?;
        let s = scene(p).await?;
        let host: String = sqlx::query_scalar(sql!(
            "SELECT k8s_node_name FROM node_k8s WHERE node_id = $1"
        ))
        .bind(s.node)
        .fetch_one(p)
        .await?;
        let (sb2, capture2) = paused(p, s.node, &host, true).await?;
        let al = allow(p, &s).await?;
        assert_eq!(al.rows.len(), 2);
        terminating(p, s.node, false).await?;
        let released = sqlx::query(sql!(
            "UPDATE sandboxes SET active_node_id = NULL, target_node_id = NULL, placement = 'unplaced', command_ready_pending = FALSE, placement_changed_at = NULL WHERE id = $1"
        ))
        .bind(s.sb)
        .execute(p)
        .await?;
        assert_eq!(released.rows_affected(), 1);
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions SET state = 'forgotten', updated_at = NOW() WHERE sandbox_id = $1"
        ))
        .bind(s.sb)
        .execute(p)
        .await?;
        let mut j = Journal::create(&dir.join("j.jsonl"))?;
        let sum = pin(p, s.node, &al, &mut j, 8).await?;
        assert_eq!(counts(&sum), (1, 0, 1));
        assert_eq!(sum.refused_by_reason.get("target_not_this_node"), Some(&1));
        assert_eq!(current(p, s.sb).await?, None);
        assert_eq!(current(p, sb2).await?, Some(capture2));
        let recs = journal(&dir.join("j.jsonl"))?;
        let refused = recs
            .iter()
            .rev()
            .find(|r| r["sandbox_id"] == json!(s.sb.to_string()))
            .ok_or("no record for the released row")?;
        assert_eq!(refused["phase"], "refused");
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
            // `draining`, with the drained scene's report: no generation of
            // this drain, and no unrecorded hold for the row.
            (
                sql!(
                    "UPDATE nodes SET drain_phase = 'draining' WHERE id = $2 AND $1::UUID IS NOT NULL AND $3::UUID IS NOT NULL AND $4::UUID IS NOT NULL"
                ),
                "node_report_not_this_drain",
            ),
            // Let go or undrained: every drain column cleared.
            (
                sql!(
                    "UPDATE nodes SET drain_phase = NULL, drain_mode = NULL, drain_started_at = NULL, drain_engine = NULL, drain_status = NULL WHERE id = $2 AND $1::UUID IS NOT NULL AND $3::UUID IS NOT NULL AND $4::UUID IS NOT NULL"
                ),
                "node_not_drained_or_terminating(none)",
            ),
            // A cancel pending: the v2 engine with no phase.
            (
                sql!(
                    "UPDATE nodes SET drain_phase = NULL WHERE id = $2 AND $1::UUID IS NOT NULL AND $3::UUID IS NOT NULL AND $4::UUID IS NOT NULL"
                ),
                "node_not_drained_or_terminating(none)",
            ),
            // A v1 drain in `terminating`.
            (
                sql!(
                    "UPDATE nodes SET drain_engine = NULL, drain_phase = 'terminating' WHERE id = $2 AND $1::UUID IS NOT NULL AND $3::UUID IS NOT NULL AND $4::UUID IS NOT NULL"
                ),
                "node_not_v2_drain",
            ),
            // `terminating`, but its report isn't finished.
            (
                sql!(
                    "UPDATE nodes SET drain_phase = 'terminating', drain_status = jsonb_set(drain_status, '{report,pending}', '[{\"sandbox_id\": \"x\"}]'::jsonb) WHERE id = $2 AND $1::UUID IS NOT NULL AND $3::UUID IS NOT NULL AND $4::UUID IS NOT NULL"
                ),
                "node_report_not_finished",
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
            // Report stamps the controller never writes: null, a string, a
            // fraction.
            (
                sql!(
                    "UPDATE nodes SET drain_status = jsonb_set(drain_status, '{report,reported_at}', 'null'::jsonb) WHERE id = $2 AND $1::UUID IS NOT NULL AND $3::UUID IS NOT NULL AND $4::UUID IS NOT NULL"
                ),
                "node_report_missing",
            ),
            (
                sql!(
                    "UPDATE nodes SET drain_status = jsonb_set(drain_status, '{report,reported_at}', '\"1\"'::jsonb) WHERE id = $2 AND $1::UUID IS NOT NULL AND $3::UUID IS NOT NULL AND $4::UUID IS NOT NULL"
                ),
                "node_report_missing",
            ),
            (
                sql!(
                    "UPDATE nodes SET drain_status = jsonb_set(drain_status, '{report,evacuated_grew_at}', 'null'::jsonb) WHERE id = $2 AND $1::UUID IS NOT NULL AND $3::UUID IS NOT NULL AND $4::UUID IS NOT NULL"
                ),
                "node_report_missing",
            ),
            (
                sql!(
                    "UPDATE nodes SET drain_status = jsonb_set(drain_status, '{report,evacuated_grew_at}', '1.5'::jsonb) WHERE id = $2 AND $1::UUID IS NOT NULL AND $3::UUID IS NOT NULL AND $4::UUID IS NOT NULL"
                ),
                "node_report_missing",
            ),
            // The node's report names another capture of the sandbox.
            (
                sql!(
                    "UPDATE nodes SET drain_status = jsonb_set(drain_status, '{report,evacuated}', jsonb_build_array(jsonb_build_object('sandbox_id', $1::TEXT, 'artifact_kind', 'full', 'artifact_id', gen_random_uuid()::TEXT))) WHERE id = $2 AND $3::UUID IS NOT NULL AND $4::UUID IS NOT NULL"
                ),
                "report_names_another_capture",
            ),
            (
                sql!(
                    "UPDATE nodes SET drain_status = jsonb_set(drain_status, '{report,evacuated}', jsonb_build_array(jsonb_build_object('sandbox_id', $1::TEXT, 'artifact_kind', 'disk', 'artifact_id', $4::TEXT))) WHERE id = $2 AND $3::UUID IS NOT NULL"
                ),
                "report_names_another_capture",
            ),
            // Malformed report entries refuse.
            (
                sql!(
                    "UPDATE nodes SET drain_status = jsonb_set(drain_status, '{report,evacuated}', jsonb_build_array(jsonb_build_object('sandbox_id', $1::TEXT, 'artifact_kind', 'full'))) WHERE id = $2 AND $3::UUID IS NOT NULL AND $4::UUID IS NOT NULL"
                ),
                "node_report_malformed",
            ),
            (
                sql!(
                    "UPDATE nodes SET drain_status = jsonb_set(drain_status, '{report,evacuated}', jsonb_build_array(jsonb_build_object('sandbox_id', $1::TEXT, 'artifact_kind', 'full', 'artifact_id', NULL))) WHERE id = $2 AND $3::UUID IS NOT NULL AND $4::UUID IS NOT NULL"
                ),
                "node_report_malformed",
            ),
            (
                sql!(
                    "UPDATE nodes SET drain_status = jsonb_set(drain_status, '{report,evacuated}', 'null'::jsonb) WHERE id = $2 AND $1::UUID IS NOT NULL AND $3::UUID IS NOT NULL AND $4::UUID IS NOT NULL"
                ),
                "node_report_malformed",
            ),
            // The capture's own time before the drain started. Its first
            // registration is the earliest timestamp of the artifact's rows,
            // so it moves with it: both reasons are given.
            (
                sql!(
                    "UPDATE snapshots SET timestamp = NOW() - INTERVAL '30 minutes' WHERE sandbox_id = $1 AND local_artifact_id = $4 AND $2::UUID IS NOT NULL AND $3::UUID IS NOT NULL"
                ),
                "capture_timestamp_before_drain",
            ),
            (
                sql!(
                    "UPDATE nodes SET drain_started_at = NULL WHERE id = $2 AND $1::UUID IS NOT NULL AND $3::UUID IS NOT NULL AND $4::UUID IS NOT NULL"
                ),
                "node_drain_started_at_missing",
            ),
            (
                sql!(
                    "DELETE FROM node_k8s WHERE node_id = $2 AND $1::UUID IS NOT NULL AND $3::UUID IS NOT NULL AND $4::UUID IS NOT NULL"
                ),
                "node_k8s_name_missing",
            ),
            // The store no longer resolves the restore node to this one.
            (
                sql!(
                    "UPDATE nodes SET state = 'deleted' WHERE id = $2 AND $1::UUID IS NOT NULL AND $3::UUID IS NOT NULL AND $4::UUID IS NOT NULL"
                ),
                "store_restore_node_mismatch",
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
        // No report entry for the sandbox: the stored report is the node's
        // latest, which an entry can leave, so absence isn't checked.
        let s = scene(p).await?;
        sqlx::query(sql!("UPDATE nodes SET drain_status = jsonb_set(drain_status, '{report,evacuated}', '[]'::jsonb) WHERE id = $1"))
            .bind(s.node)
            .execute(p)
            .await?;
        let v = verdict(p, &s).await?;
        if !v.eligible() {
            failures.push(format!("absent report entry: got {:?}", v.refusals));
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
    async fn pin_stops_when_the_node_is_let_go_and_refuses_drift() -> TestResult {
        let db = pg_test_db().await?;
        let p = &db.pool;
        let dir = private_dir()?;
        let s = scene(p).await?;
        let al = allow(p, &s).await?;
        sqlx::query(LET_GO).bind(s.node).execute(p).await?;
        let mut j = Journal::create(&dir.join("a.jsonl"))?;
        let e = pin(p, s.node, &al, &mut j, 8)
            .await
            .expect_err("a let-go node stops the run");
        assert!(
            e.to_string().contains(
                "node no longer passes its checks (node_not_v2_drain,node_not_drained_or_terminating(none),"
            ),
            "{e}"
        );
        let recs = journal(&dir.join("a.jsonl"))?;
        let last = recs.last().ok_or("no records")?;
        assert_eq!(last["phase"], "stopped");
        assert_eq!(last["pinned"], false);
        let reasons = last["reasons"].as_array().ok_or("no reasons")?;
        assert!(
            reasons.contains(&json!("node_not_drained_or_terminating(none)")),
            "{reasons:?}"
        );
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
        assert_eq!(counts(&sum), (0, 0, 1));
        assert_eq!(
            sum.refused_by_reason.get("allowlist_evidence_changed"),
            Some(&1)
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
    /// phase flip on another connection can't commit: here the let-go of a
    /// `terminating` node.
    #[tokio::test(flavor = "current_thread")]
    async fn fence_blocks_an_intervening_drain_phase_flip() -> TestResult {
        let db = pg_test_db().await?;
        let p = &db.pool;
        let s = scene(p).await?;
        terminating(p, s.node, false).await?;
        let mut t1 = p.begin().await?;
        fence(&mut t1, s.node, s.sb).await?;
        let mut other = p.acquire().await?;
        sqlx::query(sql!("SET lock_timeout = '200ms'"))
            .execute(&mut *other)
            .await?;
        let e = sqlx::query(LET_GO)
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
        let let_go = sqlx::query(LET_GO)
            .bind(s.node)
            .execute(&mut *other)
            .await?;
        assert_eq!(let_go.rows_affected(), 1);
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

    #[tokio::test(flavor = "current_thread")]
    async fn dry_run_lists_a_row_naming_the_node_only_as_its_active_node() -> TestResult {
        let db = pg_test_db().await?;
        let p = &db.pool;
        let s = scene(p).await?;
        sqlx::query(sql!(
            "UPDATE sandboxes SET target_node_id = NULL, active_node_id = $2 WHERE id = $1"
        ))
        .bind(s.sb)
        .bind(s.node)
        .execute(p)
        .await?;
        let run = dry_run(p, s.node, None, 16).await?;
        let v = run
            .verdicts
            .iter()
            .find(|v| v.sandbox_id == s.sb)
            .ok_or("an active-only row must be a candidate")?;
        assert!(!v.eligible());
        assert!(
            v.refusals.iter().any(|r| r == "active_node_set"),
            "{:?}",
            v.refusals
        );
        assert!(
            v.refusals.iter().any(|r| r == "target_not_this_node"),
            "{:?}",
            v.refusals
        );
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn pin_stop_on_drain_start_drift_journals_the_reason() -> TestResult {
        let db = pg_test_db().await?;
        let p = &db.pool;
        let dir = private_dir()?;
        let s = scene(p).await?;
        let al = allow(p, &s).await?;
        sqlx::query(sql!(
            "UPDATE nodes SET drain_started_at = drain_started_at - INTERVAL '1 minute' WHERE id = $1"
        ))
        .bind(s.node)
        .execute(p)
        .await?;
        let mut j = Journal::create(&dir.join("j.jsonl"))?;
        let e = pin(p, s.node, &al, &mut j, 8)
            .await
            .expect_err("a moved drain start stops the run");
        assert!(
            e.to_string()
                .contains("node no longer passes its checks (drain_started_at_changed); stopping"),
            "{e}"
        );
        let recs = journal(&dir.join("j.jsonl"))?;
        let last = recs.last().ok_or("no records")?;
        assert_eq!(last["phase"], "stopped");
        assert_eq!(last["pinned"], false);
        assert_eq!(last["reasons"], json!(["drain_started_at_changed"]));
        assert_eq!(current(p, s.sb).await?, None);
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    fn write_false(
        _: &Db,
        _: SandboxId,
        _: LocalArtifactId,
        _: OffsetDateTime,
        _: Option<NodeId>,
    ) -> BoxFuture<'_, R<bool>> {
        Box::pin(async { Ok(false) })
    }

    fn write_error(
        _: &Db,
        _: SandboxId,
        _: LocalArtifactId,
        _: OffsetDateTime,
        _: Option<NodeId>,
    ) -> BoxFuture<'_, R<bool>> {
        Box::pin(async { Err(err("synthetic write failure")) })
    }

    /// The store's write, then `then` on another connection, binding the
    /// sandbox id as `$1`.
    async fn pin_then(
        db: &Db,
        sb: SandboxId,
        a: LocalArtifactId,
        t: OffsetDateTime,
        n: Option<NodeId>,
        then: &'static str,
    ) -> R<bool> {
        let pinned = restore_pin::pin_restore_source(db, sb, a, t, n).await?;
        sqlx::query(then).bind(sb).execute(db.into_sqlx()).await?;
        Ok(pinned)
    }

    fn pin_then_wake(
        db: &Db,
        sb: SandboxId,
        a: LocalArtifactId,
        t: OffsetDateTime,
        n: Option<NodeId>,
    ) -> BoxFuture<'_, R<bool>> {
        Box::pin(pin_then(
            db,
            sb,
            a,
            t,
            n,
            sql!("UPDATE sandboxes SET lifecycle = 'restoring' WHERE id = $1"),
        ))
    }

    fn pin_then_delete(
        db: &Db,
        sb: SandboxId,
        a: LocalArtifactId,
        t: OffsetDateTime,
        n: Option<NodeId>,
    ) -> BoxFuture<'_, R<bool>> {
        Box::pin(pin_then(
            db,
            sb,
            a,
            t,
            n,
            sql!("UPDATE sandboxes SET lifecycle = 'deleting' WHERE id = $1"),
        ))
    }

    fn pin_then_retarget(
        db: &Db,
        sb: SandboxId,
        a: LocalArtifactId,
        t: OffsetDateTime,
        n: Option<NodeId>,
    ) -> BoxFuture<'_, R<bool>> {
        Box::pin(pin_then(
            db,
            sb,
            a,
            t,
            n,
            sql!("UPDATE sandboxes SET evacuation_restore_target = 'paused' WHERE id = $1"),
        ))
    }

    /// Ends the pin run's fenced transaction after the write, so its next
    /// statement fails with the pin committed.
    fn pin_then_lose_the_fence(
        db: &Db,
        sb: SandboxId,
        a: LocalArtifactId,
        t: OffsetDateTime,
        n: Option<NodeId>,
    ) -> BoxFuture<'_, R<bool>> {
        Box::pin(pin_then(
            db,
            sb,
            a,
            t,
            n,
            sql!(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = current_database() AND state = 'idle in transaction' AND pid <> pg_backend_pid() AND $1::UUID IS NOT NULL"
            ),
        ))
    }

    /// Every way a row ends after the write: what the run returns, the
    /// last journal record, and whether the row holds the pin.
    #[tokio::test(flavor = "current_thread")]
    async fn every_end_after_the_write_is_journaled() -> TestResult {
        let db = pg_test_db_with_max_connections(4).await?;
        let p = &db.pool;
        let dir = private_dir()?;
        // (name, write, run succeeds, last phase, pinned, verified, a
        // reason the last record must list, the row holds the pin)
        type Case = (
            &'static str,
            PinWrite,
            bool,
            &'static str,
            Value,
            Value,
            Option<&'static str>,
            bool,
        );
        let cases: [Case; 6] = [
            (
                "returned_false",
                write_false,
                false,
                "stopped",
                json!(false),
                json!(null),
                Some("pin_returned_false"),
                false,
            ),
            (
                "write_error",
                write_error,
                false,
                "stopped",
                json!(null),
                json!(null),
                None,
                false,
            ),
            (
                "woke",
                pin_then_wake,
                true,
                "after",
                json!(true),
                json!(null),
                None,
                true,
            ),
            (
                "moved_not_woke",
                pin_then_delete,
                false,
                "stopped",
                json!(true),
                json!(false),
                Some("lifecycle_moved(deleting)"),
                true,
            ),
            (
                "not_verified",
                pin_then_retarget,
                false,
                "stopped",
                json!(true),
                json!(false),
                Some("evacuation_restore_target"),
                true,
            ),
            (
                "error_after_pin",
                pin_then_lose_the_fence,
                false,
                "stopped",
                json!(true),
                json!(null),
                None,
                true,
            ),
        ];
        let mut failures = Vec::new();
        for (name, write, ok, phase, pinned, verified, reason, holds) in cases {
            let s = scene(p).await?;
            let al = allow(p, &s).await?;
            let path = dir.join(format!("{name}.jsonl"));
            let mut j = Journal::create(&path)?;
            let res = pin_with(p, s.node, &al, &mut j, 8, write).await;
            if res.is_ok() != ok {
                failures.push(format!("{name}: returned {res:?}"));
            }
            if name == "woke" && res.as_ref().map(|s| s.pinned_then_woke).ok() != Some(1) {
                failures.push(format!("{name}: not counted woken: {res:?}"));
            }
            let recs = journal(&path)?;
            let last = recs.last().cloned().unwrap_or_default();
            if last["phase"] != phase || last["pinned"] != pinned || last["verified"] != verified {
                failures.push(format!("{name}: last record {last}"));
            }
            if let Some(r) = reason
                && !last["reasons"]
                    .as_array()
                    .is_some_and(|rs| rs.iter().any(|x| x == r))
            {
                failures.push(format!("{name}: reasons lack {r}: {last}"));
            }
            if phase == "stopped" && last["note"] != STOP_NOTE {
                failures.push(format!("{name}: stop record lacks the note: {last}"));
            }
            if (current(p, s.sb).await? == Some(s.capture)) != holds {
                failures.push(format!("{name}: pin held is not {holds}"));
            }
        }
        std::fs::remove_dir_all(&dir)?;
        assert!(failures.is_empty(), "{failures:#?}");
        Ok(())
    }

    /// A run that can't start leaves no output file behind to block its
    /// retry: the files are created only after the checks and the connect.
    #[tokio::test(flavor = "current_thread")]
    async fn a_refused_start_creates_no_output_file() -> TestResult {
        assert!(
            std::env::var(URL_ENV).is_err(),
            "this test needs {URL_ENV} unset"
        );
        let argv = |v: &[&str]| v.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>();
        let dir = private_dir()?;
        let node = "00000000-0000-0000-0000-000000000001";
        let out = dir.join("allow.csv");
        let e = run(&argv(&[
            "dry-run",
            "--node-id",
            node,
            "--allowlist-out",
            &out.to_string_lossy(),
        ]))
        .await
        .expect_err("no database");
        assert!(e.to_string().contains("is not set"), "{e}");
        assert!(!out.exists(), "dry run left {out:?}");

        let allow = dir.join("in.csv");
        std::fs::write(
            &allow,
            format!(
                "{HEADER} node={node} drain_started_at={}\n{},a\n{},b\n",
                ts(OffsetDateTime::now_utc()),
                Uuid::now_v7(),
                Uuid::now_v7()
            ),
        )?;
        let jp = dir.join("j.jsonl");
        let pin_argv = |batch: &str| {
            argv(&[
                "pin",
                "--apply",
                "--node-id",
                node,
                "--allowlist",
                &allow.to_string_lossy(),
                "--journal",
                &jp.to_string_lossy(),
                "--batch-size",
                batch,
            ])
        };
        let e = run(&pin_argv("1")).await.expect_err("over the batch");
        assert!(e.to_string().contains("batch limit"), "{e}");
        assert!(!jp.exists(), "batch refusal left {jp:?}");
        let e = run(&pin_argv("8")).await.expect_err("no database");
        assert!(e.to_string().contains("is not set"), "{e}");
        assert!(!jp.exists(), "connect refusal left {jp:?}");
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    /// A dry run exits 0 only with no candidate and a node that passes its
    /// own checks.
    #[tokio::test(flavor = "current_thread")]
    async fn dry_run_status_needs_no_candidate_and_a_passing_node() -> TestResult {
        let db = pg_test_db().await?;
        let p = &db.pool;
        let missing = dry_run(p, NodeId::new(), None, 4).await?;
        assert!(missing.verdicts.is_empty());
        assert!(
            !dry_run_complete(&missing),
            "a missing node is not done: {:?}",
            missing.node_refusals
        );
        let clean = node(p, &host()).await?;
        drain(p, clean).await?;
        let run = dry_run(p, clean, None, 4).await?;
        assert!(run.node_refusals.is_empty(), "{:?}", run.node_refusals);
        assert!(
            dry_run_complete(&run),
            "a clean drained node with no candidate is done"
        );
        let s = scene(p).await?;
        assert!(!dry_run_complete(&dry_run(p, s.node, None, 4).await?));
        Ok(())
    }

    // ------------------------------------------------------ draining

    /// Moves `n` into a v2 drain still `draining`, started 20 minutes ago,
    /// with `drain_status` as `start_v2_drain` writes it and a report the
    /// loop stored just now: open lists empty.
    async fn draining(pool: &PgPool, n: NodeId) -> TestResult {
        sqlx::query(sql!("UPDATE nodes SET drain_engine = 'v2', drain_phase = 'draining', drain_started_at = NOW() - INTERVAL '20 minutes' WHERE id = $1"))
            .bind(n)
            .execute(pool)
            .await?;
        sqlx::query(sql!("UPDATE nodes SET drain_status = jsonb_build_object('generation', (EXTRACT(EPOCH FROM drain_started_at) * 1000000)::BIGINT, 'deadline_at', FLOOR(EXTRACT(EPOCH FROM drain_started_at))::BIGINT, 'report', jsonb_build_object('reported_at', FLOOR(EXTRACT(EPOCH FROM NOW()))::BIGINT, 'evacuated_grew_at', FLOOR(EXTRACT(EPOCH FROM NOW()))::BIGINT, 'evacuated', '[]'::jsonb, 'pending', '[]'::jsonb, 'blocked', '[]'::jsonb, 'unrecorded', '[]'::jsonb)) WHERE id = $1"))
            .bind(n)
            .execute(pool)
            .await?;
        Ok(())
    }

    /// Appends `{sandbox_id, reason, since}` to the report's `unrecorded`.
    async fn unrecorded(pool: &PgPool, n: NodeId, sb: &str, reason: &str) -> TestResult {
        sqlx::query(sql!("UPDATE nodes SET drain_status = jsonb_set(drain_status, '{report,unrecorded}', (drain_status -> 'report' -> 'unrecorded') || jsonb_build_array(jsonb_build_object('sandbox_id', $2::TEXT, 'reason', $3::TEXT, 'since', 1))) WHERE id = $1"))
            .bind(n)
            .bind(sb)
            .bind(reason)
            .execute(pool)
            .await?;
        Ok(())
    }

    /// Appends `entry` to the report's list `key`.
    async fn append(pool: &PgPool, n: NodeId, key: &str, entry: Value) -> TestResult {
        sqlx::query(sql!("UPDATE nodes SET drain_status = jsonb_set(drain_status, ARRAY['report', $2::TEXT], COALESCE(drain_status -> 'report' -> $2::TEXT, '[]'::jsonb) || jsonb_build_array($3::JSONB)) WHERE id = $1"))
            .bind(n)
            .bind(key)
            .bind(entry)
            .execute(pool)
            .await?;
        Ok(())
    }

    /// The draining scene: the node captured the sandbox and lists it
    /// evacuated, and the controller holds it unrecorded for the
    /// unordered refusal of that capture, as the evacuation verdict says.
    async fn draining_scene(pool: &PgPool) -> TestResult<Scene> {
        let host = host();
        let n = node(pool, &host).await?;
        let other = node(pool, &self::host()).await?;
        draining(pool, n).await?;
        let (sb, capture) = paused(pool, n, &host, true).await?;
        report_evacuated(pool, n, sb, "full", capture).await?;
        let held = reported_verdict(pool, n, sb, capture).await?;
        let EvacuationVerdict::Holds(reason) = held else {
            return Err(format!("the scene's verdict doesn't hold: {held:?}").into());
        };
        // The text the tool requires is the store's own verdict.
        assert_eq!(reason, unordered_held(capture));
        unrecorded(pool, n, &sb.to_string(), &reason).await?;
        Ok(Scene {
            node: n,
            other,
            sb,
            capture,
        })
    }

    async fn reported_verdict(
        pool: &PgPool,
        n: NodeId,
        sb: SandboxId,
        capture: Uuid,
    ) -> TestResult<EvacuationVerdict> {
        let reported = ReportedEvacuation {
            sandbox_id: sb,
            artifact_id: capture,
        };
        Ok(evacuation_verdicts(pool, n, &[reported])
            .await?
            .into_iter()
            .next()
            .ok_or("no verdict")?)
    }

    /// A `draining` node whose report holds the sandbox for the unordered
    /// refusal: the dry run lists it eligible while other sandboxes' open
    /// entries leave the node passing, the pin applies, the wake selector
    /// takes the pinned capture and the controller's verdict releases it.
    #[tokio::test(flavor = "current_thread")]
    async fn draining_node_pins_the_unordered_hold_and_the_verdict_releases() -> TestResult {
        let db = pg_test_db().await?;
        let p = &db.pool;
        let dir = private_dir()?;
        let s = draining_scene(p).await?;
        let others = [Uuid::now_v7(), Uuid::now_v7(), Uuid::now_v7()];
        append(
            p,
            s.node,
            "pending",
            json!({"sandbox_id": others[0].to_string(), "wait": "hold"}),
        )
        .await?;
        append(
            p,
            s.node,
            "blocked",
            json!({"reason": "a node-wide problem"}),
        )
        .await?;
        unrecorded(
            p,
            s.node,
            &others[1].to_string(),
            "the node's suspend isn't projected onto the row yet",
        )
        .await?;
        let run = dry_run(p, s.node, None, 16).await?;
        assert!(run.node_refusals.is_empty(), "{:?}", run.node_refusals);
        assert_eq!(run.verdicts.len(), 1);
        let v = &run.verdicts[0];
        assert_eq!(v.refusals, Vec::<String>::new(), "{}", v.line(s.node, None));
        assert_eq!(v.status(), "eligible");
        assert_eq!(
            run.node.as_ref().map(NodeFacts::open_counts),
            Some((1, 1, 2))
        );
        assert!(!dry_run_complete(&run));
        let al = parse_allowlist(&allow_text(s.node, &run), s.node)?;
        let mut j = Journal::create(&dir.join("j.jsonl"))?;
        let sum = pin(p, s.node, &al, &mut j, 8).await?;
        assert_eq!(counts(&sum), (1, 0, 0));
        assert_eq!(sum.pinned_still_held, 0);
        assert_eq!(exit_status(&Ok(pin_complete(&sum))), 0);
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
        assert!(matches!(
            reported_verdict(p, s.node, s.sb, s.capture).await?,
            EvacuationVerdict::Released(_)
        ));
        let recs = journal(&dir.join("j.jsonl"))?;
        let after = recs.last().ok_or("no journal")?;
        assert_eq!(after["phase"], "after");
        assert_eq!(after["evacuation_verdict"], "released(Durable)");
        // Until the next tick records it, the report still lists it; the
        // pinned row is no candidate left, and the open entries of others
        // don't fail the node.
        let again = dry_run(p, s.node, None, 16).await?;
        assert!(again.verdicts.is_empty(), "{:?}", again.verdicts);
        assert!(dry_run_complete(&again));
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    /// An unrecorded entry with any other reason is no candidate: listed
    /// with its reason, never pinned, and it doesn't fail the dry run.
    #[tokio::test(flavor = "current_thread")]
    async fn draining_other_hold_is_no_candidate() -> TestResult {
        let db = pg_test_db().await?;
        let p = &db.pool;
        let s = draining_scene(p).await?;
        let other = format!(
            "a newer suspend upload may still need this node (reported artifact {})",
            s.capture
        );
        sqlx::query(sql!("UPDATE nodes SET drain_status = jsonb_set(drain_status, '{report,unrecorded,0,reason}', to_jsonb($2::TEXT)) WHERE id = $1"))
            .bind(s.node)
            .bind(&other)
            .execute(p)
            .await?;
        let run = dry_run(p, s.node, None, 16).await?;
        assert!(run.node_refusals.is_empty(), "{:?}", run.node_refusals);
        assert!(run.verdicts.is_empty(), "{:?}", run.verdicts);
        assert_eq!(
            run.not_candidates,
            [Unrecorded {
                sandbox_id: s.sb.to_string(),
                reason: other.clone(),
            }]
        );
        assert!(dry_run_complete(&run));
        assert!(parse_allowlist(&allow_text(s.node, &run), s.node).is_err());
        // Proven by name, as a pin's re-proof does: no candidate either.
        let v = verdict(p, &s).await?;
        assert_eq!(v.status(), "not_candidate", "{}", v.line(s.node, None));
        assert!(
            v.refusals
                .contains(&format!("unrecorded_other_hold({other:?})")),
            "{:?}",
            v.refusals
        );
        assert_eq!(current(p, s.sb).await?, None);
        Ok(())
    }

    /// The candidate itself still pending or blocked in the report: refused,
    /// a candidate left.
    #[tokio::test(flavor = "current_thread")]
    async fn draining_candidate_pending_or_blocked_is_refused() -> TestResult {
        let db = pg_test_db().await?;
        let p = &db.pool;
        for (key, reason) in [
            ("pending", "report_lists_pending"),
            ("blocked", "report_lists_blocked"),
        ] {
            let s = draining_scene(p).await?;
            let entry = if key == "pending" {
                json!({"sandbox_id": s.sb.to_string(), "wait": "moving"})
            } else {
                json!({"reason": format!("sandbox {} is stuck", s.sb)})
            };
            append(p, s.node, key, entry).await?;
            let run = dry_run(p, s.node, None, 16).await?;
            assert!(run.node_refusals.is_empty(), "{:?}", run.node_refusals);
            let v = run.verdicts.first().ok_or("no verdict")?;
            assert_eq!(v.status(), "refused", "{key}");
            assert!(
                v.refusals.iter().any(|r| r == reason),
                "{key}: {:?}",
                v.refusals
            );
            assert!(!dry_run_complete(&run));
        }
        Ok(())
    }

    /// A stale report, one of another drain, or none refuses the node.
    #[tokio::test(flavor = "current_thread")]
    async fn draining_report_must_be_fresh_and_this_drains() -> TestResult {
        let db = pg_test_db().await?;
        let p = &db.pool;
        let cases: &[(&'static str, &str)] = &[
            (
                sql!(
                    "UPDATE nodes SET drain_status = jsonb_set(drain_status, '{report,reported_at}', to_jsonb(FLOOR(EXTRACT(EPOCH FROM NOW()))::BIGINT - 301)) WHERE id = $1"
                ),
                "node_report_stale",
            ),
            (
                sql!(
                    "UPDATE nodes SET drain_status = jsonb_set(drain_status, '{generation}', to_jsonb((drain_status ->> 'generation')::BIGINT - 1)) WHERE id = $1"
                ),
                "node_report_not_this_drain",
            ),
            // A new drain started since: its start, not the report's.
            (
                sql!(
                    "UPDATE nodes SET drain_started_at = NOW() - INTERVAL '1 minute' WHERE id = $1"
                ),
                "node_report_not_this_drain",
            ),
            (
                sql!(
                    "UPDATE nodes SET drain_status = jsonb_set(drain_status, '{report,reported_at}', to_jsonb(FLOOR(EXTRACT(EPOCH FROM drain_started_at))::BIGINT - 1)) WHERE id = $1"
                ),
                "node_report_not_this_drain",
            ),
            (
                sql!("UPDATE nodes SET drain_status = drain_status - 'report' WHERE id = $1"),
                "node_report_missing",
            ),
        ];
        let mut failures = Vec::new();
        for (q, reason) in cases {
            let s = draining_scene(p).await?;
            sqlx::query(*q).bind(s.node).execute(p).await?;
            let run = dry_run(p, s.node, Some(vec![s.sb]), 4).await?;
            if !run.node_refusals.iter().any(|r| r.starts_with(reason)) || dry_run_complete(&run) {
                failures.push(format!("{reason}: node {:?}", run.node_refusals));
            }
            if run.verdicts.first().is_none_or(Verdict::eligible) {
                failures.push(format!("{reason}: row eligible"));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
        Ok(())
    }

    /// Between the dry run and the pin: an undrain stops the run with
    /// nothing written; `draining` to `drained` is no drift.
    #[tokio::test(flavor = "current_thread")]
    async fn draining_phase_drift_between_dry_run_and_pin() -> TestResult {
        let db = pg_test_db().await?;
        let p = &db.pool;
        let dir = private_dir()?;
        let s = draining_scene(p).await?;
        let al = allow(p, &s).await?;
        assert_eq!(al.rows.len(), 1);
        // `:undrain` of a v2 drain: the engine stays, the phase goes.
        sqlx::query(sql!("UPDATE nodes SET drain_phase = NULL WHERE id = $1"))
            .bind(s.node)
            .execute(p)
            .await?;
        let mut j = Journal::create(&dir.join("undrained.jsonl"))?;
        let e = pin(p, s.node, &al, &mut j, 8)
            .await
            .expect_err("an undrain stops");
        assert!(
            e.to_string().contains("node no longer passes its checks"),
            "{e}"
        );
        assert_eq!(current(p, s.sb).await?, None);
        let recs = journal(&dir.join("undrained.jsonl"))?;
        assert_eq!(recs.last().ok_or("no journal")?["phase"], "stopped");
        assert_eq!(recs.last().ok_or("no journal")?["pinned"], json!(false));

        let s = draining_scene(p).await?;
        let al = allow(p, &s).await?;
        sqlx::query(sql!("UPDATE nodes SET drain_phase = 'drained', drain_status = jsonb_set(drain_status, '{report,unrecorded}', '[]'::jsonb) WHERE id = $1"))
            .bind(s.node)
            .execute(p)
            .await?;
        let mut j = Journal::create(&dir.join("drained.jsonl"))?;
        let sum = pin(p, s.node, &al, &mut j, 8).await?;
        assert_eq!(counts(&sum), (1, 0, 0));
        assert_eq!(current(p, s.sb).await?, Some(s.capture));
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    /// A capture from before this drain started stays refused on a
    /// `draining` node, though the report holds it for the unordered
    /// refusal.
    #[tokio::test(flavor = "current_thread")]
    async fn draining_capture_before_the_drain_is_refused() -> TestResult {
        let db = pg_test_db().await?;
        let p = &db.pool;
        let s = draining_scene(p).await?;
        sqlx::query(sql!("UPDATE snapshots SET timestamp = NOW() - INTERVAL '30 minutes' WHERE sandbox_id = $1 AND local_artifact_id = $2"))
            .bind(s.sb)
            .bind(s.capture)
            .execute(p)
            .await?;
        let v = verdict(p, &s).await?;
        assert_eq!(v.status(), "refused");
        assert!(
            v.refusals
                .iter()
                .any(|r| r == "capture_registered_before_drain"),
            "{:?}",
            v.refusals
        );
        assert!(
            v.refusals
                .iter()
                .any(|r| r == "capture_timestamp_before_drain")
        );
        Ok(())
    }

    /// A pin the verdict still holds after (here: the capture's location
    /// isn't a storage URI a wake accepts, which the proof doesn't read) is
    /// kept, journaled with the verdict and counted, so the run isn't 0.
    #[tokio::test(flavor = "current_thread")]
    async fn draining_pin_the_verdict_still_holds_is_reported() -> TestResult {
        let db = pg_test_db().await?;
        let p = &db.pool;
        let dir = private_dir()?;
        let s = draining_scene(p).await?;
        sqlx::query(sql!("UPDATE snapshot_storage_locations SET storage_connection_string = 'not a storage uri' WHERE snapshot_id IN (SELECT id FROM snapshots WHERE sandbox_id = $1 AND local_artifact_id = $2)"))
            .bind(s.sb)
            .bind(s.capture)
            .execute(p)
            .await?;
        let al = allow(p, &s).await?;
        assert_eq!(al.rows.len(), 1);
        let mut j = Journal::create(&dir.join("j.jsonl"))?;
        let sum = pin(p, s.node, &al, &mut j, 8).await?;
        assert_eq!(counts(&sum), (1, 0, 0));
        assert_eq!(sum.pinned_still_held, 1);
        assert_eq!(exit_status(&Ok(pin_complete(&sum))), EXIT_INCOMPLETE);
        assert_eq!(current(p, s.sb).await?, Some(s.capture));
        let recs = journal(&dir.join("j.jsonl"))?;
        let after = recs.last().ok_or("no journal")?;
        assert_eq!(after["phase"], "after");
        let text = after["evacuation_verdict"].as_str().unwrap_or_default();
        assert!(text.starts_with("holds("), "{text}");
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    /// Pins, then a wake takes the row and starts it on an execution bound
    /// to another node by name, as a user's call that moved it does.
    fn pin_then_run_elsewhere(
        db: &Db,
        sb: SandboxId,
        a: LocalArtifactId,
        t: OffsetDateTime,
        n: Option<NodeId>,
    ) -> BoxFuture<'_, R<bool>> {
        Box::pin(async move {
            let pinned = restore_pin::pin_restore_source(db, sb, a, t, n).await?;
            sqlx::query(sql!("INSERT INTO sandbox_k8s_executions (sandbox_id, generation, pod_name, pod_namespace, k8s_node_name, state, active) VALUES ($1, 2, $2, 'ns', 'w-elsewhere', 'running', TRUE)"))
                .bind(sb)
                .bind(format!("p-{sb}-2"))
                .execute(db.into_sqlx())
                .await?;
            sqlx::query(sql!(
                "UPDATE sandboxes SET lifecycle = 'started' WHERE id = $1"
            ))
            .bind(sb)
            .execute(db.into_sqlx())
            .await?;
            Ok(pinned)
        })
    }

    /// A row a wake takes right after its pin on a `draining` node keeps
    /// the verdict: `restoring` with no execution bound elsewhere still
    /// holds, is journaled so and leaves the run unfinished; one started on
    /// another node is released and the run is complete.
    #[tokio::test(flavor = "current_thread")]
    async fn draining_pin_then_wake_carries_the_verdict() -> TestResult {
        let db = pg_test_db().await?;
        let p = &db.pool;
        let dir = private_dir()?;
        let cases: [(PinWrite, bool); 2] = [(pin_then_wake, true), (pin_then_run_elsewhere, false)];
        for (i, (write, holds)) in cases.into_iter().enumerate() {
            let s = draining_scene(p).await?;
            let al = allow(p, &s).await?;
            assert_eq!(al.rows.len(), 1);
            let path = dir.join(format!("{i}.jsonl"));
            let mut j = Journal::create(&path)?;
            let sum = pin_with(p, s.node, &al, &mut j, 8, write).await?;
            assert_eq!(counts(&sum), (0, 1, 0), "case {i}");
            assert_eq!(sum.pinned_still_held, usize::from(holds), "case {i}");
            let status = exit_status(&Ok(pin_complete(&sum)));
            assert_eq!(status, if holds { EXIT_INCOMPLETE } else { 0 }, "case {i}");
            let recs = journal(&path)?;
            let after = recs.last().ok_or("no journal")?;
            assert_eq!(after["phase"], "after", "case {i}");
            assert_eq!(after["woke_after_pin"], json!(true), "case {i}");
            let text = after["evacuation_verdict"].as_str().unwrap_or_default();
            if holds {
                assert!(
                    text.starts_with("holds(the row is restoring"),
                    "case {i}: {text}"
                );
            } else {
                assert_eq!(text, "released(RunsElsewhere)", "case {i}");
            }
        }
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    /// `--max-candidates` bounds candidates only: unrecorded entries held for
    /// another reason are listed apart and never count toward it.
    #[tokio::test(flavor = "current_thread")]
    async fn draining_cap_counts_candidates_only() -> TestResult {
        let db = pg_test_db().await?;
        let p = &db.pool;
        let host = host();
        let n = node(p, &host).await?;
        draining(p, n).await?;
        let evacuate = |sb: SandboxId, capture: Uuid| json!({"sandbox_id": sb.to_string(), "artifact_kind": "full", "artifact_id": capture.to_string()});
        for _ in 0..2 {
            let (sb, capture) = paused(p, n, &host, true).await?;
            append(p, n, "evacuated", evacuate(sb, capture)).await?;
            let other = format!(
                "a newer suspend upload may still need this node (reported artifact {capture})"
            );
            unrecorded(p, n, &sb.to_string(), &other).await?;
        }
        let run = dry_run(p, n, None, 1).await?;
        assert!(run.node_refusals.is_empty(), "{:?}", run.node_refusals);
        assert!(run.verdicts.is_empty(), "{:?}", run.verdicts);
        assert_eq!(run.not_candidates.len(), 2);
        assert!(dry_run_complete(&run));
        for _ in 0..2 {
            let (sb, capture) = paused(p, n, &host, true).await?;
            append(p, n, "evacuated", evacuate(sb, capture)).await?;
            unrecorded(p, n, &sb.to_string(), &unordered_held(capture)).await?;
        }
        let e = dry_run(p, n, None, 1)
            .await
            .err()
            .ok_or("two candidates over a cap of 1 must refuse")?;
        assert!(e.to_string().starts_with("more than 1 candidates"), "{e}");
        let run = dry_run(p, n, None, 2).await?;
        assert_eq!(run.verdicts.iter().filter(|v| v.eligible()).count(), 2);
        assert_eq!(run.not_candidates.len(), 2);
        Ok(())
    }

    /// The candidate's `evacuated` entry missing, or naming another capture
    /// than the unordered hold does: refused, and a pin writes nothing.
    #[tokio::test(flavor = "current_thread")]
    async fn draining_evacuated_entry_must_match_the_hold() -> TestResult {
        let db = pg_test_db().await?;
        let p = &db.pool;
        let dir = private_dir()?;
        let cases: [(&'static str, &str); 2] = [
            (
                sql!(
                    "UPDATE nodes SET drain_status = jsonb_set(drain_status, '{report,evacuated}', '[]'::jsonb) WHERE id = $1"
                ),
                "report_evacuated_entry_not_one_full",
            ),
            (
                sql!(
                    "UPDATE nodes SET drain_status = jsonb_set(drain_status, '{report,evacuated,0,artifact_id}', to_jsonb(gen_random_uuid()::TEXT)) WHERE id = $1"
                ),
                "report_hold_names_another_capture",
            ),
        ];
        for (i, (q, reason)) in cases.into_iter().enumerate() {
            let s = draining_scene(p).await?;
            let al = allow(p, &s).await?;
            assert_eq!(al.rows.len(), 1, "case {i}");
            sqlx::query(q).bind(s.node).execute(p).await?;
            let v = verdict(p, &s).await?;
            assert_eq!(v.status(), "refused", "case {i}: {:?}", v.refusals);
            assert!(
                v.refusals.iter().any(|r| r == reason),
                "case {i}: {:?}",
                v.refusals
            );
            let mut j = Journal::create(&dir.join(format!("{i}.jsonl")))?;
            let sum = pin(p, s.node, &al, &mut j, 8).await?;
            assert_eq!(counts(&sum), (0, 0, 1), "case {i}");
            assert_eq!(sum.refused_by_reason.get(reason), Some(&1), "case {i}");
            assert_eq!(exit_status(&Ok(pin_complete(&sum))), EXIT_INCOMPLETE);
            assert_eq!(current(p, s.sb).await?, None, "case {i}");
        }
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    /// A journal that fails after a committed pin still leaves the row and
    /// its pin state on stderr, said before the failing append.
    #[tokio::test(flavor = "current_thread")]
    async fn a_journal_failure_after_the_pin_still_names_the_row() -> TestResult {
        let db = pg_test_db().await?;
        let p = &db.pool;
        let dir = private_dir()?;
        let s = scene(p).await?;
        let al = allow(p, &s).await?;
        let mut j = Journal::create(&dir.join("j.jsonl"))?;
        j.fail_after = Some(1);
        STOP_LINES.with(|l| l.borrow_mut().clear());
        let e = pin(p, s.node, &al, &mut j, 8)
            .await
            .expect_err("the journal fails after the intent record");
        assert!(e.to_string().contains("journal append failed"), "{e}");
        assert_eq!(
            current(p, s.sb).await?,
            Some(s.capture),
            "the pin committed"
        );
        let want = format!("sandbox={} stopped pinned=true", s.sb);
        let lines = STOP_LINES.with(|l| l.borrow().clone());
        assert!(lines.iter().any(|l| l.starts_with(&want)), "{lines:?}");
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }

    /// A dry run that leaves no row eligible writes no allowlist and says
    /// why: a refused node (missing, or not draining with no drain start
    /// recorded) and a passing node with no candidate. What the writer
    /// would have produced for each is refused by name.
    #[tokio::test(flavor = "current_thread")]
    async fn a_run_with_no_eligible_row_writes_no_allowlist() -> TestResult {
        let db = pg_test_db().await?;
        let p = &db.pool;
        let undrained = node(p, &host()).await?;
        let clean = node(p, &host()).await?;
        drain(p, clean).await?;
        let cases = [
            (NodeId::new(), "node_missing", "records no drain_started_at"),
            (
                undrained,
                "the node fails its checks",
                "records no drain_started_at",
            ),
            (clean, "no row is eligible", "allowlist has no rows"),
        ];
        for (n, why, parse_refusal) in cases {
            let run = dry_run(p, n, None, 4).await?;
            assert!(run.verdicts.iter().all(|v| !v.eligible()));
            let e = allowlist_to_write(n, &run).expect_err("no allowlist without an eligible row");
            assert!(e.contains(why), "{n}: {e}");
            let e = parse_allowlist(&allow_text(n, &run), n).expect_err("header only");
            assert!(e.to_string().contains(parse_refusal), "{n}: {e}");
        }
        let s = scene(p).await?;
        let run = dry_run(p, s.node, None, 4).await?;
        let text = allowlist_to_write(s.node, &run).map_err(|e| format!("eligible row: {e}"))?;
        assert_eq!(parse_allowlist(&text, s.node)?.rows.len(), 1);
        Ok(())
    }

    /// The reason text the controller stores today for the unordered hold,
    /// written as a literal: the tool must still find the sandbox held by
    /// it, and the store's verdict must still say exactly it. A change to
    /// the text fails here, so stored reports written with the old text are
    /// a decision, not a silent `not_candidate` and a dry run that exits 0.
    #[tokio::test(flavor = "current_thread")]
    async fn the_stored_unordered_hold_text_is_the_one_the_tool_matches() -> TestResult {
        let db = pg_test_db().await?;
        let p = &db.pool;
        let host = host();
        let n = node(p, &host).await?;
        draining(p, n).await?;
        let (sb, capture) = paused(p, n, &host, true).await?;
        report_evacuated(p, n, sb, "full", capture).await?;
        let stored = format!("a wake refuses unordered captures (reported artifact {capture})");
        assert_eq!(
            reported_verdict(p, n, sb, capture).await?,
            EvacuationVerdict::Holds(stored.clone())
        );
        unrecorded(p, n, &sb.to_string(), &stored).await?;
        let run = dry_run(p, n, None, 16).await?;
        assert_eq!(run.verdicts.len(), 1, "the stored text names no candidate");
        assert_eq!(
            run.verdicts[0].status(),
            "eligible",
            "{:?}",
            run.verdicts[0].refusals
        );
        assert!(run.not_candidates.is_empty());
        Ok(())
    }

    /// A lock the store's write cannot get within the tool's `lock_timeout`
    /// (`55P03`) rolls the write back: the stop is journaled `pinned:
    /// false` with its reason, not `null`, and the row holds no pin.
    #[tokio::test(flavor = "current_thread")]
    async fn a_write_lock_timeout_journals_nothing_committed() -> TestResult {
        let db = pg_test_db_with_max_connections(4).await?;
        let p = &db.pool;
        let dir = private_dir()?;
        let s = scene(p).await?;
        let al = allow(p, &s).await?;
        // The tool's own session setting, on a pool of its own.
        let opts = PgConnectOptions::from_str(&db.database_url)?.options([("lock_timeout", "200")]);
        let tool = PgPoolOptions::new()
            .max_connections(2)
            .connect_with(opts)
            .await?;
        let mut blocker = p.begin().await?;
        sqlx::query(sql!("SELECT 1 FROM sandboxes WHERE id = $1 FOR UPDATE"))
            .bind(s.sb)
            .fetch_all(&mut *blocker)
            .await?;
        let path = dir.join("j.jsonl");
        let mut j = Journal::create(&path)?;
        let res = pin(&tool, s.node, &al, &mut j, 8).await;
        blocker.rollback().await?;
        let e = res.expect_err("the run stops");
        assert!(e.to_string().contains("nothing committed"), "{e}");
        let recs = journal(&path)?;
        let last = recs.last().ok_or("no journal")?;
        assert_eq!(last["phase"], "stopped", "{last}");
        assert_eq!(last["pinned"], json!(false), "{last}");
        assert_eq!(
            last["reasons"],
            json!(["write_lock_not_available"]),
            "{last}"
        );
        assert_eq!(current(p, s.sb).await?, None);
        std::fs::remove_dir_all(&dir)?;
        Ok(())
    }
}
