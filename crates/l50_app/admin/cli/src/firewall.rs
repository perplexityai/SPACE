//! `space-admin-cli firewall ...`: firewall rules and their rollouts, through
//! `/admin/api/v1/firewall-rules` and `/admin/api/v1/firewall-rollouts`. The
//! server validates every write and owns the phase rules; this module sends
//! requests and renders what comes back.

use std::{io::Write, path::Path};

use comfy_table::{Table, presets::UTF8_FULL_CONDENSED};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use uuid::Uuid;

use crate::{
    admin_client::{ADMIN_API_PREFIX, AdminClient, CliError, opt_num},
    cli::{FirewallCommands, FirewallRolloutCommands, FirewallRulesCommands, RolloutChange},
    runtime::{Paged, decode, merged_pages_json, with_query},
};

/// The command that shows whether a push or rollback landed. Not
/// `--unfinished`: an aborted rollout is finished.
const START_CHECK: &str = "firewall rollout list";

/// How to retry a rollback.
const ROLLBACK_RETRY: &str = "Finished rollouts count: an aborted rollback is one. Retry only \
                              with `--to <revision>`; without it, the target can change.";

/// `POST /firewall-rollouts`'s body.
#[derive(Debug, Serialize)]
struct PushBody {
    expected_adopted_revision_id: Option<Uuid>,
    reason: String,
    /// The file's text, unparsed, so the server's strict decoder sees any
    /// duplicate key.
    revision: Box<RawValue>,
}

/// `POST /firewall-rollouts:rollback`'s body. With a null target, the server
/// picks the default from before the latest rollout.
#[derive(Debug, Serialize)]
struct RollbackBody {
    expected_adopted_revision_id: Option<Uuid>,
    reason: String,
    revision_id: Option<Uuid>,
}

#[derive(Debug, Deserialize)]
struct Adopted {
    adopted_revision_id: Option<Uuid>,
    revision: Option<serde_json::Value>,
}

#[derive(Debug, Deserialize)]
struct StoredRevision {
    revision_id: Uuid,
    created_at: String,
    revision: serde_json::Value,
}

#[derive(Debug, Deserialize)]
struct Pushed {
    revision_id: Uuid,
    rollout_id: Uuid,
    generation: u64,
    review: Review,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Review {
    FirstPush,
    Against {
        base_revision_id: Uuid,
        changes: Vec<RuleChange>,
        reordered: bool,
    },
}

#[derive(Debug, Deserialize)]
struct RuleChange {
    change: String,
    rule_id: String,
}

#[derive(Debug, Deserialize)]
struct ItemCounts {
    unissued: u64,
    awaiting_proof: u64,
    in_flight: u64,
    done: u64,
    failed: u64,
}

#[derive(Debug, Deserialize)]
struct Rollout {
    id: Uuid,
    to_revision_id: Uuid,
    phase: String,
    generation: u64,
    reason: String,
    created_at: String,
    created_by_user_id: Option<Uuid>,
    updated_at: String,
    updated_by_user_id: Option<Uuid>,
    finished_at: Option<String>,
    targets: u64,
    items: ItemCounts,
    /// `None` from a server that doesn't report it.
    #[serde(default)]
    skipped: Option<u64>,
    /// `None` from a server that doesn't split skips by reason.
    #[serde(default)]
    skips: Option<Skips>,
    adopted: bool,
    awaiting_promotion: bool,
}

#[derive(Debug, Deserialize)]
struct Skips {
    node_offline: u64,
    node_unregistered: u64,
    node_fenced: u64,
    unrecorded: u64,
}

impl Rollout {
    /// The SKIPPED cell: a completed rollout's skipped targets, or those an
    /// unfinished one has skipped as offline so far.
    fn skipped_cell(&self) -> String {
        if self.phase == "completed" {
            return self
                .skipped
                .map_or_else(|| "?".to_string(), |n| n.to_string());
        }
        self.skips
            .as_ref()
            .map_or_else(|| "?".to_string(), |skips| skips.node_offline.to_string())
    }
}

#[derive(Debug, Deserialize)]
struct RolloutPage {
    rollouts: Vec<Rollout>,
    next_after: Option<Uuid>,
}

impl Paged for RolloutPage {
    const NEWEST_FIRST: bool = true;

    fn next_after(&self) -> Option<Uuid> {
        self.next_after
    }
}

#[derive(Debug, Deserialize)]
struct Issued {
    assignment_generation: u64,
}

#[derive(Debug, Deserialize)]
struct Item {
    node_id: Uuid,
    phase: String,
    attempts: u64,
    last_error: Option<String>,
    issued: Option<Issued>,
    #[serde(default)]
    current_assignment: Option<CurrentAssignment>,
    #[serde(default)]
    evidence: Option<Evidence>,
    /// Absent from a server that predates it.
    #[serde(default)]
    skip: Option<Skip>,
    /// Absent from a server that predates it.
    #[serde(default)]
    node: Option<NodeNow>,
    /// Absent from a server that predates it.
    blocker: Option<String>,
}

#[derive(Debug, Deserialize)]
struct CurrentAssignment {
    revision_id: Uuid,
}

#[derive(Debug, Deserialize)]
struct Evidence {
    age_seconds: i64,
}

#[derive(Debug, Deserialize)]
struct Skip {
    reason: String,
}

#[derive(Debug, Deserialize)]
struct NodeNow {
    registered: bool,
    fenced: bool,
    online: bool,
    offline_since: Option<String>,
}

impl NodeNow {
    fn cell(&self) -> String {
        match self {
            Self {
                registered: false, ..
            } => "unregistered".to_string(),
            Self { fenced: true, .. } => "fenced".to_string(),
            Self { online: true, .. } => "online".to_string(),
            Self {
                offline_since: Some(since),
                ..
            } => format!("offline since {since}"),
            Self { .. } => "offline".to_string(),
        }
    }
}

#[derive(Debug, Deserialize)]
struct ItemPage {
    items: Vec<Item>,
    next_after: Option<Uuid>,
}

impl Paged for ItemPage {
    fn next_after(&self) -> Option<Uuid> {
        self.next_after
    }
}

#[derive(Debug, Deserialize)]
struct PhaseResponse {
    id: Uuid,
    phase: String,
    generation: u64,
}

fn admin_url(base_url: &str, path: &str) -> String {
    format!("{base_url}{ADMIN_API_PREFIX}{path}")
}

fn pretty(value: &serde_json::Value) -> Result<String, CliError> {
    serde_json::to_string_pretty(value).map_err(|err| CliError::Decode(err.to_string()))
}

/// The file's text as one JSON value, left unparsed so a duplicate key
/// reaches the server.
fn read_revision(path: &Path) -> Result<Box<RawValue>, CliError> {
    let text = std::fs::read_to_string(path)
        .map_err(|err| CliError::Argument(format!("could not read {}: {err}", path.display())))?;
    RawValue::from_string(text).map_err(|err| {
        CliError::Argument(format!("{} is not one JSON value: {err}", path.display()))
    })
}

impl AdminClient {
    pub(crate) async fn firewall_command(
        &self,
        command: FirewallCommands,
    ) -> Result<String, CliError> {
        match command {
            FirewallCommands::Rules { command } => self.rules_command(command).await,
            FirewallCommands::Rollout { command } => self.rollout_command(command).await,
        }
    }

    async fn rules_command(&self, command: FirewallRulesCommands) -> Result<String, CliError> {
        match command {
            FirewallRulesCommands::Show { json } => {
                let url = admin_url(&self.base_url, "/firewall-rules");
                let body = self.send(self.http.get(url)).await?;
                if json {
                    return Ok(body);
                }
                let adopted: Adopted = decode(&body, "firewall rules")?;
                match (adopted.adopted_revision_id, adopted.revision) {
                    (Some(id), Some(revision)) => {
                        Ok(format!("Adopted revision: {id}\n{}", pretty(&revision)?))
                    }
                    _ => Ok("Nothing is adopted.".to_string()),
                }
            }
            FirewallRulesCommands::Revision { id, out, json } => {
                let url = admin_url(&self.base_url, &format!("/firewall-rules/revisions/{id}"));
                let body = self.send(self.http.get(url)).await?;
                if json {
                    return Ok(body);
                }
                let stored: StoredRevision = decode(&body, "firewall rules revision")?;
                let document = pretty(&stored.revision)?;
                let Some(out) = out else {
                    return Ok(format!(
                        "Revision {}, created {}:\n{document}",
                        stored.revision_id, stored.created_at
                    ));
                };
                // Never over an existing file, which may be an edited candidate.
                std::fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(&out)
                    .and_then(|mut file| writeln!(file, "{document}"))
                    .map_err(|err| {
                        CliError::Argument(format!("could not write {}: {err}", out.display()))
                    })?;
                Ok(format!(
                    "Wrote revision {} to {}.",
                    stored.revision_id,
                    out.display()
                ))
            }
        }
    }

    async fn rollout_command(&self, command: FirewallRolloutCommands) -> Result<String, CliError> {
        match command {
            FirewallRolloutCommands::Push {
                file,
                expected_default,
                reason,
                json,
            } => {
                let body = PushBody {
                    expected_adopted_revision_id: expected_default.0,
                    reason,
                    revision: read_revision(&file)?,
                };
                let request = self
                    .http
                    .post(admin_url(&self.base_url, "/firewall-rollouts"))
                    .json(&body);
                self.start_rollout(request, "push", START_CHECK, json).await
            }
            FirewallRolloutCommands::Rollback {
                to,
                expected_default,
                reason,
                json,
            } => {
                let body = RollbackBody {
                    expected_adopted_revision_id: expected_default.0,
                    reason,
                    revision_id: to,
                };
                let request = self
                    .http
                    .post(admin_url(&self.base_url, "/firewall-rollouts:rollback"))
                    .json(&body);
                self.start_rollout(request, "rollback", START_CHECK, json)
                    .await
                    .map_err(|error| match error {
                        CliError::Transport(message) => {
                            CliError::Transport(format!("{message}. {ROLLBACK_RETRY}"))
                        }
                        other => other,
                    })
            }
            FirewallRolloutCommands::Show { id, json } => {
                let url = admin_url(&self.base_url, &format!("/firewall-rollouts/{id}"));
                let body = self.send(self.http.get(url)).await?;
                if json {
                    return Ok(body);
                }
                Ok(render_rollout(&decode(&body, "firewall rollout")?))
            }
            FirewallRolloutCommands::List { unfinished, json } => {
                let pages = self
                    .fetch_pages::<RolloutPage>(
                        |after| {
                            with_query(
                                admin_url(&self.base_url, "/firewall-rollouts"),
                                &[
                                    ("unfinished", unfinished.then(|| "true".to_string())),
                                    ("after", after.map(|after| after.to_string())),
                                ],
                            )
                        },
                        None,
                        true,
                        "firewall rollout list",
                    )
                    .await?;
                let (raw, typed): (Vec<_>, Vec<_>) = pages.into_iter().unzip();
                if json {
                    return merged_pages_json(raw, "rollouts");
                }
                let rollouts: Vec<_> = typed.into_iter().flat_map(|page| page.rollouts).collect();
                Ok(render_rollouts(&rollouts, unfinished))
            }
            FirewallRolloutCommands::Items { id, phase, json } => {
                let pages = self
                    .fetch_pages::<ItemPage>(
                        |after| {
                            with_query(
                                admin_url(
                                    &self.base_url,
                                    &format!("/firewall-rollouts/{id}/items"),
                                ),
                                &[
                                    ("phase", phase.map(|phase| phase.as_str().to_string())),
                                    ("after", after.map(|after| after.to_string())),
                                ],
                            )
                        },
                        None,
                        true,
                        "firewall rollout items",
                    )
                    .await?;
                let (raw, typed): (Vec<_>, Vec<_>) = pages.into_iter().unzip();
                if json {
                    return merged_pages_json(raw, "items");
                }
                let items: Vec<_> = typed.into_iter().flat_map(|page| page.items).collect();
                Ok(render_items(&items))
            }
            FirewallRolloutCommands::Pause(change) => self.change_rollout("pause", change).await,
            FirewallRolloutCommands::Resume(change) => self.change_rollout("resume", change).await,
            FirewallRolloutCommands::Promote(change) => {
                self.change_rollout("promote", change).await
            }
            FirewallRolloutCommands::Abort(change) => self.change_rollout("abort", change).await,
        }
    }

    /// A push or rollback, which both answer with the rollout they started.
    async fn start_rollout(
        &self,
        request: reqwest::RequestBuilder,
        action: &str,
        check: &str,
        json: bool,
    ) -> Result<String, CliError> {
        let body = self.send_write(request, None, check).await?;
        if json {
            return Ok(body);
        }
        Ok(render_pushed(&decode(
            &body,
            &format!("firewall rollout {action}"),
        )?))
    }

    /// `POST /firewall-rollouts/{id}:{action}` at the generation the operator
    /// read.
    async fn change_rollout(
        &self,
        action: &str,
        change: RolloutChange,
    ) -> Result<String, CliError> {
        let RolloutChange {
            id,
            reason,
            if_generation,
            json,
        } = change;
        let request = self
            .http
            .post(admin_url(
                &self.base_url,
                &format!("/firewall-rollouts/{id}:{action}"),
            ))
            .json(&serde_json::json!({ "reason": reason }));
        let check = format!("firewall rollout show {id}");
        let body = self
            .send_write(request, Some(if_generation), &check)
            .await?;
        if json {
            return Ok(body);
        }
        let response: PhaseResponse = decode(&body, &format!("firewall rollout {action}"))?;
        let mut out = format!(
            "Rollout {} is now {} (generation {}).",
            response.id, response.phase, response.generation
        );
        match (action, response.phase.as_str()) {
            ("abort", _) => out.push_str(&format!(
                "\nNodes may still be assigned its revision: `firewall rollout items {} --json` \
                 shows each node's current_assignment. Only `firewall rollout rollback` proves \
                 a former default is enforced.",
                response.id
            )),
            // A promoted rollout paused before rolling issued anything resumes as a canary.
            ("resume", "canary") => out.push_str(&format!(
                "\nIf it had been promoted, promote it again once `firewall rollout show {}` \
                 says \"Promotion ready: yes\".",
                response.id
            )),
            _ => {}
        }
        Ok(out)
    }
}

fn render_pushed(pushed: &Pushed) -> String {
    let review = match &pushed.review {
        Review::FirstPush => "Review: first push, with no adopted revision to compare.".to_string(),
        Review::Against {
            base_revision_id,
            changes,
            reordered,
        } => {
            let mut parts: Vec<_> = changes
                .iter()
                .map(|change| format!("{} {}", change.change, change.rule_id))
                .collect();
            if *reordered {
                parts.push("rule order changed".to_string());
            }
            if parts.is_empty() {
                parts.push("no rule changes".to_string());
            }
            format!("Review against {base_revision_id}: {}.", parts.join(", "))
        }
    };
    let id = pushed.rollout_id;
    format!(
        "Started rollout {id} (generation {generation}) for revision {}.\n{review}\n\
         Next: once `firewall rollout show {id}` says \"Promotion ready: yes\", run \
         `firewall rollout promote {id} --if-generation {generation} --reason TEXT`.",
        pushed.revision_id,
        generation = pushed.generation,
    )
}

fn user_or(user: Option<Uuid>, otherwise: &str) -> String {
    user.map_or_else(|| otherwise.to_string(), |id| id.to_string())
}

fn yes_no(value: bool) -> &'static str {
    if value { "yes" } else { "no" }
}

fn render_rollout(rollout: &Rollout) -> String {
    let items = &rollout.items;
    let mut out = format!(
        "Rollout: {}\nRevision: {}\nPhase: {} (generation {})\n\
         Items: {} targets: {} unissued, {} awaiting proof, {} in flight, {} done, {} failed\n\
         Adopted: {}\nPromotion ready: {}\nReason: {}\nCreated: {} by {}\nUpdated: {} by {}",
        rollout.id,
        rollout.to_revision_id,
        rollout.phase,
        rollout.generation,
        rollout.targets,
        items.unissued,
        items.awaiting_proof,
        items.in_flight,
        items.done,
        items.failed,
        yes_no(rollout.adopted),
        yes_no(rollout.awaiting_promotion),
        rollout.reason,
        rollout.created_at,
        user_or(rollout.created_by_user_id, "-"),
        rollout.updated_at,
        user_or(rollout.updated_by_user_id, "the controller"),
    );
    if let Some(finished_at) = &rollout.finished_at {
        out.push_str(&format!("\nFinished: {finished_at}"));
    }
    if rollout.phase == "completed" {
        let skipped = rollout
            .skipped
            .map_or_else(|| "unknown".to_string(), |n| n.to_string());
        out.push_str(&format!("\nSkipped: {skipped}"));
        if let (Some(1..), Some(skips)) = (rollout.skipped, &rollout.skips) {
            out.push_str(&format!(
                " (node_offline {}, node_unregistered {}, node_fenced {}, unrecorded {})\n\
                 Skipped targets proved nothing: list them with \
                 `firewall rollout items {} --phase pending`, then re-roll as the README says.",
                skips.node_offline,
                skips.node_unregistered,
                skips.node_fenced,
                skips.unrecorded,
                rollout.id,
            ));
        }
    } else if let Some(skips) = rollout
        .skips
        .as_ref()
        .filter(|skips| skips.node_offline > 0)
    {
        out.push_str(&format!(
            "\nSkipped offline: {} (never leased again; completion counts them as skipped)",
            skips.node_offline
        ));
    }
    out
}

fn render_rollouts(rollouts: &[Rollout], unfinished: bool) -> String {
    if rollouts.is_empty() {
        return if unfinished {
            "No unfinished rollouts.".to_string()
        } else {
            "No rollouts.".to_string()
        };
    }
    let mut table = Table::new();
    table.load_style(UTF8_FULL_CONDENSED);
    table.set_header(vec![
        "ROLLOUT",
        "REVISION",
        "PHASE",
        "GENERATION",
        "TARGETS",
        "UNISSUED",
        "AWAITING PROOF",
        "IN FLIGHT",
        "DONE",
        "FAILED",
        "SKIPPED",
        "ADOPTED",
        "CREATED",
        "BY",
        "REASON",
    ]);
    for rollout in rollouts {
        let items = &rollout.items;
        table.add_row(vec![
            rollout.id.to_string(),
            rollout.to_revision_id.to_string(),
            rollout.phase.clone(),
            rollout.generation.to_string(),
            rollout.targets.to_string(),
            items.unissued.to_string(),
            items.awaiting_proof.to_string(),
            items.in_flight.to_string(),
            items.done.to_string(),
            items.failed.to_string(),
            rollout.skipped_cell(),
            yes_no(rollout.adopted).to_string(),
            rollout.created_at.clone(),
            user_or(rollout.created_by_user_id, "-"),
            rollout.reason.clone(),
        ]);
    }
    table.to_string()
}

fn render_items(items: &[Item]) -> String {
    if items.is_empty() {
        return "No items.".to_string();
    }
    let mut table = Table::new();
    table.load_style(UTF8_FULL_CONDENSED);
    table.set_header(vec![
        "NODE",
        "PHASE",
        "BLOCKER",
        "SKIPPED",
        "NODE NOW",
        "REVISION NOW",
        "EVIDENCE AGE",
        "ATTEMPTS",
        "ISSUED",
        "LAST ERROR",
    ]);
    for item in items {
        table.add_row(vec![
            item.node_id.to_string(),
            item.phase.clone(),
            item.blocker.clone().unwrap_or_else(|| "-".to_string()),
            item.skip
                .as_ref()
                .map_or_else(|| "-".to_string(), |skip| skip.reason.clone()),
            item.node
                .as_ref()
                .map_or_else(|| "-".to_string(), NodeNow::cell),
            item.current_assignment.as_ref().map_or_else(
                || "-".to_string(),
                |current| current.revision_id.to_string(),
            ),
            item.evidence.as_ref().map_or_else(
                || "-".to_string(),
                |evidence| format!("{}s", evidence.age_seconds),
            ),
            item.attempts.to_string(),
            opt_num(
                item.issued
                    .as_ref()
                    .map(|issued| issued.assignment_generation),
            ),
            item.last_error.clone().unwrap_or_else(|| "-".to_string()),
        ]);
    }
    table.to_string()
}

#[cfg(test)]
mod tests;
