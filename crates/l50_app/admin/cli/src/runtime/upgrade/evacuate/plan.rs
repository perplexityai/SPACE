use std::{collections::BTreeMap, fmt, time::Duration};

use pplx_space_admin_protocol::{AdminNodeResponse, DrainRequest};
use pplx_space_node_drain::{NodeDrainEngine, V2DrainPhase};
use pplx_space_node_model::{
    NodeAddress, NodeDrain, NodeDrainMode, NodeDrainPhase, NodeManagedBy, NodeRole,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::super::{CliError, NodeInventoryEntry, parse_duration};

const MAX_V2_HOLD_SECONDS: u64 = 31_536_000;
const V1_DRAIN_REFUSED_WHILE_V2_ENABLED: &str = "drain_v1_refused_while_v2_enabled";

#[derive(Deserialize)]
struct ApiErrorBody {
    code: Option<String>,
}

pub(in super::super) fn parse_hold_duration(raw: &str) -> Result<Duration, String> {
    let parsed = parse_duration(raw)?;
    if parsed.subsec_nanos() != 0 {
        return Err(format!(
            "duration {raw:?} must be a whole number of seconds (e.g. 0s, 30s, 5m)"
        ));
    }
    if parsed.as_secs() > MAX_V2_HOLD_SECONDS {
        return Err(format!(
            "duration {raw:?} exceeds maximum v2 hold window ({MAX_V2_HOLD_SECONDS}s)"
        ));
    }
    Ok(parsed)
}

pub(super) fn resolve_inventory_node(
    reference: &str,
    entries: &BTreeMap<Uuid, NodeInventoryEntry>,
) -> Result<Uuid, CliError> {
    let trimmed = reference.trim();
    if trimmed.is_empty() {
        return Err(CliError::Argument(
            "--node value must not be empty".to_string(),
        ));
    }
    if let Ok(exact_id) = Uuid::parse_str(trimmed) {
        return entries
            .contains_key(&exact_id)
            .then_some(exact_id)
            .ok_or_else(|| CliError::Argument(format!("no registered node matches {trimmed:?}")));
    }
    let parsed_addr = trimmed.parse::<NodeAddress>().ok();
    let exact: Vec<Uuid> = entries
        .values()
        .filter(|e| {
            e.k8s_node_name.as_deref() == Some(trimmed)
                || e.name.as_deref() == Some(trimmed)
                || parsed_addr.is_some_and(|addr| e.address == Some(addr))
        })
        .map(|e| e.id)
        .collect();
    match exact.as_slice() {
        [only] => return Ok(*only),
        many @ [_, _, ..] => return Err(ambiguous_inventory_error(trimmed, many)),
        [] => {}
    }
    if trimmed.len() < 4 {
        return Err(CliError::Argument(format!(
            "no node matches {trimmed:?}; id prefixes must be at least 4 characters"
        )));
    }
    let prefix: Vec<Uuid> = entries
        .keys()
        .copied()
        .filter(|id| id.to_string().starts_with(trimmed))
        .collect();
    match prefix.as_slice() {
        [] => Err(CliError::Argument(format!("no node matches {trimmed:?}"))),
        [only] => Ok(*only),
        many => Err(ambiguous_inventory_error(trimmed, many)),
    }
}

fn ambiguous_inventory_error(reference: &str, matches: &[Uuid]) -> CliError {
    let ids = matches
        .iter()
        .map(Uuid::to_string)
        .collect::<Vec<_>>()
        .join(", ");
    CliError::Argument(format!(
        "node reference {reference:?} is ambiguous, matches {} nodes: {ids}",
        matches.len()
    ))
}

pub(super) fn is_v1_refused_while_v2_enabled(err: &CliError) -> bool {
    let CliError::Api { status: 409, body } = err else {
        return false;
    };
    serde_json::from_str::<ApiErrorBody>(body)
        .ok()
        .and_then(|parsed| parsed.code)
        .as_deref()
        == Some(V1_DRAIN_REFUSED_WHILE_V2_ENABLED)
}

pub(super) fn supports_cordon_or_drain(entry: &NodeInventoryEntry) -> bool {
    entry.managed_by.as_deref().is_none_or(|s| {
        NodeManagedBy::parse(s)
            .ok()
            .is_some_and(NodeManagedBy::has_node_drain_reconciler)
    })
}

pub(super) fn is_drainable_worker(entry: &NodeInventoryEntry) -> bool {
    entry.role == NodeRole::Worker && supports_cordon_or_drain(entry)
}

pub(super) fn require_active_engine(
    engine: Option<&str>,
    phase: Option<&str>,
    mode: Option<&str>,
    ctx: &str,
) -> Result<NodeDrainEngine, String> {
    match NodeDrain::from_columns(engine, phase, mode) {
        Some(NodeDrain::V1 { .. }) => Ok(NodeDrainEngine::V1),
        Some(NodeDrain::V2 { .. }) => Ok(NodeDrainEngine::V2),
        Some(NodeDrain::Unknown) => Err(format!(
            "{ctx} returned unrecognized drain state (engine={engine:?}, phase={phase:?})"
        )),
        None => Err(format!("{ctx} has no active drain engine")),
    }
}

pub(super) fn entry_drain_engine(entry: &NodeInventoryEntry) -> Option<NodeDrainEngine> {
    require_active_engine(
        entry.drain_engine.as_deref(),
        entry.drain_phase.as_deref(),
        entry.drain_mode.as_deref(),
        "entry",
    )
    .ok()
}

pub(super) const fn drain_engine_label(engine: Option<NodeDrainEngine>) -> &'static str {
    match engine {
        Some(NodeDrainEngine::V1) => "v1",
        Some(NodeDrainEngine::V2) => "v2",
        None => "-",
    }
}

pub(super) fn parse_post_action_phase(
    body: &str,
    action: &'static str,
) -> Result<(NodeDrainPhase, AdminNodeResponse), (Option<String>, String)> {
    let resp = serde_json::from_str::<AdminNodeResponse>(body)
        .map_err(|err| (None, format!("could not parse `{action}` response: {err}")))?;
    match resp.drain_phase.as_deref() {
        Some(raw) => raw
            .parse::<NodeDrainPhase>()
            .map(|phase| (phase, resp.clone()))
            .map_err(|_| {
                (
                    Some(raw.to_string()),
                    format!("`{action}` returned unrecognized drain_phase {raw:?}"),
                )
            }),
        None => Err((
            None,
            format!(
                "`{action}` returned `drain_phase: null` (concurrent undrain cleared the drain)"
            ),
        )),
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) struct DrainExpectation {
    pub(super) engine: Option<NodeDrainEngine>,
    pub(super) required_v1_mode: Option<NodeDrainMode>,
    pub(super) no_replace_after_terminate: bool,
}

impl DrainExpectation {
    pub(super) fn for_cordon_repair(
        entry: &NodeInventoryEntry,
        forced_engine: Option<NodeDrainEngine>,
        gentle: bool,
        no_replace_after_terminate: bool,
    ) -> Self {
        let engine = forced_engine.or_else(|| entry_drain_engine(entry));
        let required_v1_mode =
            (!gentle && engine != Some(NodeDrainEngine::V2)).then_some(NodeDrainMode::Forced);
        Self {
            engine,
            required_v1_mode,
            no_replace_after_terminate,
        }
    }

    pub(super) fn validate_cordon_response(
        self,
        phase: NodeDrainPhase,
        resp: &AdminNodeResponse,
    ) -> Result<(), (Option<String>, String)> {
        if self.no_replace_after_terminate && !resp.terminate_decrement_capacity {
            return Err((
                Some(phase.as_str().to_string()),
                "`:cordon` returned a replacing drain (`replace_after_terminate=true`), conflicting with `--no-replace-after-terminate`"
                    .to_string(),
            ));
        }
        let actual_engine = require_active_engine(
            resp.drain_engine.as_deref(),
            resp.drain_phase.as_deref(),
            resp.drain_mode.map(|m| m.as_str()),
            "`:cordon`",
        )
        .map_err(|msg| (Some(phase.as_str().to_string()), msg))?;
        if let Some(expected) = self.engine
            && actual_engine != expected
        {
            return Err((
                Some(phase.as_str().to_string()),
                format!(
                    "`:cordon` returned drain engine `{}` instead of `{}` (concurrent drain replaced it)",
                    drain_engine_label(Some(actual_engine)),
                    drain_engine_label(Some(expected)),
                ),
            ));
        }
        if phase == NodeDrainPhase::Draining
            && actual_engine == NodeDrainEngine::V1
            && let Some(required_mode) = self.required_v1_mode
            && resp.drain_mode != Some(required_mode)
        {
            return Err((
                Some(phase.as_str().to_string()),
                format!(
                    "`:cordon` returned v1 drain mode {:?} instead of `{}` (concurrent gentle drain replaced forced drain)",
                    resp.drain_mode.map(|m| m.as_str()),
                    required_mode.as_str(),
                ),
            ));
        }
        Ok(())
    }

    pub(super) fn validate_in_flight_entry(self, entry: &NodeInventoryEntry) -> Result<(), String> {
        if self.no_replace_after_terminate && !entry.terminate_decrement_capacity {
            return Err("in-flight drain has `replace_after_terminate=true`, conflicting with `--no-replace-after-terminate`".into());
        }
        let actual_engine = require_active_engine(
            entry.drain_engine.as_deref(),
            entry.drain_phase.as_deref(),
            entry.drain_mode.as_deref(),
            "in-flight drain",
        )?;
        if let Some(expected) = self.engine
            && actual_engine != expected
        {
            return Err(format!(
                "in-flight drain engine `{}` does not match expected `{}` (concurrent drain replaced it)",
                drain_engine_label(Some(actual_engine)),
                drain_engine_label(Some(expected)),
            ));
        }
        if actual_engine == NodeDrainEngine::V1
            && let Some(required_mode) = self.required_v1_mode
            && entry.drain_mode.as_deref() != Some(required_mode.as_str())
        {
            return Err(format!(
                "in-flight v1 drain mode {:?} does not match expected `{}` (concurrent gentle drain replaced forced drain)",
                entry.drain_mode.as_deref(),
                required_mode.as_str(),
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum EvacuateNodeOutcome {
    AlreadyDrained,
    AlreadyTerminating,
    AlreadyDraining,
    RepairedCordon,
    WouldRepairCordon,
    StartedDrain,
    WouldStartDrain,
    EscalatedDrain,
    WouldEscalateDrain,
    Drained,
    WaitTimedOut,
    CordonedFallback,
    Ineligible,
    Failed,
}

impl EvacuateNodeOutcome {
    pub(super) const fn as_str(self) -> &'static str {
        match self {
            Self::AlreadyDrained => "already_drained",
            Self::AlreadyTerminating => "already_terminating",
            Self::AlreadyDraining => "already_draining",
            Self::RepairedCordon => "repaired_cordon",
            Self::WouldRepairCordon => "would_repair_cordon",
            Self::StartedDrain => "started_drain",
            Self::WouldStartDrain => "would_start_drain",
            Self::EscalatedDrain => "escalated_drain",
            Self::WouldEscalateDrain => "would_escalate_drain",
            Self::Drained => "drained",
            Self::WaitTimedOut => "wait_timed_out",
            Self::CordonedFallback => "cordoned_fallback",
            Self::Ineligible => "ineligible",
            Self::Failed => "failed",
        }
    }

    pub(super) const fn is_failure(self) -> bool {
        matches!(
            self,
            Self::WaitTimedOut | Self::CordonedFallback | Self::Ineligible | Self::Failed
        )
    }
}

impl fmt::Display for EvacuateNodeOutcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Debug)]
pub(super) enum PlannedDrainStep {
    AlreadyComplete {
        outcome: EvacuateNodeOutcome,
        phase: Option<String>,
    },
    RepairCordon {
        phase: Option<String>,
        expectation: DrainExpectation,
    },
    PostDrain {
        escalate: bool,
        engine: NodeDrainEngine,
        request: DrainRequest,
    },
    Ineligible {
        detail: String,
    },
}

fn complete_or_repair_cordon(
    entry: &NodeInventoryEntry,
    forced_engine: Option<NodeDrainEngine>,
    gentle: bool,
    no_replace_after_terminate: bool,
    outcome: EvacuateNodeOutcome,
) -> PlannedDrainStep {
    if let Some(requested) = forced_engine
        && let Some(actual) = entry_drain_engine(entry)
        && actual != requested
    {
        return PlannedDrainStep::Ineligible {
            detail: format!(
                "existing drain uses engine `{}`, conflicting with `--engine {}`",
                drain_engine_label(Some(actual)),
                drain_engine_label(Some(requested)),
            ),
        };
    }
    if no_replace_after_terminate && !entry.terminate_decrement_capacity {
        return PlannedDrainStep::Ineligible {
            detail: "existing drain has `replace_after_terminate=true`, conflicting with `--no-replace-after-terminate` (`undrain-node` to restart with replacement disabled)".to_string(),
        };
    }
    if entry.cordoned == Some(true) {
        PlannedDrainStep::AlreadyComplete {
            outcome,
            phase: entry.drain_phase.clone(),
        }
    } else {
        PlannedDrainStep::RepairCordon {
            phase: entry.drain_phase.clone(),
            expectation: DrainExpectation::for_cordon_repair(
                entry,
                forced_engine,
                gentle,
                no_replace_after_terminate,
            ),
        }
    }
}

pub(super) fn plan_node_drain(
    entry: &NodeInventoryEntry,
    forced_engine: Option<NodeDrainEngine>,
    gentle: bool,
    hold: Option<Duration>,
    no_replace_after_terminate: bool,
) -> PlannedDrainStep {
    if matches!(entry.role, NodeRole::Cluster | NodeRole::Builder) {
        let detail = if entry.role == NodeRole::Builder {
            "builder nodes host no user sandboxes and `:drain`/`:cordon` doesn't stop `space-builder-node-api` Service traffic"
        } else {
            "cluster control-plane nodes don't host sandboxes and can't be drained"
        };
        return PlannedDrainStep::Ineligible {
            detail: detail.to_string(),
        };
    }
    if !supports_cordon_or_drain(entry) {
        return PlannedDrainStep::Ineligible {
            detail: "Direct substrate returns 501 on `/nodes/{node}:drain` and `:cordon`"
                .to_string(),
        };
    }
    let existing = NodeDrain::from_columns(
        entry.drain_engine.as_deref(),
        entry.drain_phase.as_deref(),
        entry.drain_mode.as_deref(),
    );
    let effective_required_engine = forced_engine.or_else(|| hold.map(|_| NodeDrainEngine::V2));
    let target_engine = effective_required_engine.unwrap_or_else(|| {
        if existing.is_some_and(NodeDrain::is_v2) {
            NodeDrainEngine::V2
        } else {
            NodeDrainEngine::V1
        }
    });
    match existing {
        Some(NodeDrain::Unknown) => {
            return PlannedDrainStep::Ineligible {
                detail: format!(
                    "unrecognized drain state (engine={:?}, phase={:?})",
                    entry.drain_engine, entry.drain_phase
                ),
            };
        }
        Some(NodeDrain::V2 {
            phase: V2DrainPhase::Cancelling,
        }) => {
            return PlannedDrainStep::Ineligible {
                detail: "v2 undrain cancel is still finishing on this node; retry once `drain_engine` clears"
                    .to_string(),
            };
        }
        Some(d) if d.phase() == Some(NodeDrainPhase::Drained) => {
            return complete_or_repair_cordon(
                entry,
                effective_required_engine,
                gentle,
                no_replace_after_terminate,
                EvacuateNodeOutcome::AlreadyDrained,
            );
        }
        Some(d) if d.phase() == Some(NodeDrainPhase::Terminating) => {
            return complete_or_repair_cordon(
                entry,
                effective_required_engine,
                gentle,
                no_replace_after_terminate,
                EvacuateNodeOutcome::AlreadyTerminating,
            );
        }
        _ => {}
    }

    let is_undrained = existing.is_none();
    if !is_undrained && no_replace_after_terminate && !entry.terminate_decrement_capacity {
        return PlannedDrainStep::Ineligible {
            detail: "active drain has `replace_after_terminate=true`, conflicting with `--no-replace-after-terminate`"
                .to_string(),
        };
    }
    let replace_after_terminate = no_replace_after_terminate.then_some(false);

    match target_engine {
        NodeDrainEngine::V1 => {
            if existing.is_some_and(NodeDrain::is_v2) {
                return PlannedDrainStep::Ineligible {
                    detail: "node already has an active v2 drain; omit `--engine v1` or pass `--engine v2`"
                        .to_string(),
                };
            }
            let desired_mode = if gentle {
                NodeDrainMode::Gentle
            } else {
                NodeDrainMode::Forced
            };
            if let Some(NodeDrain::V1 {
                phase: NodeDrainPhase::Draining,
                mode,
            }) = existing
                && (mode == desired_mode || desired_mode == NodeDrainMode::Gentle)
            {
                return complete_or_repair_cordon(
                    entry,
                    forced_engine,
                    gentle,
                    no_replace_after_terminate,
                    EvacuateNodeOutcome::AlreadyDraining,
                );
            }
            PlannedDrainStep::PostDrain {
                escalate: !is_undrained,
                engine: NodeDrainEngine::V1,
                request: DrainRequest {
                    replace_after_terminate,
                    mode: desired_mode,
                    require_undrained: is_undrained,
                    engine: None,
                    hold_seconds: None,
                },
            }
        }
        NodeDrainEngine::V2 => {
            if matches!(existing, Some(NodeDrain::V1 { .. })) {
                return PlannedDrainStep::Ineligible {
                    detail: "node already has an active v1 drain; omit `--engine v2` or pass `--engine v1`"
                        .to_string(),
                };
            }
            if gentle {
                return PlannedDrainStep::Ineligible {
                    detail: "node already has an active v2 drain and `--gentle` applies only to v1; omit `--gentle` and pass `--engine v2 --hold <DURATION>` to adjust hold time"
                        .to_string(),
                };
            }
            if !is_undrained
                && let Some(requested_hold) = hold
                && let Some(started) = entry
                    .drain_started_at
                    .as_deref()
                    .and_then(|s| s.parse::<jiff::Timestamp>().ok())
                && let Some(stored_deadline) = entry
                    .drain
                    .as_ref()
                    .and_then(|d| d.deadline.as_deref())
                    .and_then(|s| s.parse::<jiff::Timestamp>().ok())
                && started
                    .as_second()
                    .saturating_add(requested_hold.as_secs().min(i64::MAX as u64) as i64)
                    > stored_deadline.as_second()
            {
                return PlannedDrainStep::Ineligible {
                    detail: format!(
                        "requested `--hold {}s` would extend active v2 drain deadline past {stored_deadline}",
                        requested_hold.as_secs()
                    ),
                };
            }
            // Shorten active v2 holds to 0s when `--hold` is omitted (idempotent server-side),
            // omitting `engine` on existing v2 drains so shortening works even if v2 is later disabled.
            let hold_seconds = Some(hold.map_or(0, |d| d.as_secs()));
            PlannedDrainStep::PostDrain {
                escalate: !is_undrained,
                engine: NodeDrainEngine::V2,
                request: DrainRequest {
                    replace_after_terminate,
                    mode: NodeDrainMode::Gentle,
                    require_undrained: is_undrained,
                    engine: is_undrained.then_some(NodeDrainEngine::V2),
                    hold_seconds,
                },
            }
        }
    }
}
