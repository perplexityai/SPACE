//! The `sandbox_memory_drops` campaign driver: dropping the memory of a source
//! environment's `suspended` sandboxes offline, re-pinning each row to a
//! projected `disk` artifact while keeping it `suspended`, with no placement
//! and no node call.
//!
//! * **Plan.** Held on `target_not_default`, `source_allowed`, or
//!   `memory_not_retired`. Otherwise `decide(..., UpgradeActivation::Start, ...)`
//!   sets `moves` according to whether a cold-boot upgrade edge to `campaign.to`
//!   is certified. When `moves == false`, [`CampaignDriver::stranded_lease_candidates`]
//!   walks `pending` items under a bounded ring cursor and selects only rows
//!   carrying a committed partial-move receipt, already re-pinned to a
//!   source-attributed `disk` projection, lacking a `ready` unorphaned pinned
//!   checkpoint while `suspended` ([`PinInspection::UnresolvableSuspendedPin`]),
//!   or no longer on the source. The scan fingerprint covers the policy
//!   generation, catalog identities and `from` edges, `legacy_unbound_allowed`,
//!   and the source's memory-retirement generation.
//! * **Subjects.** `suspended` sandboxes of the substrate whose local artifact
//!   pin resolves to a `ready`, unorphaned `full` checkpoint attributed to
//!   `campaign.from` (explicitly bound, unbound `E0`, or pre-metadata under
//!   `legacy_unbound_allowed == Some(false)`). Non-matching candidates stay out
//!   of `elsewhere` so later catalog or `legacy_unbound_allowed` changes can
//!   reopen `skipped` items. Leasing uses cluster-cap-only pacing
//!   (`!paces_per_node`) under `SubjectKind::Sandbox`.
//! * **Upgrade.** Re-reads the sandbox's pin, policy, catalog, and memory
//!   retirement fresh from Postgres. Mid-transition lifecycles release back to
//!   `pending` without spending an attempt; `NotPinned { lifecycle: "suspended" }`
//!   classifies as [`PinInspection::UnresolvableSuspendedPin`] and spends an
//!   attempt via `Skipped` instead of spinning at zero attempts; already-`disk`
//!   pins on `from` settle `Done` without dispatching; off-source pins settle
//!   `Skipped`; and policy holds / `!moves` release `FullOnSource` rows without
//!   spending an attempt. [`SandboxMemoryDropDispatcher::drop_memory`] commits
//!   at most one `full -> disk` re-pin per `(campaign_id, sandbox_id)` under
//!   the policy share-lock, active `in_flight` lease receipt, and row-lock seal.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_node_model::SubstrateKind;
use pplx_space_postgres_pool::{Db, Tx};
use pplx_space_runtime_upgrade_campaign_store::{
    self as store, Campaign, CampaignId, CampaignKind, CampaignPhase, ItemError, ItemOutcome,
    LeasedItem, SubjectKind,
};
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_sandbox_store::StoredSandboxLifecycle;
use pplx_space_sandbox_store::suspended_environment_pins::{
    self, PinnedCheckpointExecution, SandboxPinState,
};
use pplx_space_snapshot_model::{ArtifactKind, LocalArtifactId};
use uuid::Uuid;

use super::dispatcher::{
    DispatchError, SandboxMemoryDrop, SandboxMemoryDropDispatcher, is_mid_transition,
};
use super::{
    CampaignDriver, CompletionFence, Inputs, MemoryRetirementSource, NO_LONGER_ON_SOURCE, Plan,
    PlanChange, RetiredMemoryPlan, ScanPlan, SubjectPage, SubjectScan, retired_memory_plan,
};

pub(super) const POLICY_STOPPED_DROPPING_MEMORY: &str =
    "the policy no longer drops this campaign's sandbox memory";
pub(super) const UNRESOLVABLE_SUSPENDED_PIN: &str =
    "the suspended sandbox has no ready, unorphaned pinned checkpoint";

fn non_empty_item_error(message: impl AsRef<str>, fallback: &'static str) -> ItemError {
    ItemError::sanitized(message, fallback)
}

fn mid_transition_release(lifecycle: SandboxLifecycle) -> ItemOutcome {
    ItemOutcome::Release(ItemError::new(format!(
        "the sandbox is {lifecycle}; retrying once it settles"
    )))
}

enum PinInspection {
    FullOnSource {
        artifact_id: LocalArtifactId,
        execution: PinnedCheckpointExecution,
    },
    AlreadyDiskOnSource,
    MidTransition(SandboxLifecycle),
    /// `suspended` on `managed_by`, but its local artifact pin has no `ready`,
    /// unorphaned `full` or `disk` checkpoint (`NotPinned { lifecycle: "suspended" }`).
    /// Spends an attempt via `Skipped` rather than releasing at zero attempts forever.
    UnresolvableSuspendedPin,
    OffSource,
    ReadError(String),
}

fn classify_not_pinned(lifecycle: String) -> PinInspection {
    match lifecycle.parse::<StoredSandboxLifecycle>() {
        Ok(StoredSandboxLifecycle::Live(SandboxLifecycle::Suspended)) => {
            PinInspection::UnresolvableSuspendedPin
        }
        Ok(StoredSandboxLifecycle::Live(live)) if is_mid_transition(live) => {
            PinInspection::MidTransition(live)
        }
        Ok(StoredSandboxLifecycle::Live(_) | StoredSandboxLifecycle::Deleted) => {
            PinInspection::OffSource
        }
        Err(error) => PinInspection::ReadError(format!(
            "unrecognized sandbox lifecycle in pin state: {error}"
        )),
    }
}

fn classify_pin(
    inputs: &Inputs,
    from: EnvironmentReference,
    pin: SandboxPinState,
) -> PinInspection {
    match pin {
        SandboxPinState::Absent => PinInspection::OffSource,
        SandboxPinState::NotPinned { lifecycle } => classify_not_pinned(lifecycle),
        SandboxPinState::SuspendedPinned {
            artifact_id,
            kind,
            execution,
        } => {
            if inputs.attributed_checkpoint(&execution) != Some(from) {
                return PinInspection::OffSource;
            }
            match kind {
                ArtifactKind::Disk => PinInspection::AlreadyDiskOnSource,
                ArtifactKind::Full => PinInspection::FullOnSource {
                    artifact_id,
                    execution,
                },
            }
        }
    }
}

fn skip_off_source_or(pin: PinInspection, fallback: ItemOutcome) -> ItemOutcome {
    match pin {
        PinInspection::UnresolvableSuspendedPin => {
            ItemOutcome::Skipped(ItemError::new(UNRESOLVABLE_SUSPENDED_PIN))
        }
        PinInspection::OffSource => ItemOutcome::Skipped(ItemError::new(NO_LONGER_ON_SOURCE)),
        _ => fallback,
    }
}

/// Drives `sandbox_memory_drops` campaigns of one substrate's `suspended`
/// sandboxes pinned to the campaign's source environment.
pub struct SandboxMemoryDropDriver<D, M> {
    pool: Db,
    managed_by: SubstrateKind,
    dispatcher: Arc<D>,
    memory_retirement: Arc<M>,
    stranded_cursors: Mutex<HashMap<CampaignId, Option<Uuid>>>,
}

impl<D: SandboxMemoryDropDispatcher, M: MemoryRetirementSource> SandboxMemoryDropDriver<D, M> {
    /// A driver for the `suspended` sandboxes `managed_by` owns, dropping
    /// their source-attributed `full` checkpoints to `disk` projections through
    /// `dispatcher` while `memory_retirement` reports the campaign's source
    /// memory retired.
    pub fn new(
        pool: impl Into<Db>,
        managed_by: SubstrateKind,
        dispatcher: D,
        memory_retirement: M,
    ) -> Self {
        Self {
            pool: pool.into(),
            managed_by,
            dispatcher: Arc::new(dispatcher),
            memory_retirement: Arc::new(memory_retirement),
            stranded_cursors: Mutex::new(HashMap::new()),
        }
    }

    async fn read_plan(&self, campaign: &Campaign) -> Result<(Inputs, ScanPlan), PlanChange> {
        Inputs::read_retired_memory_plan(&self.pool, &*self.memory_retirement, campaign).await
    }

    async fn inspect_pin(&self, campaign: &Campaign, sandbox_id: SandboxId) -> PinInspection {
        let pin =
            match suspended_environment_pins::pin_state(&self.pool, self.managed_by, sandbox_id)
                .await
            {
                Ok(pin) => pin,
                Err(error) => {
                    return PinInspection::ReadError(format!(
                        "reading the sandbox's environment pin failed: {error}"
                    ));
                }
            };
        match pin {
            SandboxPinState::Absent => PinInspection::OffSource,
            SandboxPinState::NotPinned { lifecycle } => classify_not_pinned(lifecycle),
            pinned @ SandboxPinState::SuspendedPinned { .. } => {
                match Inputs::read(&self.pool).await {
                    Ok(inputs) => classify_pin(&inputs, campaign.from, pinned),
                    Err(error) => PinInspection::ReadError(error),
                }
            }
        }
    }

    /// Resolve `unstarted` against `item`'s committed partial-move receipt so a
    /// subject whose `full -> disk` drop already committed always settles `Done`.
    async fn settle_or(&self, item: &LeasedItem, unstarted: ItemOutcome) -> ItemOutcome {
        match store::leased_partial_move_recorded(&self.pool, item).await {
            Ok(Some(true)) => ItemOutcome::Done,
            Ok(Some(false)) => unstarted,
            Ok(None) => match unstarted {
                ItemOutcome::Failed(_) | ItemOutcome::Release(_) | ItemOutcome::Done => unstarted,
                ItemOutcome::Skipped(reason) | ItemOutcome::Retry(reason) => {
                    ItemOutcome::Release(reason)
                }
            },
            Err(error) => ItemOutcome::Retry(non_empty_item_error(
                format!("reading item partial-move receipt failed: {error}"),
                "retry",
            )),
        }
    }

    async fn settle_after_dispatch(
        &self,
        campaign: &Campaign,
        item: &LeasedItem,
        sandbox_id: SandboxId,
        error_context: &str,
        on_pin: impl FnOnce(PinInspection) -> ItemOutcome,
    ) -> ItemOutcome {
        let pin = self.inspect_pin(campaign, sandbox_id).await;
        if matches!(pin, PinInspection::AlreadyDiskOnSource) {
            return ItemOutcome::Done;
        }
        let unstarted = match pin {
            PinInspection::MidTransition(lifecycle) => mid_transition_release(lifecycle),
            PinInspection::ReadError(error) => ItemOutcome::Retry(non_empty_item_error(
                format!("{error_context}; {error}"),
                "retry",
            )),
            other => on_pin(other),
        };
        self.settle_or(item, unstarted).await
    }
}

#[async_trait]
impl<D: SandboxMemoryDropDispatcher, M: MemoryRetirementSource> CampaignDriver
    for SandboxMemoryDropDriver<D, M>
{
    fn kind(&self) -> CampaignKind {
        CampaignKind::SandboxMemoryDrops
    }

    async fn plan(&self, campaign: &Campaign) -> Result<Plan, String> {
        match self.read_plan(campaign).await {
            Ok((_, plan)) => Ok(Plan::Scan(plan)),
            Err(PlanChange::Hold(reason)) => Ok(Plan::Hold(reason)),
            Err(PlanChange::ReadError(error)) => Err(error),
        }
    }

    async fn find_subjects(
        &self,
        campaign: &Campaign,
        plan: ScanPlan,
        after: Option<Uuid>,
        limit: u32,
    ) -> Result<SubjectScan, String> {
        let inputs = match self.read_plan(campaign).await {
            Ok((inputs, now)) if now == plan => inputs,
            Ok(_) | Err(PlanChange::Hold(_)) => return Ok(SubjectScan::PlanChanged),
            Err(PlanChange::ReadError(error)) => return Err(error),
        };
        let page = suspended_environment_pins::candidates_page(
            &self.pool,
            self.managed_by,
            campaign.from,
            after.map(SandboxId::from_uuid),
            limit,
        )
        .await
        .map_err(|error| format!("reading candidates failed: {error}"))?;
        // Re-read after `candidates_page` so a mid-query policy, catalog, or
        // retirement flip returns `PlanChanged` rather than ending the pass.
        match self.read_plan(campaign).await {
            Ok((_, now)) if now == plan => {}
            Ok(_) | Err(PlanChange::Hold(_)) => return Ok(SubjectScan::PlanChanged),
            Err(PlanChange::ReadError(error)) => return Err(error),
        }
        let on_source = page
            .iter()
            .filter(|candidate| {
                inputs.attributed_checkpoint(&candidate.execution) == Some(campaign.from)
            })
            .map(|candidate| candidate.sandbox_id.as_uuid())
            .collect();
        Ok(SubjectScan::Page(SubjectPage {
            on_source,
            elsewhere: Vec::new(),
            last: page.last().map(|c| c.sandbox_id.as_uuid()),
            examined: page.len(),
        }))
    }

    async fn upgrade(&self, campaign: &Campaign, item: &LeasedItem) -> ItemOutcome {
        let sandbox_id = SandboxId::from_uuid(item.subject_id);
        let (artifact_id, execution) = match self.inspect_pin(campaign, sandbox_id).await {
            PinInspection::FullOnSource {
                artifact_id,
                execution,
            } => {
                match store::leased_partial_move_recorded(&self.pool, item).await {
                    Ok(Some(true)) => return ItemOutcome::Done,
                    Ok(Some(false)) => {}
                    Ok(None) => {
                        return ItemOutcome::Release(ItemError::new(
                            "the campaign item lease is no longer active",
                        ));
                    }
                    Err(error) => {
                        return ItemOutcome::Retry(non_empty_item_error(
                            format!("reading item partial-move receipt failed: {error}"),
                            "retry",
                        ));
                    }
                }
                (artifact_id, execution)
            }
            PinInspection::AlreadyDiskOnSource => return ItemOutcome::Done,
            PinInspection::MidTransition(lifecycle) => {
                return self
                    .settle_or(item, mid_transition_release(lifecycle))
                    .await;
            }
            PinInspection::UnresolvableSuspendedPin => {
                return self
                    .settle_or(
                        item,
                        ItemOutcome::Skipped(ItemError::new(UNRESOLVABLE_SUSPENDED_PIN)),
                    )
                    .await;
            }
            PinInspection::OffSource => {
                return self
                    .settle_or(
                        item,
                        ItemOutcome::Skipped(ItemError::new(NO_LONGER_ON_SOURCE)),
                    )
                    .await;
            }
            PinInspection::ReadError(error) => {
                return self
                    .settle_or(
                        item,
                        ItemOutcome::Retry(non_empty_item_error(error, "retry")),
                    )
                    .await;
            }
        };

        let retirement = match self
            .memory_retirement
            .memory_retirement(campaign.from)
            .await
        {
            Ok(retirement) => retirement,
            Err(error) => {
                return ItemOutcome::Retry(non_empty_item_error(
                    format!("reading memory retirement failed: {error}"),
                    "retry",
                ));
            }
        };
        let inputs = match Inputs::read(&self.pool).await {
            Ok(inputs) => inputs,
            Err(error) => return ItemOutcome::Retry(non_empty_item_error(error, "retry")),
        };
        if inputs.attributed_checkpoint(&execution) != Some(campaign.from) {
            return ItemOutcome::Skipped(ItemError::new(NO_LONGER_ON_SOURCE));
        }
        if !matches!(
            retired_memory_plan(
                &inputs.policy,
                inputs.catalog_entry(campaign.from),
                retirement.retired,
                campaign,
            ),
            RetiredMemoryPlan::Scan { moves: true }
        ) {
            return ItemOutcome::Release(ItemError::new(POLICY_STOPPED_DROPPING_MEMORY));
        }

        match self
            .dispatcher
            .drop_memory(item, sandbox_id, artifact_id, campaign.from, campaign.to)
            .await
        {
            Ok(SandboxMemoryDrop::Dropped | SandboxMemoryDrop::AlreadyDropped) => ItemOutcome::Done,
            Ok(SandboxMemoryDrop::Sealed(reason) | SandboxMemoryDrop::Held(reason)) => {
                self.settle_or(
                    item,
                    ItemOutcome::Release(non_empty_item_error(reason, "released")),
                )
                .await
            }
            Ok(SandboxMemoryDrop::Moved(reason)) => {
                self.settle_after_dispatch(campaign, item, sandbox_id, &reason, |pin| match pin {
                    PinInspection::UnresolvableSuspendedPin => ItemOutcome::Skipped(
                        non_empty_item_error(&reason, UNRESOLVABLE_SUSPENDED_PIN),
                    ),
                    PinInspection::OffSource => {
                        ItemOutcome::Skipped(non_empty_item_error(&reason, NO_LONGER_ON_SOURCE))
                    }
                    _ => ItemOutcome::Release(non_empty_item_error(&reason, "released")),
                })
                .await
            }
            Ok(SandboxMemoryDrop::Ineligible(reason)) => {
                self.settle_after_dispatch(campaign, item, sandbox_id, &reason, |_| {
                    ItemOutcome::Skipped(non_empty_item_error(&reason, "ineligible"))
                })
                .await
            }
            Err(DispatchError::Retryable(message)) => {
                self.settle_after_dispatch(campaign, item, sandbox_id, &message, |pin| {
                    skip_off_source_or(
                        pin,
                        ItemOutcome::Retry(non_empty_item_error(&message, "retry")),
                    )
                })
                .await
            }
            Err(DispatchError::Failed(message)) => {
                self.settle_after_dispatch(campaign, item, sandbox_id, &message, |pin| {
                    skip_off_source_or(
                        pin,
                        ItemOutcome::Failed(non_empty_item_error(&message, "failed")),
                    )
                })
                .await
            }
        }
    }

    async fn salvage_after_deadline(
        &self,
        campaign: &Campaign,
        item: &LeasedItem,
    ) -> Option<ItemOutcome> {
        let pin = self
            .inspect_pin(campaign, SandboxId::from_uuid(item.subject_id))
            .await;
        if matches!(pin, PinInspection::AlreadyDiskOnSource) {
            return Some(ItemOutcome::Done);
        }
        let Ok(Some(recorded)) = store::leased_partial_move_recorded(&self.pool, item).await else {
            return None;
        };
        if recorded {
            return Some(ItemOutcome::Done);
        }
        match pin {
            PinInspection::MidTransition(lifecycle) => Some(mid_transition_release(lifecycle)),
            PinInspection::UnresolvableSuspendedPin => Some(ItemOutcome::Skipped(ItemError::new(
                UNRESOLVABLE_SUSPENDED_PIN,
            ))),
            PinInspection::OffSource => {
                Some(ItemOutcome::Skipped(ItemError::new(NO_LONGER_ON_SOURCE)))
            }
            PinInspection::FullOnSource { .. }
            | PinInspection::ReadError(_)
            | PinInspection::AlreadyDiskOnSource => None,
        }
    }

    async fn fenced_plan_for_completion(
        &self,
        tx: &mut Tx<'_>,
        campaign: &Campaign,
        _prepared: Option<super::super::CompletionPrep>,
    ) -> Result<(Plan, Option<CompletionFence>), String> {
        let inputs = Inputs::read_locked_for_completion(tx).await?;
        let (retirement, fence) = self
            .memory_retirement
            .memory_retirement_for_completion(tx, campaign.from)
            .await
            .map_err(|error| format!("reading memory retirement failed: {error}"))?;
        let plan = match retired_memory_plan(
            &inputs.policy,
            inputs.catalog_entry(campaign.from),
            retirement.retired,
            campaign,
        ) {
            RetiredMemoryPlan::Hold(reason) => Plan::Hold(reason),
            RetiredMemoryPlan::Scan { moves } => Plan::Scan(ScanPlan {
                moves,
                inputs: inputs.fingerprint(campaign, retirement.generation),
            }),
        };
        Ok((plan, fence))
    }

    async fn stranded_lease_candidates(
        &self,
        campaign: &Campaign,
        scan_limit: u32,
    ) -> Result<Vec<Uuid>, String> {
        if scan_limit == 0 {
            return Ok(Vec::new());
        }
        let inputs = match self.read_plan(campaign).await {
            Ok((inputs, ScanPlan { moves: false, .. })) => inputs,
            Ok((_, ScanPlan { moves: true, .. })) | Err(PlanChange::Hold(_)) => {
                return Ok(Vec::new());
            }
            Err(PlanChange::ReadError(error)) => return Err(error),
        };

        let mut selected = Vec::new();
        let mut seen = HashSet::new();
        let initial_cursor = self
            .stranded_cursors
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .get(&campaign.id)
            .copied()
            .flatten();
        let mut after = initial_cursor;
        let mut has_wrapped = after.is_none();
        let mut completed_ring = false;
        let mut gate_opened = false;
        let mut last_probed = None;
        let page_limit = scan_limit as usize;
        let mut remaining_probe_budget = if campaign.phase == CampaignPhase::Canary {
            page_limit
        } else {
            page_limit.saturating_mul(4)
        };
        let mut goal = if campaign.phase == CampaignPhase::Canary {
            page_limit.min(1)
        } else {
            page_limit
        };

        while remaining_probe_budget > 0 {
            let request_limit = remaining_probe_budget.min(page_limit) as u32;
            let page = store::pending_nodeless_subjects(
                &self.pool,
                campaign.id,
                SubjectKind::Sandbox,
                after,
                request_limit,
            )
            .await
            .map_err(|error| format!("reading pending memory-drop sandboxes failed: {error}"))?;
            if !page.gate_open {
                break;
            }
            goal =
                page_limit.min(usize::try_from(page.remaining_cluster_slots).unwrap_or(usize::MAX));
            if goal == 0 {
                gate_opened = false;
                break;
            }
            gate_opened = true;
            remaining_probe_budget = remaining_probe_budget.saturating_sub(page.probed);

            const PIN_BATCH_SIZE: usize = 64;
            for chunk in page.subject_ids.chunks(PIN_BATCH_SIZE) {
                let sandbox_ids: Vec<SandboxId> =
                    chunk.iter().copied().map(SandboxId::from_uuid).collect();
                let mut pins = suspended_environment_pins::pin_states(
                    &self.pool,
                    self.managed_by,
                    &sandbox_ids,
                )
                .await
                .map_err(|error| format!("reading sandbox environment pins failed: {error}"))?;

                for &subject_id in chunk {
                    if has_wrapped && initial_cursor.is_some_and(|stop| subject_id > stop) {
                        completed_ring = true;
                        break;
                    }
                    after = Some(subject_id);
                    last_probed = after;
                    let pin = pins
                        .remove(&SandboxId::from_uuid(subject_id))
                        .unwrap_or(SandboxPinState::Absent);
                    let settleable = page.partial_move_subject_ids.contains(&subject_id)
                        || matches!(
                            classify_pin(&inputs, campaign.from, pin),
                            PinInspection::AlreadyDiskOnSource
                                | PinInspection::UnresolvableSuspendedPin
                                | PinInspection::OffSource
                        );
                    if settleable && seen.insert(subject_id) {
                        selected.push(subject_id);
                        if selected.len() >= goal {
                            break;
                        }
                    }
                }
                if selected.len() >= goal || completed_ring {
                    break;
                }
            }
            if selected.len() >= goal || completed_ring {
                break;
            }
            if let Some(window_end) = page.last_probed {
                if has_wrapped && initial_cursor.is_some_and(|stop| window_end >= stop) {
                    completed_ring = true;
                    break;
                }
                after = Some(window_end);
                last_probed = after;
            }
            if page.probed < request_limit as usize {
                if !has_wrapped {
                    after = None;
                    has_wrapped = true;
                } else {
                    completed_ring = true;
                    break;
                }
            }
        }

        if gate_opened && goal > 0 {
            let saved_cursor = if !selected.is_empty() {
                selected.last().copied()
            } else if completed_ring {
                None
            } else {
                last_probed
            };
            self.stranded_cursors
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .insert(campaign.id, saved_cursor);
        }

        Ok(selected)
    }

    fn forget_finished(&self, unfinished: &[Campaign]) {
        self.stranded_cursors
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .retain(|campaign_id, _| {
                unfinished
                    .iter()
                    .any(|campaign| campaign.id == *campaign_id)
            });
    }
}
