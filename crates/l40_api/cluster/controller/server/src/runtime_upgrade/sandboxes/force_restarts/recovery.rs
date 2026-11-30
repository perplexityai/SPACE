//! Post-stop start admission, declined-stop recovery, post-stop move
//! classification, and post-attempt-cap recovery for `sandbox_force_restarts`.

use pplx_space_runtime_environment_policy_store::RuntimeEnvironmentState;
use pplx_space_runtime_upgrade_campaign_store::{
    self as store, Campaign, ItemError, ItemOutcome, LeasedItem, SubjectSandbox,
};
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};

use super::super::ON_NEITHER_END;
use super::super::dispatcher::{RecordedStop, SandboxUpgradeDispatcher, StopFence, TargetStart};
use super::{
    ForceRestartStep, Inputs, MemoryRetirementSource, NO_LONGER_ON_SOURCE,
    POLICY_STOPPED_FORCE_RESTARTING, SandboxForceRestartDriver, SubjectSnapshot,
    UNPUBLISHED_EXECUTION, error_outcome,
};

impl<D: SandboxUpgradeDispatcher, M: MemoryRetirementSource> SandboxForceRestartDriver<D, M> {
    async fn settle_or_release_inactive_lease(&self, item: &LeasedItem) -> ItemOutcome {
        match store::started_on_target(&self.pool, item).await {
            Ok(Some(true)) => ItemOutcome::Done,
            Ok(Some(false) | None) => ItemOutcome::Release(ItemError::new(
                "the campaign item lease is no longer active",
            )),
            Err(error) => ItemOutcome::Retry(ItemError::new(format!(
                "reading campaign item target-start receipt failed: {error}"
            ))),
        }
    }

    async fn verify_recorded_stop_cleared(&self, item: &LeasedItem) -> Result<(), ItemOutcome> {
        let remaining = self
            .dispatcher
            .item_stop(item)
            .await
            .map_err(error_outcome)?;
        if self.target_start_settled(item, &remaining).await? {
            return Err(ItemOutcome::Done);
        }
        if remaining.is_some() {
            return Err(ItemOutcome::Release(ItemError::new(
                "the campaign item lease is no longer active",
            )));
        }
        Ok(())
    }

    async fn promote_cleaned_target_start_failure(
        &self,
        item: &LeasedItem,
        reason: String,
    ) -> ItemOutcome {
        match store::mark_leased_target_start_failed(&self.pool, item, &reason).await {
            Ok(true) => ItemOutcome::Failed(ItemError::new(reason)),
            Ok(false) => self.settle_or_release_inactive_lease(item).await,
            Err(error) => ItemOutcome::Retry(ItemError::new(format!(
                "recording target-start failure failed: {error}"
            ))),
        }
    }

    pub(super) async fn fail_target_start(
        &self,
        item: &LeasedItem,
        reason: String,
        clear: Option<RecordedStop>,
    ) -> ItemOutcome {
        if let Some(clear_record) = clear {
            match store::mark_leased_target_start_failed_cleanup_pending(&self.pool, item, &reason)
                .await
            {
                Ok(true) => {}
                Ok(false) => return self.settle_or_release_inactive_lease(item).await,
                Err(error) => {
                    return ItemOutcome::Retry(ItemError::new(format!(
                        "recording pending target-start failure cleanup failed: {error}"
                    )));
                }
            }
            if let Err(error) = self.dispatcher.clear_stopped_at(item, clear_record).await {
                return error_outcome(error);
            }
            if let Err(outcome) = self.verify_recorded_stop_cleared(item).await {
                return outcome;
            }
        }
        self.promote_cleaned_target_start_failure(item, reason)
            .await
    }

    pub(super) async fn resume_pending_target_start_failure(
        &self,
        item: &LeasedItem,
    ) -> Option<ItemOutcome> {
        let reason = match store::pending_target_start_failure(&self.pool, item).await {
            Ok(Some(Some(reason))) => reason,
            Ok(Some(None)) => return None,
            Ok(None) => return Some(self.settle_or_release_inactive_lease(item).await),
            Err(error) => {
                return Some(ItemOutcome::Retry(ItemError::new(format!(
                    "reading pending target-start failure failed: {error}"
                ))));
            }
        };
        let recorded = match self.dispatcher.item_stop(item).await {
            Ok(recorded) => recorded,
            Err(error) => return Some(error_outcome(error)),
        };
        match self.target_start_settled(item, &recorded).await {
            Ok(true) => return Some(ItemOutcome::Done),
            Ok(false) => {}
            Err(outcome) => return Some(outcome),
        }
        if let Some(clear_record) = recorded {
            if let Err(error) = self.dispatcher.clear_stopped_at(item, clear_record).await {
                return Some(error_outcome(error));
            }
            if let Err(outcome) = self.verify_recorded_stop_cleared(item).await {
                return Some(outcome);
            }
        }
        Some(
            self.promote_cleaned_target_start_failure(item, reason)
                .await,
        )
    }

    async fn clear_starting_for_release(
        &self,
        item: &LeasedItem,
        record: &RecordedStop,
    ) -> Result<(), ItemOutcome> {
        if matches!(record, RecordedStop::StartingOnTarget(_)) {
            store::clear_leased_starting_on_target(&self.pool, item)
                .await
                .map_err(|error| {
                    ItemOutcome::Retry(ItemError::new(format!(
                        "clearing held starting_on_target failed: {error}"
                    )))
                })?;
        }
        Ok(())
    }

    pub(super) async fn recover_after_declined_stop(
        &self,
        campaign: &Campaign,
        item: &LeasedItem,
        held: bool,
        declined_reason: String,
    ) -> ItemOutcome {
        // Always check `item_stop(item)` here even on attempt 1: `upgrade`
        // already cleared any pre-run recorded stop, and `dispatcher.stop` just
        // ran on this started run, so an internally retried `stop` whose first
        // RPC settled `('stopped', stop.stopped_at)` before its retry saw
        // `Declined` recorded `Stopped` for this run.
        let snapshot = match self.inspect_subject(campaign, item, true).await {
            Ok(snapshot) => snapshot,
            Err(outcome) => return outcome,
        };
        if let Some(stop) = snapshot.owned_stop {
            let expected_record = snapshot
                .owned_stop_record
                .unwrap_or_else(|| RecordedStop::Stopped(stop.clone()));
            return self
                .start_owned_stop(
                    campaign,
                    item,
                    &snapshot.sandbox,
                    &snapshot.inputs,
                    stop,
                    expected_record,
                )
                .await;
        }
        let initiated_stop = snapshot.initiated_stop;
        if let Some(initiated) = initiated_stop.clone()
            && snapshot.parsed_lifecycle == Some(SandboxLifecycle::Stopped)
        {
            if held {
                return ItemOutcome::Release(ItemError::new(declined_reason));
            }
            return match self
                .admit_start(campaign, &snapshot.sandbox, &snapshot.inputs)
                .await
            {
                Ok(()) => ItemOutcome::Release(ItemError::new(declined_reason)),
                Err(ItemOutcome::Skipped(_)) => {
                    if let Err(error) = self
                        .dispatcher
                        .clear_stopped_at(item, RecordedStop::Initiated(initiated))
                        .await
                    {
                        return error_outcome(error);
                    }
                    ItemOutcome::Skipped(ItemError::new(declined_reason))
                }
                Err(outcome) => outcome,
            };
        }
        if matches!(
            snapshot.parsed_lifecycle,
            Some(SandboxLifecycle::Started | SandboxLifecycle::Paused)
        ) {
            if snapshot.sandbox.execution.is_none() {
                return ItemOutcome::Release(ItemError::new(UNPUBLISHED_EXECUTION));
            }
            if snapshot.attributed == Some(campaign.from)
                || snapshot
                    .sandbox
                    .effective_execution()
                    .is_some_and(Inputs::is_unbound)
            {
                if held {
                    return ItemOutcome::Release(ItemError::new(declined_reason));
                }
                if snapshot.attributed == Some(campaign.from) {
                    match self.still_force_restarts(&snapshot.inputs, campaign).await {
                        Ok(false) => return ItemOutcome::Release(ItemError::new(declined_reason)),
                        Ok(true) => {}
                        Err(outcome) => return outcome,
                    }
                }
            }
        }
        if let Some(initiated) = initiated_stop
            && let Err(error) = self
                .dispatcher
                .clear_stopped_at(item, RecordedStop::Initiated(initiated))
                .await
        {
            return error_outcome(error);
        }
        ItemOutcome::Skipped(ItemError::new(declined_reason))
    }

    pub(super) async fn admit_start(
        &self,
        campaign: &Campaign,
        sandbox: &SubjectSandbox,
        inputs: &Inputs,
    ) -> Result<(), ItemOutcome> {
        let effective = sandbox.effective_execution();
        let attributed = effective.and_then(|execution| inputs.attributed(execution));
        if attributed == Some(campaign.from) || effective.is_none() {
            if !self.still_force_restarts(inputs, campaign).await? {
                // Keep a campaign-stopped item pending across a temporary hold
                // so it finishes cold-booting once the hold clears, instead of
                // stranding it in `skipped` where `SETTLED_SCANNED_LIFECYCLES`
                // won't scan it again.
                return Err(ItemOutcome::Release(ItemError::new(
                    POLICY_STOPPED_FORCE_RESTARTING,
                )));
            }
            Ok(())
        } else if attributed == Some(campaign.to) {
            let retirement = self
                .read_memory_retirement(campaign.from)
                .await
                .map_err(|error| ItemOutcome::Retry(ItemError::new(error)))?;
            if inputs.policy.default_environment != Some(campaign.to)
                || inputs.policy.environments.get(&campaign.from)
                    == Some(&RuntimeEnvironmentState::Allowed)
                || !retirement.retired
            {
                return Err(ItemOutcome::Release(ItemError::new(
                    POLICY_STOPPED_FORCE_RESTARTING,
                )));
            }
            Ok(())
        } else if effective.is_some_and(Inputs::is_unbound) {
            // An unbound sandbox this campaign already attributed to
            // `campaign.from` and stopped can temporarily read as unattributed
            // or reattributed to another environment if `legacy_unbound_allowed`
            // or the catalog shifts before `start` runs; hold rather than
            // stranding it stopped in `skipped`.
            Err(ItemOutcome::Release(ItemError::new(
                POLICY_STOPPED_FORCE_RESTARTING,
            )))
        } else {
            Err(ItemOutcome::Skipped(ItemError::new(ON_NEITHER_END)))
        }
    }

    pub(super) async fn start_owned_stop(
        &self,
        campaign: &Campaign,
        item: &LeasedItem,
        sandbox: &SubjectSandbox,
        inputs: &Inputs,
        stop: StopFence,
        expected_record: RecordedStop,
    ) -> ItemOutcome {
        if let Err(outcome) = self
            .check_no_external_stop_since(
                item,
                stop.initiated_at,
                stop.dispatched_at,
                expected_record.clone(),
            )
            .await
        {
            return outcome;
        }
        if let Err(outcome) = self.admit_start(campaign, sandbox, inputs).await {
            match &outcome {
                ItemOutcome::Skipped(_) => {
                    if let Err(error) = self
                        .dispatcher
                        .clear_stopped_at(item, expected_record)
                        .await
                    {
                        return error_outcome(error);
                    }
                }
                ItemOutcome::Release(_) => {
                    if let Err(retry) = self
                        .clear_starting_for_release(item, &expected_record)
                        .await
                    {
                        return retry;
                    }
                }
                _ => {}
            }
            return outcome;
        }
        if let Err(retry) = self
            .clear_starting_for_release(item, &expected_record)
            .await
        {
            return retry;
        }
        let sandbox_id = SandboxId::from_uuid(item.subject_id);
        match self
            .dispatcher
            .start(item, sandbox_id, stop.clone(), campaign.from, campaign.to)
            .await
        {
            Ok(TargetStart::Started | TargetStart::AlreadyOnTarget) => {
                self.mark_target_start_settled(item).await;
                ItemOutcome::Done
            }
            Ok(TargetStart::HeldStopped(reason)) => ItemOutcome::Release(ItemError::new(reason)),
            Ok(TargetStart::Declined(reason)) => {
                self.recover_after_post_stop_move(
                    campaign,
                    item,
                    stop,
                    expected_record,
                    true,
                    reason,
                )
                .await
            }
            Ok(TargetStart::NotOnTarget(reason)) => {
                self.recover_after_post_stop_move(
                    campaign,
                    item,
                    stop,
                    expected_record,
                    false,
                    reason,
                )
                .await
            }
            // `stop` (or `StartingOnTarget(stop)` once `'starting'` was claimed)
            // stays recorded on the item when `start` fails, including on the
            // final attempt: if the campaign pauses at its failure budget and an
            // operator resumes it with `retry_failed`, the continuing run still
            // finishes booting the sandbox this campaign stopped.
            Err(error) => error_outcome(error),
        }
    }

    pub(super) async fn recover_after_post_stop_move(
        &self,
        campaign: &Campaign,
        item: &LeasedItem,
        stop: StopFence,
        expected_record: RecordedStop,
        declined_by_start: bool,
        reason: String,
    ) -> ItemOutcome {
        let settled = self.read_settled_subject(item.subject_id).await;
        let recorded = match self.dispatcher.item_stop(item).await {
            Ok(recorded) => recorded,
            Err(error) => return error_outcome(error),
        };
        match self.target_start_settled(item, &recorded).await {
            Ok(true) => return ItemOutcome::Done,
            Ok(false) => {}
            Err(outcome) => return outcome,
        }
        let clear_record = match &recorded {
            Some(current @ (RecordedStop::Stopped(_) | RecordedStop::StartingOnTarget(_))) => {
                current.clone()
            }
            _ => expected_record,
        };
        let (sandbox, lifecycle_changed_at, parsed_lifecycle) = match settled {
            Ok(settled) => settled,
            Err(outcome) => {
                if matches!(outcome, ItemOutcome::Skipped(_))
                    && let Err(error) = self.dispatcher.clear_stopped_at(item, clear_record).await
                {
                    return error_outcome(error);
                }
                return outcome;
            }
        };
        let inputs = match Inputs::read(&self.pool).await {
            Ok(inputs) => inputs,
            Err(error) => return ItemOutcome::Retry(ItemError::new(error)),
        };
        let attributed = sandbox
            .effective_execution()
            .and_then(|execution| inputs.attributed(execution));
        let still_owned = match self
            .stop_still_owned(
                item.subject_id,
                &sandbox,
                lifecycle_changed_at,
                parsed_lifecycle,
                &stop,
            )
            .await
        {
            Ok(still_owned) => still_owned,
            Err(outcome) => return outcome,
        };
        if still_owned {
            if let Err(outcome) = self
                .check_no_external_stop_since(
                    item,
                    stop.initiated_at,
                    stop.dispatched_at,
                    clear_record.clone(),
                )
                .await
            {
                return outcome;
            }
            if declined_by_start {
                // `dispatcher.start` returned `TargetStart::Declined` rather
                // than `HeldStopped` or `NotOnTarget` while this item still
                // owns the stop, meaning starting this sandbox was permanently
                // refused (for example, its template release is permanently
                // incompatible or its recorded execution moved off both
                // campaign ends); clear stop ownership and skip rather than
                // spinning in `Release`.
                if let Err(error) = self.dispatcher.clear_stopped_at(item, clear_record).await {
                    return error_outcome(error);
                }
                return ItemOutcome::Skipped(ItemError::new(reason));
            }
            return match self.admit_start(campaign, &sandbox, &inputs).await {
                Ok(()) => {
                    if let Err(retry) = self.clear_starting_for_release(item, &clear_record).await {
                        return retry;
                    }
                    ItemOutcome::Release(ItemError::new(reason))
                }
                Err(ItemOutcome::Skipped(_)) => {
                    if let Err(error) = self.dispatcher.clear_stopped_at(item, clear_record).await {
                        return error_outcome(error);
                    }
                    ItemOutcome::Skipped(ItemError::new(reason))
                }
                Err(outcome @ ItemOutcome::Release(_)) => {
                    if let Err(retry) = self.clear_starting_for_release(item, &clear_record).await {
                        return retry;
                    }
                    outcome
                }
                Err(outcome) => outcome,
            };
        }
        if let Some(RecordedStop::StartingOnTarget(recorded_claim)) = &recorded {
            let recorded_stop = &recorded_claim.stop;
            if let Err(outcome) = self
                .check_no_external_stop_since(
                    item,
                    recorded_stop.initiated_at,
                    recorded_stop.dispatched_at,
                    RecordedStop::StartingOnTarget(recorded_claim.clone()),
                )
                .await
            {
                return outcome;
            }
            let externally_activated = match self
                .external_activation_succeeded_since(item.subject_id, recorded_stop.stopped_at)
                .await
            {
                Ok(activated) => activated,
                Err(outcome) => return outcome,
            };
            if matches!(
                parsed_lifecycle,
                Some(SandboxLifecycle::Started | SandboxLifecycle::Paused)
            ) && sandbox.execution.is_none()
            {
                return ItemOutcome::Release(ItemError::new(UNPUBLISHED_EXECUTION));
            }
            if !externally_activated {
                if matches!(
                    parsed_lifecycle,
                    Some(SandboxLifecycle::Started | SandboxLifecycle::Paused)
                ) && attributed == Some(campaign.to)
                {
                    if let Err(outcome) = self.ensure_target_start_settled(item).await {
                        return outcome;
                    }
                    return ItemOutcome::Done;
                }
                if matches!(
                    parsed_lifecycle,
                    Some(
                        SandboxLifecycle::Stopped
                            | SandboxLifecycle::Failed
                            | SandboxLifecycle::Quarantined
                    )
                ) {
                    return self
                        .fail_target_start(
                            item,
                            format!(
                                "target start after campaign stop settled in {} instead of running on target",
                                sandbox.lifecycle
                            ),
                            Some(clear_record),
                        )
                        .await;
                }
            }
        } else if parsed_lifecycle == Some(SandboxLifecycle::Stopped)
            && let Err(outcome) = self
                .check_no_external_stop_since(
                    item,
                    stop.initiated_at,
                    stop.dispatched_at,
                    clear_record.clone(),
                )
                .await
        {
            return outcome;
        }
        if matches!(
            parsed_lifecycle,
            Some(SandboxLifecycle::Started | SandboxLifecycle::Paused)
        ) && sandbox.execution.is_none()
        {
            return ItemOutcome::Release(ItemError::new(UNPUBLISHED_EXECUTION));
        }
        let hold_on_source = if matches!(
            parsed_lifecycle,
            Some(SandboxLifecycle::Started | SandboxLifecycle::Paused)
        ) && attributed == Some(campaign.from)
        {
            match self.still_force_restarts(&inputs, campaign).await {
                Ok(authorized) => !authorized,
                Err(outcome) => return outcome,
            }
        } else {
            false
        };
        if let Err(error) = self
            .dispatcher
            .clear_stopped_at(item, clear_record.clone())
            .await
        {
            return error_outcome(error);
        }
        if hold_on_source {
            if let Err(retry) = self.clear_starting_for_release(item, &clear_record).await {
                return retry;
            }
            return ItemOutcome::Release(ItemError::new(reason));
        }
        ItemOutcome::Skipped(ItemError::new(reason))
    }

    pub(super) async fn finish_post_attempt_cap_recovery(
        &self,
        campaign: &Campaign,
        item: &LeasedItem,
        snapshot: &SubjectSnapshot,
        step: ForceRestartStep,
    ) -> ItemOutcome {
        if let ForceRestartStep::StopThenStart = &step
            && snapshot.sandbox.execution.is_none()
        {
            return ItemOutcome::Release(ItemError::new(UNPUBLISHED_EXECUTION));
        }
        let skip_reason = match step {
            ForceRestartStep::StopThenStart if snapshot.attributed != Some(campaign.from) => {
                Some(NO_LONGER_ON_SOURCE.to_owned())
            }
            ForceRestartStep::Skip(reason) => Some(reason),
            _ => None,
        };
        if let Some(reason) = skip_reason {
            if let Some(clear) = snapshot.deferred_clear.clone()
                && let Err(error) = self.dispatcher.clear_stopped_at(item, clear).await
            {
                return error_outcome(error);
            }
            return ItemOutcome::Skipped(ItemError::new(reason));
        }
        self.fail_target_start(
            item,
            format!(
                "target start didn't finish within {} attempts",
                crate::runtime_upgrade::MAX_ATTEMPTS
            ),
            snapshot.deferred_clear.clone(),
        )
        .await
    }
}
