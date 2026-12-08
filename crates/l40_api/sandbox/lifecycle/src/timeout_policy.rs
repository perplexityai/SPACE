use std::collections::BTreeMap;

use pplx_space_auto_lifecycle::{
    AutoLifecycleActivitySource, AutoLifecycleConditionKind, AutoLifecycleConditionSet,
    AutoLifecycleConditionSetId, AutoLifecycleIdleAction, AutoLifecyclePolicy, AutoLifecycleStage,
    AutoLifecycleWakePolicy, AutoLifecycleWakeSource,
};
use pplx_space_sbx_mgr_client::auto_lifecycle::policy::ACCESS_IDLE_CONDITION_SET;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct E2bLifecycleConfig {
    pub timeout_secs: u32,
    pub auto_pause: bool,
    pub auto_resume: bool,
    /// Access-idle delay of a Delete stage trailing the Suspend stage.
    pub delete_after_secs: Option<u64>,
}

impl E2bLifecycleConfig {
    pub fn policy(&self) -> AutoLifecyclePolicy {
        access_idle_policy_with_delete(
            u64::from(self.timeout_secs.max(1)),
            self.auto_pause,
            self.auto_resume,
            self.delete_after_secs,
        )
    }
}

pub fn auto_lifecycle_policy(
    timeout_secs: u32,
    auto_pause: bool,
    auto_resume: bool,
) -> AutoLifecyclePolicy {
    access_idle_policy(u64::from(timeout_secs.max(1)), auto_pause, auto_resume)
}

pub fn access_idle_policy(
    timeout_secs: u64,
    auto_pause: bool,
    auto_resume: bool,
) -> AutoLifecyclePolicy {
    let action = if auto_pause {
        AutoLifecycleIdleAction::Suspend
    } else {
        AutoLifecycleIdleAction::Delete
    };
    AutoLifecyclePolicy {
        wake: AutoLifecycleWakePolicy {
            on: if auto_pause && auto_resume {
                vec![AutoLifecycleWakeSource::Access]
            } else {
                Vec::new()
            },
        },
        condition_sets: BTreeMap::from([(
            AutoLifecycleConditionSetId::AccessIdle,
            AutoLifecycleConditionSet::access_idle(),
        )]),
        stages: vec![AutoLifecycleStage {
            condition_set: AutoLifecycleConditionSetId::AccessIdle,
            at: timeout_secs,
            action,
        }],
    }
}

/// Appends a trailing access-idle Delete stage to a suspend policy. Stage
/// delays must strictly increase, so a timeout at or past the delete window
/// moves deletion to one second after the suspend: deletion never comes
/// earlier than the stored window and a timeout update never fails on it.
pub fn access_idle_policy_with_delete(
    timeout_secs: u64,
    auto_pause: bool,
    auto_resume: bool,
    delete_after_secs: Option<u64>,
) -> AutoLifecyclePolicy {
    let mut policy = access_idle_policy(timeout_secs, auto_pause, auto_resume);
    if auto_pause && let Some(delete_after_secs) = delete_after_secs {
        policy.stages.push(AutoLifecycleStage {
            condition_set: AutoLifecycleConditionSetId::AccessIdle,
            at: delete_after_secs.max(timeout_secs.saturating_add(1)),
            action: AutoLifecycleIdleAction::Delete,
        });
    }
    policy
}

/// Reads a single access-idle Suspend or Delete stage, optionally followed by
/// a later access-idle Delete stage after a Suspend.
pub fn lifecycle_config_from_policy(policy: &AutoLifecyclePolicy) -> Option<E2bLifecycleConfig> {
    let condition = policy.condition_sets.get(&ACCESS_IDLE_CONDITION_SET)?;
    if condition.kind != AutoLifecycleConditionKind::Inactivity
        || condition.activity_source != Some(AutoLifecycleActivitySource::Access)
    {
        return None;
    }
    let mut access_stages = policy
        .stages
        .iter()
        .filter(|stage| stage.condition_set == ACCESS_IDLE_CONDITION_SET);
    let stage = access_stages.next()?;
    let delete_after_secs = match access_stages.next() {
        None => None,
        Some(next)
            if stage.action == AutoLifecycleIdleAction::Suspend
                && next.action == AutoLifecycleIdleAction::Delete
                && next.at > stage.at =>
        {
            Some(next.at)
        }
        Some(_) => return None,
    };
    if access_stages.next().is_some() {
        return None;
    }
    let auto_pause = match stage.action {
        AutoLifecycleIdleAction::Suspend => true,
        AutoLifecycleIdleAction::Delete => false,
        _ => return None,
    };
    Some(E2bLifecycleConfig {
        timeout_secs: stage.at.min(u64::from(u32::MAX)) as u32,
        auto_pause,
        auto_resume: auto_pause && policy.wake_on_access(),
        delete_after_secs,
    })
}

/// The policy a timeout update stores. A policy whose only stages are the
/// access-idle ones [`lifecycle_config_from_policy`] reads keeps everything
/// but their delays: its wake sources and condition settings stay as they
/// are. A policy that also has another stage, such as a command-idle one, is
/// rebuilt from the access-idle settings instead, as before: applying the
/// reset restarts every stage's idle clock, so keeping that stage would
/// postpone it without any activity. Any other policy is replaced by an
/// access-idle delete.
pub fn policy_for_timeout_update(
    current_policy: &AutoLifecyclePolicy,
    timeout_secs: u32,
) -> AutoLifecyclePolicy {
    let Some(config) = lifecycle_config_from_policy(current_policy) else {
        return access_idle_policy(u64::from(timeout_secs.max(1)), false, false);
    };
    if current_policy.stages.len() != 1 + usize::from(config.delete_after_secs.is_some()) {
        return E2bLifecycleConfig {
            timeout_secs,
            ..config
        }
        .policy();
    }
    let timeout_secs = u64::from(timeout_secs.max(1));
    let mut policy = current_policy.clone();
    let mut access_stages = policy
        .stages
        .iter_mut()
        .filter(|stage| stage.condition_set == ACCESS_IDLE_CONDITION_SET);
    if let Some(stage) = access_stages.next() {
        stage.at = timeout_secs;
    }
    // As in `access_idle_policy_with_delete`, the delete stays after the suspend.
    if let Some(delete) = access_stages.next() {
        delete.at = delete.at.max(timeout_secs.saturating_add(1));
    }
    policy
}

#[cfg(test)]
mod tests;
