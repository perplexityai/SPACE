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
    })
}

pub fn policy_for_timeout_update(
    current_policy: &AutoLifecyclePolicy,
    timeout_secs: u32,
) -> AutoLifecyclePolicy {
    let current_config = lifecycle_config_from_policy(current_policy);
    auto_lifecycle_policy(
        timeout_secs,
        current_config
            .map(|config| config.auto_pause)
            .unwrap_or(false),
        current_config
            .map(|config| config.auto_resume)
            .unwrap_or(false),
    )
}
