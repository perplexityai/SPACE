//! The one-line summary of a policy that operator CLIs print.

use crate::{
    AutoLifecycleConditionSetId, AutoLifecyclePolicy, AutoLifecycleStageChain,
    AutoLifecycleWakeSource,
};

pub fn format_policy(policy: &AutoLifecyclePolicy) -> String {
    if policy.is_disabled() {
        return "off".to_string();
    }

    let mut parts = Vec::new();
    if !policy.wake.on.is_empty() {
        let wake = policy
            .wake
            .on
            .iter()
            .map(|source| match source {
                AutoLifecycleWakeSource::Access => "access",
                AutoLifecycleWakeSource::Command => "command",
            })
            .collect::<Vec<_>>()
            .join("+");
        parts.push(format!("wake:{wake}"));
    }

    let access_chain = AutoLifecycleStageChain::from_condition_stages(
        policy
            .stages
            .iter()
            .filter(|stage| stage.condition_set == AutoLifecycleConditionSetId::AccessIdle),
    );
    let command_chain = AutoLifecycleStageChain::from_condition_stages(
        policy
            .stages
            .iter()
            .filter(|stage| stage.condition_set == AutoLifecycleConditionSetId::CommandIdle),
    );
    let guest_activity_chain = AutoLifecycleStageChain::from_condition_stages(
        policy
            .stages
            .iter()
            .filter(|stage| stage.condition_set == AutoLifecycleConditionSetId::GuestActivity),
    );
    let guest_activity_extension = policy
        .condition_sets
        .get(&AutoLifecycleConditionSetId::GuestActivity)
        .and_then(|condition| condition.max_guest_idle_extension);

    let non_empty_chains = [&access_chain, &command_chain, &guest_activity_chain]
        .into_iter()
        .filter(|chain| !chain.is_empty())
        .collect::<Vec<_>>();

    if let Some(shared_chain) = non_empty_chains.first()
        && non_empty_chains.iter().all(|chain| *chain == *shared_chain)
    {
        parts.push(format!("idle:{shared_chain}"));
        let mut idle_break_on = Vec::new();
        if !access_chain.is_empty() {
            idle_break_on.push("access");
        } else if !command_chain.is_empty() {
            idle_break_on.push("command");
        }
        if !guest_activity_chain.is_empty() {
            idle_break_on.push("guest-activity");
        }
        if !idle_break_on.is_empty() {
            parts.push(format!("break:{}", idle_break_on.join("+")));
        }
    } else {
        if !access_chain.is_empty() {
            parts.push(format!("access_idle:{access_chain}"));
        }
        if !command_chain.is_empty() {
            parts.push(format!("command_idle:{command_chain}"));
        }
        if !guest_activity_chain.is_empty() {
            parts.push(format!("guest_activity:{guest_activity_chain}"));
        }
    }

    if let Some(max_guest_idle_extension) = guest_activity_extension {
        parts.push(format!("guest-activity-max:{max_guest_idle_extension}"));
    }

    if parts.is_empty() {
        "off".to_string()
    } else {
        parts.join(" | ")
    }
}
