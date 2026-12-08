use pplx_space_auto_lifecycle::{AutoLifecycleIdleAction, AutoLifecyclePolicy};

use super::{access_idle_policy, access_idle_policy_with_delete, policy_for_timeout_update};

const DAY: u64 = 86_400;

fn stages(policy: &AutoLifecyclePolicy) -> Vec<(u64, AutoLifecycleIdleAction)> {
    policy
        .stages
        .iter()
        .map(|stage| (stage.at, stage.action))
        .collect()
}

#[test]
fn timeout_update_keeps_trailing_delete_stage() {
    use AutoLifecycleIdleAction::{Delete, Suspend};
    let suspend_then_delete = access_idle_policy_with_delete(900, true, true, Some(30 * DAY));
    let cases = [
        (
            suspend_then_delete.clone(),
            60,
            vec![(60, Suspend), (30 * DAY, Delete)],
        ),
        // At or past the window, deletion moves just after the suspend.
        (
            suspend_then_delete.clone(),
            40 * DAY as u32,
            vec![(40 * DAY, Suspend), (40 * DAY + 1, Delete)],
        ),
        (access_idle_policy(900, true, true), 60, vec![(60, Suspend)]),
        (
            access_idle_policy(900, false, false),
            60,
            vec![(60, Delete)],
        ),
    ];
    for (current, timeout, expected) in cases {
        let updated = policy_for_timeout_update(&current, timeout);
        assert_eq!(stages(&updated), expected);
        assert_eq!(updated.wake, current.wake);
        updated.validate_basic().expect("valid policy");
    }
}

#[test]
fn timeout_update_moves_only_the_access_idle_delays() {
    use pplx_space_auto_lifecycle::AutoLifecycleWakeSource::{Access, Command};
    let mut current = access_idle_policy_with_delete(3 * DAY, true, true, Some(7 * DAY));
    current.wake.on = vec![Access, Command];
    let mut expected = current.clone();
    expected.stages[0].at = 60;
    assert_eq!(policy_for_timeout_update(&current, 60), expected);
    expected.stages[0].at = 8 * DAY;
    expected.stages[1].at = 8 * DAY + 1;
    assert_eq!(
        policy_for_timeout_update(&current, 8 * DAY as u32),
        expected
    );
}

/// Applying a reset restarts every stage's idle clock, so a policy with a
/// command-idle stage is rebuilt from its access-idle settings, as before,
/// rather than keeping a stage the reset would postpone.
#[test]
fn timeout_update_rebuilds_a_policy_with_another_stage() {
    use pplx_space_auto_lifecycle::{
        AutoLifecycleConditionSet, AutoLifecycleConditionSetId, AutoLifecycleStage,
        AutoLifecycleWakeSource::{Access, Command},
    };
    let mut current = access_idle_policy_with_delete(3 * DAY, true, true, Some(7 * DAY));
    current.wake.on = vec![Access, Command];
    current.condition_sets.insert(
        AutoLifecycleConditionSetId::CommandIdle,
        AutoLifecycleConditionSet::command_idle(),
    );
    current.stages.push(AutoLifecycleStage {
        condition_set: AutoLifecycleConditionSetId::CommandIdle,
        at: DAY,
        action: AutoLifecycleIdleAction::Delete,
    });
    assert_eq!(
        policy_for_timeout_update(&current, 60),
        access_idle_policy_with_delete(60, true, true, Some(7 * DAY))
    );
}

#[test]
fn timeout_update_replaces_a_policy_without_an_access_idle_rule() {
    assert_eq!(
        policy_for_timeout_update(&AutoLifecyclePolicy::disabled(), 60),
        access_idle_policy(60, false, false)
    );
}
