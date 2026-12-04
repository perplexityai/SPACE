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
