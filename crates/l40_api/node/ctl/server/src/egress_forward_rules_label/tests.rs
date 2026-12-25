use super::*;

/// Where test hooks are compiled in, the hook names one worker; elsewhere it
/// is never read.
#[test]
fn the_assume_hook_names_only_this_worker() {
    let cases = [
        (None, "kind-worker", ManagerAssumption::None),
        (
            Some("kind-worker"),
            "kind-worker",
            ManagerAssumption::ForwardRules,
        ),
        (
            Some(" kind-worker "),
            "kind-worker",
            ManagerAssumption::ForwardRules,
        ),
        (Some("kind-worker2"), "kind-worker", ManagerAssumption::None),
        (Some(" "), "", ManagerAssumption::None),
    ];
    for (hook, node_name, expected) in cases {
        let mut env = pplx_space_test_env::TestEnv::default();
        if let Some(hook) = hook {
            env.set(
                "SPACE_NODECTL_TEST_EGRESS_FORWARD_RULES_ASSUME_SERVED",
                hook,
            );
        }
        let hooks_live =
            pplx_space_test_hooks::test_hook(&env, ASSUME_FORWARD_RULES_HOOK).is_some();
        let expected = if hooks_live || hook.is_none() {
            expected
        } else {
            ManagerAssumption::None
        };
        assert_eq!(assumption(&env, node_name), expected, "{hook:?}");
    }
}
