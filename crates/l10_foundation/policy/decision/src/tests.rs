use super::*;
use Action::{Execute, Read, Write};
use Decision::{Allow, AskUser, Deny};
use Target::{Exact, Tree};

#[test]
fn every_limit_must_authorize_the_same_operation() {
    let path = if cfg!(windows) {
        r"C:\data\tool"
    } else {
        "/data/tool"
    };
    let mut base = PathPolicy::default();
    let mut org = PathPolicy::default();
    let mut command = PathPolicy::default();
    for (action, ceiling, requested, expected) in [
        (Read, Allow, Allow, Allow),
        (Write, AskUser, Allow, AskUser),
        (Execute, Deny, AskUser, Deny),
        (Action::CheckDirectory, Allow, Deny, Deny),
    ] {
        base.add(action, Exact, path, Allow).unwrap();
        org.add(action, Exact, path, ceiling).unwrap();
        command.add(action, Exact, path, requested).unwrap();
        assert_eq!(base.evaluate_with_limits(action, path, []), Allow);
        for limits in [[&org, &command], [&command, &org]] {
            assert_eq!(base.evaluate_with_limits(action, path, limits), expected);
        }
    }
}

#[test]
fn independent_limits_never_expand_permissions() {
    let root = if cfg!(windows) { r"C:\data" } else { "/data" };
    let dir = Path::new(root);
    let file = dir.join("report");
    let mut base = PathPolicy::default();
    assert_eq!(base.matching_decision(Write, &file), Ok(None));
    base.add(Read, Tree, dir, Allow).unwrap();
    base.add(Write, Exact, &file, AskUser).unwrap();
    assert_eq!(base.matching_decision(Write, &file), Ok(Some(AskUser)));
    let mut limits = PathPolicy::default();
    assert_eq!(base.restrict(&limits).evaluate(Read, &file), Deny);
    limits.add(Read, Exact, &file, Allow).unwrap();
    limits.add(Write, Tree, dir, Allow).unwrap();
    limits.add(Execute, Exact, &file, Allow).unwrap();
    let restricted = base.restrict(&limits);
    assert_eq!(restricted.evaluate(Read, &file), Allow);
    assert_eq!(restricted.evaluate(Write, &file), AskUser);
    assert_eq!(restricted.evaluate(Execute, &file), Deny);
    assert_eq!(restricted.evaluate(Read, dir.join("other")), Deny);
    assert_eq!(base.evaluate(Read, dir.join("other")), Allow);
    base.add(Write, Tree, dir, Deny).unwrap();
    base.add(Write, Exact, &file, Allow).unwrap();
    assert_eq!(base.matching_decision(Write, &file), Ok(Some(Deny)));
    assert_eq!(base.restrict(&limits).evaluate(Write, &file), Deny);
}

#[test]
fn match_components_and_exact_program_spelling() {
    let root = if cfg!(windows) { r"C:\bin" } else { "/bin" };
    let dir = Path::new(root);
    let mut policy = PathPolicy::default();
    policy.add(Read, Tree, dir, Allow).unwrap();
    policy.add(Execute, Exact, dir.join("tool"), Allow).unwrap();
    assert_eq!(policy.evaluate(Execute, dir.join("tool")), Allow);
    assert_eq!(
        policy.matching_decision(Execute, dir.join("tool")),
        Ok(Some(Allow))
    );
    assert_eq!(policy.evaluate(Execute, dir.join(".").join("tool")), Deny);
    assert_eq!(policy.evaluate(Read, format!("{root}ary/tool")), Deny);
    policy.add(Read, Exact, dir.join("private"), Deny).unwrap();
    assert_eq!(policy.evaluate(Read, dir.join(".").join("private")), Deny);
    for path in ["relative".into(), dir.join("../other"), dir.join("a\0b")] {
        assert_eq!(policy.evaluate(Read, &path), Deny);
        assert_eq!(
            policy.matching_decision(Read, &path),
            Err(InvalidRule::InvalidPath)
        );
        assert_eq!(
            policy.add(Read, Exact, path, Allow),
            Err(InvalidRule::InvalidPath)
        );
    }
    let mut tree = PathPolicy::default();
    tree.add(Execute, Tree, dir, Allow).unwrap();
    assert_eq!(tree.evaluate(Execute, dir.join("nested/tool")), Allow);
    assert_eq!(tree.evaluate(Execute, format!("{root}ary/tool")), Deny);
    assert_eq!(tree.evaluate(Execute, dir.join("../other")), Deny);
    assert_eq!(tree.evaluate(Read, dir.join("tool")), Deny);
    assert_eq!(
        tree.restrict(&policy).evaluate(Execute, dir.join("tool")),
        Allow
    );
    assert_eq!(
        tree.restrict(&policy).evaluate(Execute, dir.join("other")),
        Deny
    );
    tree.add(Execute, Exact, dir.join("tool"), Deny).unwrap();
    assert_eq!(tree.evaluate(Execute, dir.join("./tool")), Deny);
}
