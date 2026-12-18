//! Which warm-pool pods hold a drain call.

use super::*;

fn pod(name: &str, sandbox_id: Option<SandboxId>, terminal: bool) -> WarmPod {
    WarmPod {
        name: name.to_owned(),
        sandbox_id,
        terminal,
    }
}

/// A non-terminal pod holds unless an active execution names exactly it; a
/// sandbox row whose execution names another pod, as after a claim released
/// to a cold create, doesn't count. One whose id can't be read holds; a
/// terminal pod never does, and isn't looked up.
#[test]
fn a_pod_holds_the_call_unless_an_active_execution_names_it() {
    let sandbox_id = SandboxId::new();
    let id = Some(sandbox_id);
    // The one pod name an active execution names.
    let live = HashSet::from(["space-sbx-bound-g1".to_owned()]);
    // (case, pod name, sandbox id, terminal, holds)
    #[rustfmt::skip]
    let cases = [
        ("live, no active execution", "space-sbx-warm-g1", id, false, true),
        ("live, its execution names another pod", "space-sbx-released-g1", id, false, true),
        ("live, an active execution names it: bound", "space-sbx-bound-g1", id, false, false),
        ("live, no readable sandbox id", "space-sbx-bound-g1", None, false, true),
        ("terminal", "space-sbx-warm-g1", id, true, false),
        ("terminal, no readable sandbox id", "space-sbx-warm-g1", None, true, false),
    ];
    for (case, name, sandbox_id, terminal, holds_call) in cases {
        let held = holds(&pod(name, sandbox_id, terminal), &live);
        assert_eq!(held, holds_call, "{case}");
    }
    let pods = [
        pod("a", id, true),
        pod("b", id, false),
        pod("c", None, false),
    ];
    assert_eq!(candidates(&pods), (vec![sandbox_id], vec!["b".to_owned()]));
}

/// The status counts every holding pod and names only the first few, one
/// with no readable sandbox id by its pod name.
#[test]
fn the_status_counts_the_pods_and_names_a_few() {
    let mut pods: Vec<_> = (0..5)
        .map(|i| pod(&format!("p{i}"), Some(SandboxId::new()), false))
        .collect();
    pods[0].sandbox_id = None;
    let status = waiting_status(&pods).expect("a status");
    assert!(
        status.starts_with("waiting for 5 warm-pool pods"),
        "{status}"
    );
    assert!(
        status.contains("pod p0 (no readable sandbox id)"),
        "{status}"
    );
    assert!(
        status.contains(&pods[2].sandbox_id.unwrap().to_string()),
        "{status}"
    );
    assert!(
        !status.contains(&pods[3].sandbox_id.unwrap().to_string()),
        "{status}"
    );
}
